package executor

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type fakeBoolRow struct {
	val bool
	err error
}

func (r fakeBoolRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*(dest[0].(*bool)) = r.val
	return nil
}

type fakeExecRecord struct {
	operationID  string
	stationID    string
	appID        string
	status       string
	errorCode    string
	errorMessage string
	createdAt    time.Time
}

type fakeReaperTx struct {
	hasCoreOps bool
	coreOps    map[string]string // operation_id -> status ('accepted','running','succeeded','failed')
	executions map[string]*fakeExecRecord
	lastSQL    string
}

func (f *fakeReaperTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	if strings.Contains(sql, "to_regclass('station.app_operations')") {
		return fakeBoolRow{val: f.hasCoreOps}
	}
	if strings.Contains(sql, "FROM station.app_operations WHERE operation_id=$1") {
		opID := args[0].(string)
		st := f.coreOps[opID]
		return fakeBoolRow{val: st == "succeeded" || st == "failed"}
	}
	return fakeBoolRow{}
}

func (f *fakeReaperTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.lastSQL = sql
	stationID := args[0].(string)
	appID := args[1].(string)
	cutoff := args[2].(time.Time)
	checkCore := strings.Contains(sql, "FROM station.app_operations o")
	var affected int64
	for _, rec := range f.executions {
		if rec.stationID != stationID || rec.appID != appID || rec.status != "running" {
			continue
		}
		expired := rec.createdAt.Before(cutoff)
		coreTerminal := false
		if checkCore {
			st := f.coreOps[rec.operationID]
			coreTerminal = st == "succeeded" || st == "failed"
		}
		if expired || coreTerminal {
			rec.status = "failed"
			if rec.errorCode == "" {
				rec.errorCode = "OPERATION_SUPERSEDED"
			}
			rec.errorMessage = "superseded after operation terminal or timeout"
			affected++
		}
	}
	return pgconn.NewCommandTag("UPDATE"), nil
}

func (f *fakeReaperTx) hasRunning(stationID, appID string) bool {
	for _, rec := range f.executions {
		if rec.stationID == stationID && rec.appID == appID && rec.status == "running" {
			return true
		}
	}
	return false
}

// B6: verifies that an orphaned running row left behind after Core's 180s
// SweepExpired OPERATION_TIMEOUT (or after Runtime's execution timeout) is
// atomically reaped to failed when a new operation arrives, while genuinely
// active in-flight executions remain protected against concurrent mutations.
func TestReapStaleExecutionsUnlocksOrphanedCoreTimeoutAndProtectsActiveWork(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	const stationID = "01937a2b-0000-7000-8000-000000000001"

	// 1. Genuinely active in-flight operation (Core status='running', created 30s ago < 15m timeout) MUST stay protected!
	tx := &fakeReaperTx{
		hasCoreOps: true,
		coreOps: map[string]string{
			"op-active":       "running",
			"op-other-app-to": "failed",
		},
		executions: map[string]*fakeExecRecord{
			"op-active": {
				operationID: "op-active", stationID: stationID, appID: "speech-cosyvoice3",
				status: "running", createdAt: now.Add(-30 * time.Second),
			},
			"op-other-app-to": {
				operationID: "op-other-app-to", stationID: stationID, appID: "image-sr",
				status: "running", createdAt: now.Add(-4 * time.Minute),
			},
		},
	}
	if err := reapStaleExecutions(ctx, tx, stationID, "speech-cosyvoice3", 15*time.Minute); err != nil {
		t.Fatalf("reapStaleExecutions failed: %v", err)
	}
	if !tx.hasRunning(stationID, "speech-cosyvoice3") {
		t.Fatal("genuinely active execution must remain running and block concurrent mutations")
	}
	if !tx.hasRunning(stationID, "image-sr") {
		t.Fatal("reaping speech-cosyvoice3 must not touch other app executions")
	}
	if term, err := isCoreOperationTerminal(ctx, tx, "op-active"); err != nil || term {
		t.Fatalf("active Core operation must not report terminal: term=%v err=%v", term, err)
	}

	// 2. Core SweepExpired marks op-active 'failed' (OPERATION_TIMEOUT at 180s, well before 15m Runtime timeout).
	// Next command (new OperationId) immediately reaps op-active and sees busy == false!
	tx.coreOps["op-active"] = "failed"
	if term, err := isCoreOperationTerminal(ctx, tx, "op-active"); err != nil || !term {
		t.Fatalf("timed-out Core operation must report terminal: term=%v err=%v", term, err)
	}
	if err := reapStaleExecutions(ctx, tx, stationID, "speech-cosyvoice3", 15*time.Minute); err != nil {
		t.Fatalf("reapStaleExecutions after Core timeout failed: %v", err)
	}
	if tx.hasRunning(stationID, "speech-cosyvoice3") {
		t.Fatal("orphaned running row after Core OPERATION_TIMEOUT must be reaped immediately")
	}
	reaped := tx.executions["op-active"]
	if reaped.status != "failed" || reaped.errorCode != "OPERATION_SUPERSEDED" || reaped.errorMessage != "superseded after operation terminal or timeout" {
		t.Fatalf("unexpected reaped record fields: %+v", reaped)
	}

	// 3. Standalone database without station.app_operations table: does not reference station.app_operations in SQL,
	// preserves recent running row, and reaps row older than timeout.
	standaloneTx := &fakeReaperTx{
		hasCoreOps: false,
		executions: map[string]*fakeExecRecord{
			"op-recent": {
				operationID: "op-recent", stationID: stationID, appID: "world-dlss5",
				status: "running", createdAt: now.Add(-2 * time.Minute),
			},
		},
	}
	if err := reapStaleExecutions(ctx, standaloneTx, stationID, "world-dlss5", 15*time.Minute); err != nil {
		t.Fatalf("standalone reapStaleExecutions failed: %v", err)
	}
	if strings.Contains(standaloneTx.lastSQL, "station.app_operations") {
		t.Fatal("standalone reaper SQL must not reference station.app_operations when table is absent")
	}
	if !standaloneTx.hasRunning(stationID, "world-dlss5") {
		t.Fatal("recent standalone execution must remain running")
	}
	standaloneTx.executions["op-recent"].createdAt = now.Add(-20 * time.Minute)
	if err := reapStaleExecutions(ctx, standaloneTx, stationID, "world-dlss5", 15*time.Minute); err != nil {
		t.Fatalf("standalone timeout reap failed: %v", err)
	}
	if standaloneTx.hasRunning(stationID, "world-dlss5") {
		t.Fatal("timed-out standalone execution must be reaped to failed")
	}
}
