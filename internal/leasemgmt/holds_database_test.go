package leasemgmt

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/scheduler"
)

type fakeVerifier struct{}

func (fakeVerifier) VerifyTerminated(context.Context, scheduler.VerifyTerminatedRequest) (scheduler.VerifyTerminatedResult, error) {
	return scheduler.VerifyTerminatedResult{Verified: true, ContainerExited: true, TombstoneFound: true}, nil
}

type fakeEvictor struct{}

func (fakeEvictor) EvictVRAM(context.Context, scheduler.EvictVRAMCommand) (scheduler.EvictVRAMResult, error) {
	return scheduler.EvictVRAMResult{}, errors.New("not used")
}
func (fakeEvictor) RevokeLease(context.Context, scheduler.RevokeLeaseCommand) (scheduler.RevokeLeaseResult, error) {
	return scheduler.RevokeLeaseResult{}, errors.New("not used")
}

type fakePods struct {
	mu      sync.Mutex
	deleted []string
}

func (f *fakePods) DeletePodByUID(_ context.Context, uid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, uid)
	return nil
}

func (f *fakePods) has(uid string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, d := range f.deleted {
		if d == uid {
			return true
		}
	}
	return false
}

type fakePeaks struct{ peak int64 }

func (f fakePeaks) CardPeak(context.Context, string, []string, time.Time, time.Time) (int64, bool, error) {
	return f.peak, true, nil
}
func (f fakePeaks) CardSeries(_ context.Context, _ string, _ []string, from, _ time.Time) ([]UsagePoint, error) {
	return []UsagePoint{{At: from, MiB: f.peak}}, nil
}

type holdFixture struct {
	pool  *pgxpool.Pool
	sched *scheduler.Service
	lm    *Service
	pods  *fakePods
	now   time.Time
	mu    sync.Mutex
	seq   int64
}

func (f *holdFixture) clock() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// advance moves the clock and re-reports node telemetry so admission does not see it as stale.
func (f *holdFixture) advance(t *testing.T, d time.Duration) {
	t.Helper()
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
	f.report(t)
}

func (f *holdFixture) report(t *testing.T) {
	t.Helper()
	f.seq++
	node := scheduler.CallerIdentity{AppID: "node-5090-agent", Kind: scheduler.CallerNodeAgent}
	if err := f.sched.ReportNodeTelemetry(context.Background(), node, scheduler.NodeTelemetryReport{
		NodeUID: "node-5090-dev-01", NodeName: "k3s-5090-dev", SampleID: f.seq, AgentHealthy: true,
		Cards: []scheduler.CardTelemetrySample{
			{GPUUUID: "GPU-0000", GPUIndex: 0, TotalVRAMMiB: 32607, DriverOverheadMiB: 607, MeasuredFreeVRAMMiB: 32000, MeasuredUsedVRAMMiB: 607, NVMLHealthy: true},
			{GPUUUID: "GPU-0001", GPUIndex: 1, TotalVRAMMiB: 32607, DriverOverheadMiB: 607, MeasuredFreeVRAMMiB: 32000, MeasuredUsedVRAMMiB: 607, NVMLHealthy: true},
		},
	}); err != nil {
		t.Fatalf("telemetry: %v", err)
	}
}

func setupHoldDB(t *testing.T) *holdFixture {
	t.Helper()
	dsn := os.Getenv("STATION_TEST_DATABASE_URL")
	if dsn == "" {
		if os.Getenv("VERDANTFLARE_REQUIRE_TEST_DB") == "1" {
			t.Fatal("STATION_TEST_DATABASE_URL required when VERDANTFLARE_REQUIRE_TEST_DB=1")
		}
		t.Skip("STATION_TEST_DATABASE_URL required")
	}
	ctx := context.Background()
	adminCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if strings.EqualFold(strings.TrimSpace(adminCfg.ConnConfig.Database), "station") {
		t.Fatal("REFUSING to use the live 'station' database")
	}
	admin, err := pgxpool.NewWithConfig(ctx, adminCfg)
	if err != nil {
		t.Fatal(err)
	}
	dbName := "station_gpu_holds_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:24]
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{dbName}.Sanitize()); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	cfg := admin.Config()
	cfg.ConnConfig.Database = dbName
	cfg.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, dropErr := admin.Exec(context.Background(), "DROP DATABASE "+pgx.Identifier{dbName}.Sanitize()+" WITH (FORCE)")
		admin.Close()
		if dropErr != nil {
			t.Error(dropErr)
		}
	})
	migRoot := os.Getenv("STATION_TEST_MIGRATIONS")
	if migRoot == "" {
		migRoot = "../../../verdantflare-station-core/migrations"
	}
	files, err := filepath.Glob(filepath.Join(migRoot, "*.sql"))
	if err != nil || len(files) < 40 {
		t.Fatalf("expected >= 40 migrations, got %d (%v)", len(files), err)
	}
	sort.Strings(files)
	if _, err := pool.Exec(ctx, "CREATE SCHEMA station"); err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(raw)); err != nil {
			t.Fatalf("migration %s failed: %v", filepath.Base(file), err)
		}
	}
	stationID := uuid.NewString()
	if _, err := pool.Exec(ctx, `INSERT INTO station.configuration(singleton, station_id, contracts_major) VALUES (true, $1, 1)`, stationID); err != nil {
		t.Fatal(err)
	}
	fix := &holdFixture{pool: pool, pods: &fakePods{}, now: time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)}
	fix.sched = &scheduler.Service{
		Pool:        pool,
		StationID:   stationID,
		AppGPUQuota: scheduler.DefaultAppGPUQuota,
		Verifier:    fakeVerifier{},
		Evictor:     fakeEvictor{},
		Now:         fix.clock,
	}
	fix.report(t)
	adm := scheduler.CallerIdentity{AppID: "station-admin", Kind: scheduler.CallerAdmin}
	if err := fix.sched.SetAdmissionMode(ctx, adm, scheduler.AdmissionModeRequest{NodeUID: "node-5090-dev-01", AdmissionMode: scheduler.AdmissionActive}); err != nil {
		t.Fatalf("admission mode: %v", err)
	}
	fix.lm = &Service{
		Locker: fix.sched, Sealer: fix.sched, Pool: pool, StationID: stationID,
		Pods: fix.pods, Peaks: fakePeaks{peak: 21180}, Now: fix.clock,
	}
	return fix
}

func (f *holdFixture) acquire(t *testing.T, app string, candidates []string, pod string) scheduler.LeaseDecision {
	t.Helper()
	return f.acquireTTL(t, app, candidates, pod, 0)
}

// acquireTTL with a long TTL stands in for a holder that keeps renewing across clock jumps.
func (f *holdFixture) acquireTTL(t *testing.T, app string, candidates []string, pod string, ttl int64) scheduler.LeaseDecision {
	t.Helper()
	req := scheduler.AcquireRequest{
		IdempotencyKey:    uuid.NewString(),
		ConsumerKind:      "rife",
		AttemptID:         uuid.NewString(),
		CandidateGPUUUIDs: candidates,
		PeakBudgetMiB:     8192,
		RunNonce:          "holds-test",
		TTLSeconds:        ttl,
	}
	if pod != "" {
		req.PodUID, req.ContainerID, req.BootID = pod, "containerd://"+pod, "boot-1"
	}
	d, err := f.sched.Acquire(context.Background(), scheduler.CallerIdentity{AppID: app, Kind: scheduler.CallerConsumer}, req)
	if err != nil {
		t.Fatalf("acquire %s: %v", app, err)
	}
	return d
}

func (f *holdFixture) reconcile(t *testing.T) {
	t.Helper()
	if err := f.sched.ReconcileRestart(context.Background(), scheduler.RestartObservation{}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
}

func (f *holdFixture) tick(t *testing.T) {
	t.Helper()
	if err := f.lm.Tick(context.Background()); err != nil {
		t.Fatalf("tick: %v", err)
	}
}

func (f *holdFixture) leaseState(t *testing.T, leaseID string) (string, string) {
	t.Helper()
	var state, reason string
	if err := f.pool.QueryRow(context.Background(), `SELECT state, blocking_reason FROM station.gpu_resource_leases WHERE lease_id=$1`, leaseID).Scan(&state, &reason); err != nil {
		t.Fatal(err)
	}
	return state, reason
}

func TestHoldLifecycleAdmissionForceClearAndDeadlineDB(t *testing.T) {
	fix := setupHoldDB(t)
	ctx := context.Background()
	admin := scheduler.CallerIdentity{AppID: "station-core", Kind: scheduler.CallerConsumer}
	world := scheduler.CallerIdentity{AppID: "world-stage-ue5", Kind: scheduler.CallerConsumer}
	video := scheduler.CallerIdentity{AppID: "app-video", Kind: scheduler.CallerConsumer}

	// Permissions: an app may only hold for itself; only administrators patch.
	if _, err := fix.lm.Create(ctx, video, CreateRequest{HolderAppID: "world-stage-ue5", IdempotencyKey: "x", BudgetMiB: 1000}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("cross-app create must be forbidden: %v", err)
	}
	if _, err := fix.lm.Create(ctx, world, CreateRequest{IdempotencyKey: "no-budget", ConfigKey: "rev-1"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("no budget and no history must be invalid: %v", err)
	}

	// Immediate hold on GPU-0000 for one hour.
	deadline := fix.clock().Add(time.Hour)
	h, err := fix.lm.Create(ctx, world, CreateRequest{IdempotencyKey: "stage-1", DeadlineAt: &deadline, BudgetMiB: 29492, ConfigKey: "rev-1", PreferredGPUUUID: "GPU-0000", Purpose: "实时片场", ActorUserID: "Mengsk"})
	if err != nil || h.State != StateWaiting || h.GPUUUID != "GPU-0000" {
		t.Fatalf("create: %+v %v", h, err)
	}
	again, err := fix.lm.Create(ctx, world, CreateRequest{IdempotencyKey: "stage-1", BudgetMiB: 1})
	if err != nil || again.HoldID != h.HoldID {
		t.Fatalf("idempotent create: %+v %v", again, err)
	}
	if _, err := fix.lm.Patch(ctx, video, h.HoldID, PatchRequest{Version: h.Version}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("consumer patch must be forbidden: %v", err)
	}
	if _, err := fix.lm.Create(ctx, admin, CreateRequest{HolderAppID: "app-music", IdempotencyKey: "clash", BudgetMiB: 1000, PreferredGPUUUID: "GPU-0000"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("overlapping hold on same card must conflict: %v", err)
	}
	fix.tick(t)
	if h, _ = fix.lm.Get(ctx, admin, h.HoldID, false); h.State != StateActive || h.ActivatedAt == nil {
		t.Fatalf("hold should be active: %+v", h)
	}

	// Admission: other apps cannot use GPU-0000; the holder is steered onto it.
	if d := fix.acquire(t, "app-video", []string{"GPU-0000"}, ""); d.State != "queued" || d.BlockingReason != scheduler.HoldBlockingReason {
		t.Fatalf("foreign acquire on held card: state=%s reason=%s", d.State, d.BlockingReason)
	}
	if d := fix.acquire(t, "app-video", nil, ""); d.State != "leased" || d.GPUUUID != "GPU-0001" {
		t.Fatalf("foreign acquire should land on GPU-0001: %+v", d)
	}
	stage := fix.acquireTTL(t, "world-stage-ue5", nil, "pod-stage-1", 7200)
	if stage.State != "leased" && stage.State != "running" || stage.GPUUUID != "GPU-0000" {
		t.Fatalf("holder acquire should land on GPU-0000: %+v", stage)
	}

	// A future hold on GPU-0001 closes the card ten minutes before its start; force-clear
	// seals the running foreign lease and deletes its pod, reconcile reclaims it.
	start := fix.clock().Add(30 * time.Minute)
	concert, err := fix.lm.Create(ctx, admin, CreateRequest{HolderAppID: "app-music", IdempotencyKey: "concert", StartAt: &start, BudgetMiB: 20000, PreferredGPUUUID: "GPU-0001", Purpose: "60 分钟演唱", ActorUserID: "Mengsk"})
	if err != nil || concert.State != StateScheduled || !concert.CreatedByAdmin {
		t.Fatalf("future hold: %+v %v", concert, err)
	}
	busy := fix.acquire(t, "app-image", []string{"GPU-0001"}, "pod-image-1")
	if busy.State != "leased" && busy.State != "running" {
		t.Fatalf("image lease before barrier: %+v", busy)
	}
	if _, err := fix.lm.ForceClear(ctx, admin, concert.HoldID, ActionRequest{ActorUserID: "Mengsk"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("force-clear only applies to waiting holds: %v", err)
	}
	fix.advance(t, 21*time.Minute)
	fix.tick(t)
	if concert, _ = fix.lm.Get(ctx, admin, concert.HoldID, false); concert.State != StateWaiting {
		t.Fatalf("barrier should start 10 minutes early: %+v", concert)
	}
	if d := fix.acquire(t, "app-image", []string{"GPU-0001"}, ""); d.State != "queued" || d.BlockingReason != scheduler.HoldBlockingReason {
		t.Fatalf("barrier must refuse new foreign work: %+v", d)
	}
	fix.advance(t, 10*time.Minute)
	fix.tick(t)
	if concert, _ = fix.lm.Get(ctx, admin, concert.HoldID, false); concert.State != StateWaiting || concert.BlockingReason != "card_busy_other_apps" {
		t.Fatalf("hold must wait for in-flight work, not preempt: %+v", concert)
	}
	res, err := fix.lm.ForceClear(ctx, admin, concert.HoldID, ActionRequest{ActorUserID: "Mengsk"})
	if err != nil || !containsString(res.TerminatedLeases, busy.LeaseID) || !fix.pods.has("pod-image-1") {
		t.Fatalf("force-clear: %+v %v deleted=%v", res, err, fix.pods.deleted)
	}
	if st, reason := fix.leaseState(t, busy.LeaseID); st != "reclaiming" || reason != "guard_sealed" {
		t.Fatalf("force-cleared lease must be sealed: %s/%s", st, reason)
	}
	fix.reconcile(t)
	if st, _ := fix.leaseState(t, busy.LeaseID); st != "released" {
		t.Fatalf("reconcile should reclaim the sealed lease, got %s", st)
	}

	// Deadline: the stage hold ends, its lease is sealed and reclaimed, then the hold closes
	// with the measured peak, and the next request gets ceil(peak x 1.2).
	fix.advance(t, 30*time.Minute)
	fix.tick(t)
	if h, _ = fix.lm.Get(ctx, admin, h.HoldID, false); h.State != StateEnding || h.EndReason != "deadline" {
		t.Fatalf("hold should be ending at deadline: %+v", h)
	}
	if !fix.pods.has("pod-stage-1") {
		t.Fatalf("stage pod should be deleted at deadline: %v", fix.pods.deleted)
	}
	if d := fix.acquire(t, "world-stage-ue5", []string{"GPU-0000"}, ""); d.State != "queued" {
		t.Fatalf("ending hold must not admit the holder again: %+v", d)
	}
	fix.reconcile(t)
	fix.tick(t)
	if h, _ = fix.lm.Get(ctx, admin, h.HoldID, false); h.State != StateClosed || h.ObservedPeakMiB == nil || *h.ObservedPeakMiB != 21180 {
		t.Fatalf("hold should close with measured peak: %+v", h)
	}
	sug, err := fix.lm.Suggest(ctx, "world-stage-ue5", "rev-1")
	if err != nil || !sug.Measured || sug.BudgetMiB != 25416 {
		t.Fatalf("suggestion: %+v %v", sug, err)
	}
	auto, err := fix.lm.Create(ctx, world, CreateRequest{IdempotencyKey: "stage-2", ConfigKey: "rev-1"})
	if err != nil || auto.BudgetMiB != 25416 || !auto.BudgetMeasured {
		t.Fatalf("auto budget from history: %+v %v", auto, err)
	}
	// A caller that passes the measured suggestion itself (World does) is marked measured too.
	if _, err := fix.pool.Exec(ctx, `UPDATE station.gpu_card_holds SET state='cancelled', ended_at=now() WHERE hold_id=$1`, auto.HoldID); err != nil {
		t.Fatal(err) // test-only shortcut to free the card for the next create
	}
	later := fix.clock().Add(48 * time.Hour)
	explicit, err := fix.lm.Create(ctx, world, CreateRequest{IdempotencyKey: "stage-3", ConfigKey: "rev-1", BudgetMiB: 25416, StartAt: &later})
	if err != nil || !explicit.BudgetMeasured {
		t.Fatalf("explicit suggested budget must be marked measured: %+v %v", explicit, err)
	}

	// Every hold event sits on a card chain; chains stay intact.
	var holdEvents int
	if err := fix.pool.QueryRow(ctx, `SELECT count(*) FROM station.gpu_scheduler_events WHERE entity_type='hold'`).Scan(&holdEvents); err != nil || holdEvents < 6 {
		t.Fatalf("hold events: %d %v", holdEvents, err)
	}
	verifyChains(t, fix.pool)
}

func TestLeaseAdminPatchAndTerminateDB(t *testing.T) {
	fix := setupHoldDB(t)
	ctx := context.Background()
	admin := scheduler.CallerIdentity{AppID: "station-admin", Kind: scheduler.CallerAdmin}
	video := scheduler.CallerIdentity{AppID: "app-video", Kind: scheduler.CallerConsumer}
	l := fix.acquire(t, "app-video", nil, "pod-video-1")

	budget := int64(12000)
	if err := fix.lm.PatchLease(ctx, video, l.LeaseID, LeasePatchRequest{BudgetMiB: &budget}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("consumer patch must be forbidden: %v", err)
	}
	var versionBefore int64
	_ = fix.pool.QueryRow(ctx, `SELECT version FROM station.gpu_resource_leases WHERE lease_id=$1`, l.LeaseID).Scan(&versionBefore)
	dl := fix.clock().Add(5 * time.Minute)
	if err := fix.lm.PatchLease(ctx, admin, l.LeaseID, LeasePatchRequest{BudgetMiB: &budget, AdminDeadlineAt: &dl, ActorUserID: "Mengsk"}); err != nil {
		t.Fatalf("patch lease: %v", err)
	}
	var gotBudget, versionAfter int64
	_ = fix.pool.QueryRow(ctx, `SELECT peak_budget_mib, version FROM station.gpu_resource_leases WHERE lease_id=$1`, l.LeaseID).Scan(&gotBudget, &versionAfter)
	if gotBudget != 12000 || versionAfter != versionBefore {
		t.Fatalf("budget=%d version %d->%d (version must not change)", gotBudget, versionBefore, versionAfter)
	}
	fix.tick(t)
	if fix.pods.has("pod-video-1") {
		t.Fatal("deadline not reached yet")
	}
	fix.advance(t, 6*time.Minute)
	fix.tick(t)
	if !fix.pods.has("pod-video-1") {
		t.Fatalf("admin deadline should terminate the pod: %v", fix.pods.deleted)
	}

	l2 := fix.acquire(t, "app-video", nil, "pod-video-2")
	if err := fix.lm.TerminateLease(ctx, admin, l2.LeaseID, ActionRequest{ActorUserID: "Mengsk", Reason: "test"}); err != nil {
		t.Fatalf("terminate: %v (lease %+v)", err, l2)
	}
	if st, reason := fix.leaseState(t, l2.LeaseID); st != "reclaiming" || reason != "guard_sealed" || !fix.pods.has("pod-video-2") {
		t.Fatalf("terminated lease: %s/%s deleted=%v", st, reason, fix.pods.deleted)
	}
	fix.reconcile(t)
	if st, _ := fix.leaseState(t, l2.LeaseID); st != "released" {
		t.Fatalf("reconcile should reclaim terminated lease, got %s", st)
	}
	verifyChains(t, fix.pool)
}

type modeRoutingVerifier struct {
	mu          sync.Mutex
	cardIdleOK  bool
	unknownNode bool
}

func (v *modeRoutingVerifier) VerifyTerminated(_ context.Context, req scheduler.VerifyTerminatedRequest) (scheduler.VerifyTerminatedResult, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if req.Mode == "card_idle" {
		if v.unknownNode {
			return scheduler.VerifyTerminatedResult{ErrorCode: "UNKNOWN_NODE_STATE"}, nil
		}
		if !v.cardIdleOK {
			return scheduler.VerifyTerminatedResult{Verified: false}, nil
		}
		return scheduler.VerifyTerminatedResult{Verified: true, MeasuredFreeVRAMMiB: 32000}, nil
	}
	return scheduler.VerifyTerminatedResult{ErrorCode: "UNKNOWN_NODE_STATE"}, nil
}

// Bug 2026-12-15: a lease bound to an unobserved container identity enters reconciling on
// normal container_exited release; admin TerminateLease settles it via card_idle once the GPU is idle.
func TestTerminateUnobservedContainerSettlesViaCardIdleDB(t *testing.T) {
	fix := setupHoldDB(t)
	ctx := context.Background()
	mv := &modeRoutingVerifier{cardIdleOK: false}
	fix.sched.Verifier = mv
	fix.lm.Idle = fix.sched

	holder := scheduler.CallerIdentity{AppID: "world-stage-ue5", Kind: scheduler.CallerConsumer}
	admin := scheduler.CallerIdentity{AppID: "station-admin", Kind: scheduler.CallerAdmin}

	leased := fix.acquire(t, "world-stage-ue5", []string{"GPU-0000"}, "")
	unobservedPod := "99999999-8888-7777-6666-555555555555"
	bound, err := fix.sched.BindTarget(ctx, holder, leased.LeaseID, scheduler.BindTargetRequest{
		IdempotencyKey: "bind-unobserved", FencingToken: leased.FencingToken,
		PodUID: unobservedPod, ContainerID: strings.Repeat("f", 64), BootID: "boot-never-seen",
		ActualGPUUUIDs: []string{"GPU-0000"},
	})
	if err != nil || bound.State != "running" {
		t.Fatalf("bind unobserved: %+v %v", bound, err)
	}
	// Consumer cannot invoke admin card_idle mode.
	if _, err := fix.sched.Release(ctx, holder, leased.LeaseID, scheduler.ReleaseRequest{
		IdempotencyKey: "consumer-card-idle", FencingToken: bound.FencingToken, WorkerSettled: true, ReclaimMode: "card_idle",
	}); !errors.Is(err, scheduler.ErrForbiddenCaller) {
		t.Fatalf("consumer card_idle must be forbidden, got %v", err)
	}
	// Normal consumer release fails with UNKNOWN_NODE_STATE and moves lease into reconciling.
	if _, err := fix.sched.Release(ctx, holder, leased.LeaseID, scheduler.ReleaseRequest{
		IdempotencyKey: "consumer-rel", FencingToken: bound.FencingToken, WorkerSettled: true,
	}); !errors.Is(err, scheduler.ErrNodeStateUnknown) {
		t.Fatalf("expected ErrNodeStateUnknown, got %v", err)
	}
	if st, _ := fix.leaseState(t, leased.LeaseID); st != "reconciling" {
		t.Fatalf("expected reconciling, got %s", st)
	}
	// First terminate while GPU is still busy: pod is deleted & sealed, card_idle fails without erroring out.
	if err := fix.lm.TerminateLease(ctx, admin, leased.LeaseID, ActionRequest{ActorUserID: "Mengsk", Reason: "unobserved container"}); err != nil {
		t.Fatalf("terminate while busy: %v", err)
	}
	if !fix.pods.has(unobservedPod) {
		t.Fatalf("expected unobserved pod delete requested: %v", fix.pods.deleted)
	}
	if st, _ := fix.leaseState(t, leased.LeaseID); st == "released" {
		t.Fatalf("busy card must not settle lease yet")
	}
	// Once card is idle, ReleaseCardIdle / second TerminateLease settles lease to released and card to ready.
	mv.mu.Lock()
	mv.cardIdleOK = true
	mv.mu.Unlock()
	if err := fix.sched.ReleaseCardIdle(ctx, leased.LeaseID); err != nil {
		t.Fatalf("ReleaseCardIdle on clean GPU: %v", err)
	}
	if st, _ := fix.leaseState(t, leased.LeaseID); st != "released" {
		t.Fatalf("expected released after card_idle proof, got %s", st)
	}
	verifyChains(t, fix.pool)
}

func verifyChains(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT c.gpu_uuid, c.last_event_seq, count(e.event_id)
		  FROM station.gpu_physical_cards c
		  LEFT JOIN station.gpu_scheduler_events e ON e.station_id=c.station_id AND e.node_uid=c.node_uid AND e.gpu_uuid=c.gpu_uuid
		 GROUP BY c.gpu_uuid, c.last_event_seq`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var gpu string
		var last, n int64
		if err := rows.Scan(&gpu, &last, &n); err != nil {
			t.Fatal(err)
		}
		if last != n {
			t.Fatalf("card %s chain head %d != events %d", gpu, last, n)
		}
	}
}

// T4.1 findings: an unpinned worker that actually runs on a held card must not be
// rebound onto it, and a queued lease waits until people remove it.
func TestHoldRebindGateAndQueueWithoutTimeoutDB(t *testing.T) {
	fix := setupHoldDB(t)
	ctx := context.Background()
	world := scheduler.CallerIdentity{AppID: "world-stage-ue5", Kind: scheduler.CallerConsumer}
	imgCaller := scheduler.CallerIdentity{AppID: "app-image", Kind: scheduler.CallerConsumer}
	videoCaller := scheduler.CallerIdentity{AppID: "app-video", Kind: scheduler.CallerConsumer}
	adminCaller := scheduler.CallerIdentity{AppID: "station-admin", Kind: scheduler.CallerAdmin}

	h, err := fix.lm.Create(ctx, world, CreateRequest{IdempotencyKey: "rebind-hold", BudgetMiB: 8192, PreferredGPUUUID: "GPU-0000"})
	if err != nil {
		t.Fatal(err)
	}
	fix.tick(t)
	if h, _ = fix.lm.Get(ctx, world, h.HoldID, false); h.State != StateActive {
		t.Fatalf("hold should be active: %+v", h)
	}

	// Rebind gate: the image lease is granted GPU-0001 but its worker reports GPU-0000.
	img := fix.acquire(t, "app-image", nil, "")
	if img.GPUUUID != "GPU-0001" {
		t.Fatalf("foreign lease should be granted GPU-0001: %+v", img)
	}
	bind := func(key, gpu string) error {
		_, err := fix.sched.BindTarget(ctx, imgCaller, img.LeaseID, scheduler.BindTargetRequest{
			IdempotencyKey: key, FencingToken: img.FencingToken,
			PodUID: "11111111-2222-3333-4444-555555555555", ContainerID: strings.Repeat("a", 64), BootID: "boot-1",
			ActualGPUUUIDs: []string{gpu},
		})
		return err
	}
	if err := bind("rebind-into-held", "GPU-0000"); !errors.Is(err, scheduler.ErrCardHeldExclusive) {
		t.Fatalf("rebind onto a card held for another app must be refused: %v", err)
	}
	if err := bind("bind-granted", "GPU-0001"); err != nil {
		t.Fatalf("bind on the granted card must still work: %v", err)
	}

	// Queue without timeout (2026-12-13 Mengsk): a lease that can only use the held
	// card stays queued however long nobody polls; an administrator cancel ends it.
	q := fix.acquire(t, "app-video", []string{"GPU-0000"}, "")
	if q.State != "queued" || q.BlockingReason != scheduler.HoldBlockingReason {
		t.Fatalf("lease limited to the held card must queue: %+v", q)
	}
	fix.advance(t, 2*time.Hour)
	fix.reconcile(t)
	if st, _ := fix.leaseState(t, q.LeaseID); st != "queued" {
		t.Fatalf("an unpolled queued lease must not time out, got %s", st)
	}
	if err := fix.lm.TerminateLease(ctx, adminCaller, q.LeaseID, ActionRequest{ActorUserID: "Mengsk", Reason: "人工清理排队"}); err != nil {
		t.Fatalf("admin cancel of a queued lease: %v", err)
	}
	if st, reason := fix.leaseState(t, q.LeaseID); st != "expired" || reason != "admin_cancelled" {
		t.Fatalf("cancelled queued lease: %s/%s", st, reason)
	}
	d, err := fix.sched.GetLease(ctx, videoCaller, q.LeaseID)
	if err != nil || d.State != "expired" {
		t.Fatalf("holder must see its cancelled lease as ended: %+v %v", d, err)
	}
	var cancelEvents int
	if err := fix.pool.QueryRow(ctx, `SELECT count(*) FROM station.gpu_scheduler_events WHERE entity_id=$1 AND reason_code='LEASE_ADMIN_CANCELLED_QUEUED'`, q.LeaseID).Scan(&cancelEvents); err != nil || cancelEvents != 1 {
		t.Fatalf("cancel must be audited once: %d %v", cancelEvents, err)
	}
}
