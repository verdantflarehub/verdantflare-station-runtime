package executor

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const defaultExecutionTimeout = 15 * time.Minute

type executionReaperTx interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (s *Service) effectiveTimeout() time.Duration {
	if s != nil && s.Timeout > 0 {
		return s.Timeout
	}
	return defaultExecutionTimeout
}

func hasReadableCoreOperationsTable(ctx context.Context, tx executionReaperTx) (bool, error) {
	var ok bool
	err := tx.QueryRow(
		ctx,
		`SELECT CASE WHEN to_regclass('station.app_operations') IS NOT NULL THEN has_table_privilege(to_regclass('station.app_operations'), 'SELECT') ELSE false END`,
	).Scan(&ok)
	return ok, err
}

func isCoreOperationTerminal(ctx context.Context, tx executionReaperTx, operationID string) (bool, error) {
	hasCoreOps, err := hasReadableCoreOperationsTable(ctx, tx)
	if err != nil || !hasCoreOps {
		return false, err
	}
	var terminal bool
	err = tx.QueryRow(
		ctx,
		`SELECT EXISTS(SELECT 1 FROM station.app_operations WHERE operation_id=$1 AND status IN ('succeeded','failed'))`,
		operationID,
	).Scan(&terminal)
	return terminal, err
}

// reapStaleExecutions self-heals orphaned status='running' rows in
// station.runtime_app_executions for (stationID, appID) under the caller's
// per-app advisory lock before mutual-exclusion checks.
// An execution row is reaped to status='failed' if either:
//  1. created_at is older than now - timeout, OR
//  2. Core's authoritative station.app_operations table already marked that
//     operation_id terminal ('succeeded' or 'failed', e.g. SweepExpired
//     OPERATION_TIMEOUT).
func reapStaleExecutions(ctx context.Context, tx executionReaperTx, stationID, appID string, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = defaultExecutionTimeout
	}
	cutoff := time.Now().UTC().Add(-timeout)
	hasCoreOps, err := hasReadableCoreOperationsTable(ctx, tx)
	if err != nil {
		return err
	}
	if hasCoreOps {
		_, err = tx.Exec(ctx, `UPDATE station.runtime_app_executions e
			SET status = 'failed',
			    error_code = CASE WHEN e.error_code = '' THEN 'OPERATION_SUPERSEDED' ELSE e.error_code END,
			    error_message = 'superseded after operation terminal or timeout',
			    updated_at = now()
			WHERE e.station_id = $1
			  AND e.app_id = $2
			  AND e.status = 'running'
			  AND (
			      e.created_at < $3
			      OR EXISTS (
			          SELECT 1
			            FROM station.app_operations o
			           WHERE o.operation_id = e.operation_id
			             AND o.status IN ('succeeded', 'failed')
			      )
			  )`, stationID, appID, cutoff)
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE station.runtime_app_executions e
		SET status = 'failed',
		    error_code = CASE WHEN e.error_code = '' THEN 'OPERATION_SUPERSEDED' ELSE e.error_code END,
		    error_message = 'superseded after operation terminal or timeout',
		    updated_at = now()
		WHERE e.station_id = $1
		  AND e.app_id = $2
		  AND e.status = 'running'
		  AND e.created_at < $3`, stationID, appID, cutoff)
	return err
}
