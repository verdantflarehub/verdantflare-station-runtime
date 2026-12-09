package scheduler

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrAppStopped is returned when a holder app's desired_state is stopped or
// unknown/unreachable during lease acquisition (fail-closed per lifecycle-v2 §9.3).
var ErrAppStopped = errors.New("APP_STOPPED")

// DesiredStateChecker verifies whether a holder app is permitted to acquire new GPU leases.
type DesiredStateChecker interface {
	CheckDesiredState(ctx context.Context, appID string) (desiredState string, known bool, err error)
}

// DBDesiredStateChecker reads app_installations.desired_state from Station Core's database.
type DBDesiredStateChecker struct {
	Pool      *pgxpool.Pool
	StationID string
}

func (c *DBDesiredStateChecker) CheckDesiredState(ctx context.Context, appID string) (string, bool, error) {
	if c == nil || c.Pool == nil || c.StationID == "" || appID == "" {
		return "", false, errors.New("desired state store unavailable")
	}
	var desired string
	err := c.Pool.QueryRow(ctx, `SELECT desired_state FROM station.app_installations WHERE station_id=$1 AND app_id=$2 AND state<>'removed' LIMIT 1`, c.StationID, appID).Scan(&desired)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return desired, true, nil
}

func (s *Service) checkStopGate(ctx context.Context, appID string) error {
	if s == nil || s.StopGate == nil || appID == "" {
		return nil
	}
	desired, known, err := s.StopGate.CheckDesiredState(ctx, appID)
	if err != nil || !known || desired != "running" {
		return ErrAppStopped
	}
	return nil
}
