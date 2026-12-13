package scheduler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5"
)

// This file is the narrow surface internal/leasemgmt uses. It exposes the station card
// lock and the per-card hash-chained event append; nothing here touches lease reconcile.

const holdPathPrefix = "/internal/v1/gpu-scheduler/holds"

// LockedCard describes one physical card held FOR UPDATE inside CardTx.
type LockedCard struct {
	NodeUID      string
	GPUUUID      string
	GPUIndex     int
	TotalVRAMMiB int64
	// HoldCapacityMiB is the largest peak budget one holder could ever be admitted
	// with on this card: total minus driver overhead, quarantined memory and the
	// default admission headroom.
	HoldCapacityMiB int64
}

func holdCapacity(card cardLockState) int64 {
	overhead := card.DriverOverheadMiB
	if overhead <= 0 {
		overhead = DefaultDriverOverheadMiB
	}
	return card.TotalVRAMMiB - overhead - card.QuarantinedMiB - DefaultCardHeadroomMiB
}

// CancelQueuedLease ends a queued or draining lease on an administrator's request:
// it releases any card reservation and marks the lease expired, so the holder's
// next poll sees it ended. It returns the holder app, or ErrLeaseInactive when the
// lease is no longer waiting.
func (c *CardTx) CancelQueuedLease(ctx context.Context, leaseID, reason string) (string, error) {
	var state, app string
	err := c.Tx.QueryRow(ctx, `SELECT state, holder_app_id FROM station.gpu_resource_leases
		WHERE lease_id = $1 FOR UPDATE`, leaseID).Scan(&state, &app)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrLeaseNotFound
	}
	if err != nil {
		return "", err
	}
	if state != "queued" && state != "draining" {
		return app, ErrLeaseInactive
	}
	stationID := ""
	if len(c.cards) > 0 {
		stationID = c.cards[0].StationID
	}
	if err := clearLeaseReservationsTx(ctx, c.Tx, stationID, leaseID, c.cards, "", reason); err != nil {
		return app, err
	}
	_, err = c.Tx.Exec(ctx, `UPDATE station.gpu_resource_leases
		SET state = 'expired', blocking_reason = 'admin_cancelled', expires_at = now(), version = version + 1, updated_at = now()
		WHERE lease_id = $1`, leaseID)
	return app, err
}

// CardEvent is one audit row appended to a card's event chain.
type CardEvent struct {
	EntityType string // "hold", "lease" or "admin"
	EntityID   string
	FromState  string
	ToState    string
	ReasonCode string
	BudgetMiB  int64
	Payload    map[string]any
}

// CardTx is a transaction in which every station card row is locked FOR UPDATE,
// serialising with admission and reconcile.
type CardTx struct {
	Tx    pgx.Tx
	cards []cardLockState
}

func (c *CardTx) Cards() []LockedCard {
	out := make([]LockedCard, 0, len(c.cards))
	for _, card := range c.cards {
		out = append(out, LockedCard{NodeUID: card.NodeUID, GPUUUID: card.GPUUUID, GPUIndex: card.GPUIndex, TotalVRAMMiB: card.TotalVRAMMiB, HoldCapacityMiB: holdCapacity(card)})
	}
	return out
}

func (c *CardTx) Card(gpuUUID string) (LockedCard, bool) {
	for _, card := range c.Cards() {
		if card.GPUUUID == gpuUUID {
			return card, true
		}
	}
	return LockedCard{}, false
}

// AppendEvent writes ev onto the chain of the given card.
func (c *CardTx) AppendEvent(ctx context.Context, gpuUUID string, ev CardEvent) error {
	for i := range c.cards {
		if c.cards[i].GPUUUID != gpuUUID {
			continue
		}
		_, _, err := appendCardEvent(ctx, c.Tx, &c.cards[i], eventRecordInput{
			EntityType: ev.EntityType,
			EntityID:   ev.EntityID,
			FromState:  ev.FromState,
			ToState:    ev.ToState,
			ReasonCode: ev.ReasonCode,
			BudgetMiB:  ev.BudgetMiB,
			Payload:    ev.Payload,
		})
		return err
	}
	return fmt.Errorf("card %s not locked", gpuUUID)
}

// InCardLock runs fn in a transaction holding all station card locks and commits on success.
func (s *Service) InCardLock(ctx context.Context, fn func(ctx context.Context, ct *CardTx) error) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollbackTx(tx)
	cards, err := lockCardsForUpdate(ctx, tx, s.StationID, "")
	if err != nil {
		return err
	}
	if err := fn(ctx, &CardTx{Tx: tx, cards: cards}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// IsAdminCaller reports whether a caller may perform administrator actions
// (the Studio administrator path arrives through station-core).
func IsAdminCaller(c CallerIdentity) bool {
	return c.Kind == CallerAdmin || c.AppID == "station-core"
}

// ExtensionHandler serves additional authenticated scheduler routes. It returns false
// when the route is not its own so the built-in routes run.
type ExtensionHandler interface {
	ServeScheduler(w http.ResponseWriter, r *http.Request, caller CallerIdentity) bool
}

func isHoldPath(path string) bool {
	return path == holdPathPrefix || strings.HasPrefix(path, holdPathPrefix+"/")
}

// WriteError maps scheduler errors to the standard JSON error response.
func WriteError(w http.ResponseWriter, err error) { writeMappedError(w, err) }

// WriteJSON writes a JSON response with the scheduler's encoder.
func WriteJSON(w http.ResponseWriter, status int, v any) { writeJSON(w, status, v) }

// SealLease applies the existing administrator guard seal to a live task lease: the
// holder's next heartbeat fails, the lease moves to reclaiming/guard_sealed, and the
// periodic reconcile reclaims it once the node agent proves the container exited.
// It returns the pod UID to delete so the container actually exits.
func (s *Service) SealLease(ctx context.Context, leaseID string) (string, error) {
	var generation int64
	var podUID, state string
	err := s.Pool.QueryRow(ctx, `SELECT fencing_token, pod_uid, state FROM station.gpu_resource_leases
		WHERE station_id=$1 AND lease_id=$2`, s.StationID, leaseID).Scan(&generation, &podUID, &state)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", ErrLeaseNotFound
		}
		return "", err
	}
	if strings.TrimSpace(podUID) == "" {
		return "", ErrLeaseInactive
	}
	if state == "running" || state == "leased" {
		if _, err := s.guard(ctx, CallerIdentity{Kind: CallerAdmin, AppID: "station-runtime-leasemgmt"}, GuardRequest{LeaseID: leaseID, Generation: generation, WorkerUID: podUID}, "seal"); err != nil {
			return "", err
		}
	}
	return podUID, nil
}
