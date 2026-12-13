package leasemgmt

import (
	"context"
	"time"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/scheduler"
)

const peakRefreshEvery = time.Minute

// Run advances holds until ctx ends.
func (s *Service) Run(ctx context.Context, every time.Duration) {
	if every <= 0 {
		every = 10 * time.Second
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := s.Tick(ctx); err != nil && ctx.Err() == nil {
			s.log().Warn("leasemgmt_tick_failed", "err", err.Error())
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

type tickPlan struct {
	leases        []string
	adminDeadline []adminDeadlineLease
	peakHolds     []Hold
}

type adminDeadlineLease struct {
	leaseID, podUID, gpu, state string
}

// Tick runs one pass: hold state machine, then pod deletions, then peak refresh.
func (s *Service) Tick(ctx context.Context) error {
	var plan tickPlan
	err := s.Locker.InCardLock(ctx, func(ctx context.Context, ct *scheduler.CardTx) error {
		p, err := s.advance(ctx, ct)
		plan = p
		return err
	})
	if err != nil {
		return err
	}
	s.terminateLeases(ctx, plan.leases)
	for _, l := range plan.adminDeadline {
		if err := s.terminateLease(ctx, l.leaseID); err != nil {
			s.log().Warn("leasemgmt_admin_deadline_delete_failed", "lease_id", l.leaseID, "err", err.Error())
			continue
		}
		if err := s.Locker.InCardLock(ctx, func(ctx context.Context, ct *scheduler.CardTx) error {
			tag, err := ct.Tx.Exec(ctx, `UPDATE station.gpu_resource_leases SET admin_deadline_at=NULL
				WHERE station_id=$1 AND lease_id=$2 AND admin_deadline_at IS NOT NULL`, s.StationID, l.leaseID)
			if err != nil || tag.RowsAffected() == 0 {
				return err
			}
			return ct.AppendEvent(ctx, l.gpu, scheduler.CardEvent{
				EntityType: "lease", EntityID: l.leaseID, FromState: l.state, ToState: l.state, ReasonCode: "LEASE_ADMIN_DEADLINE",
				Payload: map[string]any{"pod_uid": l.podUID},
			})
		}); err != nil {
			s.log().Warn("leasemgmt_admin_deadline_record_failed", "lease_id", l.leaseID, "err", err.Error())
		}
	}
	s.refreshPeaks(ctx, plan.peakHolds)
	return nil
}

func (s *Service) advance(ctx context.Context, ct *scheduler.CardTx) (tickPlan, error) {
	var plan tickPlan
	now := s.now()
	holds, err := s.loadOpenHolds(ctx, ct.Tx)
	if err != nil {
		return plan, err
	}
	for _, h := range holds {
		before := h.State
		h, err := s.step(ctx, ct, h, now, &plan)
		if err != nil {
			return plan, err
		}
		// Ending -> closed still gets one final peak read for the closed window.
		if h.State == StateActive || h.State == StateEnding || (before == StateEnding && h.State == StateClosed) {
			plan.peakHolds = append(plan.peakHolds, h)
		}
	}
	rows, err := ct.Tx.Query(ctx, `SELECT lease_id::text, pod_uid, gpu_uuids[1], state
		FROM station.gpu_resource_leases
		WHERE station_id=$1 AND admin_deadline_at IS NOT NULL AND admin_deadline_at <= $2
		  AND state = ANY($3) AND pod_uid <> '' AND cardinality(gpu_uuids) > 0`, s.StationID, now, liveLeaseStates)
	if err != nil {
		return plan, err
	}
	defer rows.Close()
	for rows.Next() {
		var l adminDeadlineLease
		if err := rows.Scan(&l.leaseID, &l.podUID, &l.gpu, &l.state); err != nil {
			return plan, err
		}
		plan.adminDeadline = append(plan.adminDeadline, l)
	}
	return plan, rows.Err()
}

// step applies at most one transition per hold per tick.
func (s *Service) step(ctx context.Context, ct *scheduler.CardTx, h Hold, now time.Time, plan *tickPlan) (Hold, error) {
	pastDeadline := h.DeadlineAt != nil && !h.DeadlineAt.After(now)
	switch h.State {
	case StateScheduled:
		if pastDeadline {
			return s.transition(ctx, ct, h, StateFailed, "HOLD_NOT_STARTED_BEFORE_DEADLINE", "deadline_before_start", nil)
		}
		if !h.StartAt.Add(-s.barrierLead()).After(now) {
			return s.transition(ctx, ct, h, StateWaiting, "HOLD_BARRIER", "", nil)
		}
	case StateWaiting:
		if pastDeadline {
			out, err := s.transition(ctx, ct, h, StateFailed, "HOLD_NOT_STARTED_BEFORE_DEADLINE", "deadline_before_start", nil)
			if err != nil {
				return out, err
			}
			ids, err := s.holderLeaseIDs(ctx, ct.Tx, h)
			plan.leases = append(plan.leases, ids...)
			return out, err
		}
		if h.StartAt.After(now) {
			return h, nil
		}
		foreign, err := s.foreignLeases(ctx, ct.Tx, h)
		if err != nil {
			return h, err
		}
		res, err := s.foreignResidencies(ctx, ct.Tx, h)
		if err != nil {
			return h, err
		}
		if len(foreign) == 0 && len(res) == 0 {
			return s.transition(ctx, ct, h, StateActive, "HOLD_ACTIVE", "", nil)
		}
		if h.BlockingReason != "card_busy_other_apps" {
			_, err := ct.Tx.Exec(ctx, `UPDATE station.gpu_card_holds SET blocking_reason='card_busy_other_apps', updated_at=now()
				WHERE station_id=$1 AND hold_id=$2`, s.StationID, h.HoldID)
			h.BlockingReason = "card_busy_other_apps"
			return h, err
		}
	case StateActive:
		if pastDeadline {
			out, err := s.transition(ctx, ct, h, StateEnding, "HOLD_DEADLINE", "deadline", nil)
			if err != nil {
				return out, err
			}
			ids, err := s.holderLeaseIDs(ctx, ct.Tx, h)
			plan.leases = append(plan.leases, ids...)
			return out, err
		}
	case StateEnding:
		holderLeases, err := s.leasesOnCard(ctx, ct.Tx, h.GPUUUID, h.HolderAppID, false)
		if err != nil {
			return h, err
		}
		if len(holderLeases) == 0 {
			return s.transition(ctx, ct, h, StateClosed, "HOLD_CLOSED", "", nil)
		}
		// Seal and delete are idempotent; retry each tick until reconcile has reclaimed them.
		for _, l := range holderLeases {
			plan.leases = append(plan.leases, l.leaseID)
		}
	}
	return h, nil
}

// refreshPeaks records the measured card peak for active/ending holds once per minute.
func (s *Service) refreshPeaks(ctx context.Context, holds []Hold) {
	if s.Peaks == nil {
		return
	}
	now := s.now()
	s.peakMu.Lock()
	if s.peakSeenAt == nil {
		s.peakSeenAt = map[string]time.Time{}
	}
	var due []Hold
	for _, h := range holds {
		if h.ActivatedAt == nil {
			continue
		}
		if last, ok := s.peakSeenAt[h.HoldID]; ok && now.Sub(last) < peakRefreshEvery && h.State == StateActive {
			continue
		}
		if h.State == StateClosed {
			delete(s.peakSeenAt, h.HoldID)
		} else {
			s.peakSeenAt[h.HoldID] = now
		}
		due = append(due, h)
	}
	s.peakMu.Unlock()
	for _, h := range due {
		until := now
		if h.EndedAt != nil {
			until = *h.EndedAt
		}
		pods, err := s.holderPods(ctx, h, *h.ActivatedAt)
		if err != nil || len(pods) == 0 {
			continue // nothing of the holder ran yet: stay unmeasured, never borrow others' usage
		}
		peak, ok, err := s.Peaks.CardPeak(ctx, h.GPUUUID, pods, *h.ActivatedAt, until)
		if err != nil || !ok {
			continue
		}
		if _, err := s.Pool.Exec(ctx, `UPDATE station.gpu_card_holds
			SET observed_peak_mib = GREATEST(COALESCE(observed_peak_mib,0), $3)
			WHERE station_id=$1 AND hold_id=$2 AND state IN ('active','ending','closed')`, s.StationID, h.HoldID, peak); err != nil {
			s.log().Warn("leasemgmt_peak_update_failed", "hold_id", h.HoldID, "err", err.Error())
		}
	}
}
