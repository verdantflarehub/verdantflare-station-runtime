package leasemgmt

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/scheduler"
)

// CardLocker is the scheduler surface this package depends on.
type CardLocker interface {
	InCardLock(ctx context.Context, fn func(ctx context.Context, ct *scheduler.CardTx) error) error
}

// CardIdleReleaser finishes a lease the node cannot attribute to a container by proving the whole
// card is idle (scheduler admin card_idle release). Optional.
type CardIdleReleaser interface {
	ReleaseCardIdle(ctx context.Context, leaseID string) error
}

// PodKiller deletes a workload pod by UID; a missing pod is not an error.
type PodKiller interface {
	DeletePodByUID(ctx context.Context, podUID string) error
}

// LeaseSealer applies the scheduler's existing guard seal and returns the lease pod UID.
type LeaseSealer interface {
	SealLease(ctx context.Context, leaseID string) (string, error)
}

// PeakSource reads measured VRAM from Prometheus.
type PeakSource interface {
	// CardPeak is the max, since `since`, of the VRAM summed over the given pods on
	// the card (the holder's own pods; other apps' containers never count).
	CardPeak(ctx context.Context, gpuUUID string, pods []string, since, now time.Time) (int64, bool, error)
	// CardSeries is the per-minute VRAM of the same pods for the detail curve.
	CardSeries(ctx context.Context, gpuUUID string, pods []string, from, to time.Time) ([]UsagePoint, error)
}

type Service struct {
	Locker      CardLocker
	Sealer      LeaseSealer
	Pool        *pgxpool.Pool
	StationID   string
	Pods        PodKiller
	Idle        CardIdleReleaser
	Peaks       PeakSource
	Logger      *slog.Logger
	Now         func() time.Time
	BarrierLead time.Duration // how long before start_at the card closes to other apps

	peakMu     sync.Mutex
	peakSeenAt map[string]time.Time
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func (s *Service) barrierLead() time.Duration {
	if s.BarrierLead > 0 {
		return s.BarrierLead
	}
	return 10 * time.Minute
}

func (s *Service) log() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

const holdColumns = `hold_id::text, node_uid, gpu_uuid, preferred_gpu_uuid, holder_app_id, purpose,
	requested_by, created_by_admin, config_key, start_at, deadline_at, budget_mib, budget_measured,
	observed_peak_mib, state, blocking_reason, end_reason, activated_at, ended_at, version,
	created_at, updated_at`

func scanHold(row pgx.Row) (Hold, error) {
	var h Hold
	err := row.Scan(&h.HoldID, &h.NodeUID, &h.GPUUUID, &h.PreferredGPUUUID, &h.HolderAppID, &h.Purpose,
		&h.RequestedBy, &h.CreatedByAdmin, &h.ConfigKey, &h.StartAt, &h.DeadlineAt, &h.BudgetMiB, &h.BudgetMeasured,
		&h.ObservedPeakMiB, &h.State, &h.BlockingReason, &h.EndReason, &h.ActivatedAt, &h.EndedAt, &h.Version,
		&h.CreatedAt, &h.UpdatedAt)
	return h, err
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func (s *Service) loadHold(ctx context.Context, q querier, holdID string, forUpdate bool) (Hold, error) {
	if _, err := uuid.Parse(holdID); err != nil {
		return Hold{}, ErrNotFound
	}
	sql := `SELECT ` + holdColumns + ` FROM station.gpu_card_holds WHERE station_id=$1 AND hold_id=$2`
	if forUpdate {
		sql += ` FOR UPDATE`
	}
	h, err := scanHold(q.QueryRow(ctx, sql, s.StationID, holdID))
	if errors.Is(err, pgx.ErrNoRows) {
		return Hold{}, ErrNotFound
	}
	return h, err
}

func (s *Service) loadOpenHolds(ctx context.Context, q querier) ([]Hold, error) {
	rows, err := q.Query(ctx, `SELECT `+holdColumns+` FROM station.gpu_card_holds
		WHERE station_id=$1 AND state = ANY($2) ORDER BY start_at, hold_id FOR UPDATE`, s.StationID, openHoldStates)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Hold
	for rows.Next() {
		h, err := scanHold(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

func trimLen(v string, max int) (string, error) {
	v = strings.TrimSpace(v)
	if len(v) > max {
		return "", ErrInvalid
	}
	return v, nil
}

// Suggest returns the budget proposal from the latest closed hold with the same key.
// holderPods lists the pods the holder app ran on the hold's card during [from, to],
// taken from its task leases. Design 第 4 章: a hold's usage is the holder's own pods
// on that card, so leftovers of other apps never inflate the measured peak.
func (s *Service) holderPods(ctx context.Context, h Hold, from time.Time) ([]string, error) {
	// Pods that were not running in the window simply have no samples there, so the
	// set only needs to be bounded, not exact: the holder's recent leases on this card.
	rows, err := s.Pool.Query(ctx, `SELECT pod_uid FROM station.gpu_resource_leases
		WHERE station_id=$1 AND holder_app_id=$2 AND pod_uid <> '' AND $3 = ANY(gpu_uuids)
		  AND created_at >= $4::timestamptz - interval '7 days'
		GROUP BY pod_uid ORDER BY max(created_at) DESC LIMIT 200`, s.StationID, h.HolderAppID, h.GPUUUID, from)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var pod string
		if err := rows.Scan(&pod); err != nil {
			return nil, err
		}
		out = append(out, pod)
	}
	return out, rows.Err()
}

func (s *Service) Suggest(ctx context.Context, holderAppID, configKey string) (Suggestion, error) {
	var peak *int64
	err := s.Pool.QueryRow(ctx, `SELECT observed_peak_mib FROM station.gpu_card_holds
		WHERE station_id=$1 AND holder_app_id=$2 AND config_key=$3 AND state='closed' AND observed_peak_mib IS NOT NULL
		ORDER BY ended_at DESC NULLS LAST LIMIT 1`, s.StationID, holderAppID, configKey).Scan(&peak)
	if errors.Is(err, pgx.ErrNoRows) {
		return Suggestion{}, nil
	}
	if err != nil {
		return Suggestion{}, err
	}
	return Suggestion{BudgetMiB: suggestBudget(*peak), PeakMiB: peak, Measured: true}, nil
}

// chooseCard picks the preferred card, else the lowest-index card with no overlapping
// open hold whose capacity can admit the budget. A card that can never fit the
// budget (for example because of quarantined memory) is never chosen.
func chooseCard(cards []scheduler.LockedCard, open []Hold, preferred string, budget int64, start time.Time, deadline *time.Time) (scheduler.LockedCard, error) {
	overlaps := func(gpu string) int {
		n := 0
		for _, h := range open {
			if h.GPUUUID == gpu && windowsOverlap(h.StartAt, h.DeadlineAt, start, deadline) {
				n++
			}
		}
		return n
	}
	if preferred != "" {
		for _, c := range cards {
			if c.GPUUUID == preferred {
				if overlaps(c.GPUUUID) > 0 {
					return scheduler.LockedCard{}, ErrConflict
				}
				if budget > c.HoldCapacityMiB {
					return scheduler.LockedCard{}, ErrCapacity
				}
				return c, nil
			}
		}
		return scheduler.LockedCard{}, ErrInvalid
	}
	sorted := append([]scheduler.LockedCard(nil), cards...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].GPUIndex < sorted[j].GPUIndex })
	tooSmall := false
	for _, c := range sorted {
		if overlaps(c.GPUUUID) != 0 {
			continue
		}
		if budget > c.HoldCapacityMiB {
			tooSmall = true
			continue
		}
		return c, nil
	}
	if tooSmall {
		return scheduler.LockedCard{}, ErrCapacity
	}
	return scheduler.LockedCard{}, ErrConflict
}

func actorPayload(caller scheduler.CallerIdentity, actor string) map[string]any {
	return map[string]any{"actor_user_id": actor, "caller_app_id": caller.AppID, "caller_kind": string(caller.Kind)}
}

func (s *Service) Create(ctx context.Context, caller scheduler.CallerIdentity, req CreateRequest) (Hold, error) {
	admin := scheduler.IsAdminCaller(caller)
	holder := strings.TrimSpace(req.HolderAppID)
	if holder == "" {
		holder = caller.AppID
	}
	if !admin && holder != caller.AppID {
		return Hold{}, ErrForbidden
	}
	if holder == "" || len(holder) > 128 {
		return Hold{}, ErrInvalid
	}
	idem := strings.TrimSpace(req.IdempotencyKey)
	if idem == "" || len(idem) > 256 {
		return Hold{}, ErrInvalid
	}
	purpose, err := trimLen(req.Purpose, 200)
	if err != nil {
		return Hold{}, err
	}
	configKey, err := trimLen(req.ConfigKey, 256)
	if err != nil {
		return Hold{}, err
	}
	actor, err := trimLen(req.ActorUserID, 128)
	if err != nil {
		return Hold{}, err
	}
	now := s.now()
	start := now
	if req.StartAt != nil && req.StartAt.After(now) {
		start = req.StartAt.UTC()
	}
	var deadline *time.Time
	if req.DeadlineAt != nil {
		d := req.DeadlineAt.UTC()
		if !d.After(start) {
			return Hold{}, ErrInvalid
		}
		deadline = &d
	}
	budget := req.BudgetMiB
	measured := false
	if budget > 0 && configKey != "" {
		// A caller that passes the measured suggestion (World does) gets the measured mark.
		if sug, err := s.Suggest(ctx, holder, configKey); err == nil && sug.Measured && sug.BudgetMiB == budget {
			measured = true
		}
	}
	if budget <= 0 {
		sug, err := s.Suggest(ctx, holder, configKey)
		if err != nil {
			return Hold{}, err
		}
		if !sug.Measured {
			return Hold{}, ErrInvalid
		}
		budget, measured = sug.BudgetMiB, true
	}
	if budget > 1<<20 {
		return Hold{}, ErrInvalid
	}
	requestedBy := actor
	if requestedBy == "" {
		requestedBy = caller.AppID
	}
	state := StateScheduled
	if !start.Add(-s.barrierLead()).After(now) {
		state = StateWaiting
	}

	var out Hold
	err = s.Locker.InCardLock(ctx, func(ctx context.Context, ct *scheduler.CardTx) error {
		existing, err := scanHold(ct.Tx.QueryRow(ctx, `SELECT `+holdColumns+` FROM station.gpu_card_holds
			WHERE station_id=$1 AND holder_app_id=$2 AND idempotency_key=$3`, s.StationID, holder, idem))
		if err == nil {
			out = existing
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		open, err := s.loadOpenHolds(ctx, ct.Tx)
		if err != nil {
			return err
		}
		card, err := chooseCard(ct.Cards(), open, strings.TrimSpace(req.PreferredGPUUUID), budget, start, deadline)
		if err != nil {
			return err
		}
		id := uuid.Must(uuid.NewV7()).String()
		out, err = scanHold(ct.Tx.QueryRow(ctx, `INSERT INTO station.gpu_card_holds(
				hold_id, station_id, node_uid, gpu_uuid, preferred_gpu_uuid, holder_app_id, idempotency_key,
				purpose, requested_by, created_by_admin, config_key, start_at, deadline_at, budget_mib,
				budget_measured, state)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
			RETURNING `+holdColumns,
			id, s.StationID, card.NodeUID, card.GPUUUID, strings.TrimSpace(req.PreferredGPUUUID), holder, idem,
			purpose, requestedBy, admin && holder != caller.AppID, configKey, start, deadline, budget, measured, state))
		if err != nil {
			return err
		}
		payload := actorPayload(caller, actor)
		payload["start_at"] = start.Format(time.RFC3339)
		if deadline != nil {
			payload["deadline_at"] = deadline.Format(time.RFC3339)
		}
		payload["holder_app_id"] = holder
		payload["purpose"] = purpose
		return ct.AppendEvent(ctx, card.GPUUUID, scheduler.CardEvent{
			EntityType: "hold", EntityID: id, ToState: state, ReasonCode: "HOLD_CREATED", BudgetMiB: budget, Payload: payload,
		})
	})
	return out, err
}

func (s *Service) List(ctx context.Context, caller scheduler.CallerIdentity, f ListFilter) ([]Hold, error) {
	if !scheduler.IsAdminCaller(caller) {
		if f.HolderAppID != "" && f.HolderAppID != caller.AppID {
			return nil, ErrForbidden
		}
		f.HolderAppID = caller.AppID
	}
	sql := `SELECT ` + holdColumns + ` FROM station.gpu_card_holds WHERE station_id=$1`
	args := []any{s.StationID}
	add := func(cond string, v any) {
		args = append(args, v)
		sql += fmt.Sprintf(" AND "+cond, len(args))
	}
	if f.HolderAppID != "" {
		add("holder_app_id=$%d", f.HolderAppID)
	}
	if f.GPUUUID != "" {
		add("gpu_uuid=$%d", f.GPUUUID)
	}
	if len(f.States) > 0 {
		add("state = ANY($%d)", f.States)
	}
	if f.To != nil {
		add("start_at < $%d", *f.To)
	}
	if f.From != nil {
		add("(deadline_at IS NULL OR deadline_at > $%d)", *f.From)
	}
	sql += ` ORDER BY start_at DESC, hold_id LIMIT 500`
	rows, err := s.Pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Hold{}
	for rows.Next() {
		h, err := scanHold(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

func (s *Service) Get(ctx context.Context, caller scheduler.CallerIdentity, holdID string, withSeries bool) (Hold, error) {
	h, err := s.loadHold(ctx, s.Pool, holdID, false)
	if err != nil {
		return Hold{}, err
	}
	if !scheduler.IsAdminCaller(caller) && h.HolderAppID != caller.AppID {
		return Hold{}, ErrNotFound
	}
	if withSeries && s.Peaks != nil && h.ActivatedAt != nil {
		to := s.now()
		if h.EndedAt != nil {
			to = *h.EndedAt
		}
		from := to.Add(-24 * time.Hour)
		if h.ActivatedAt.After(from) {
			from = *h.ActivatedAt
		}
		if to.After(from) {
			if pods, err := s.holderPods(ctx, h, from); err == nil && len(pods) > 0 {
				if series, err := s.Peaks.CardSeries(ctx, h.GPUUUID, pods, from, to); err == nil {
					h.Series = series
				}
			}
		}
	}
	return h, nil
}

func (s *Service) Patch(ctx context.Context, caller scheduler.CallerIdentity, holdID string, req PatchRequest) (Hold, error) {
	if !scheduler.IsAdminCaller(caller) {
		return Hold{}, ErrForbidden
	}
	actor, err := trimLen(req.ActorUserID, 128)
	if err != nil {
		return Hold{}, err
	}
	var out Hold
	err = s.Locker.InCardLock(ctx, func(ctx context.Context, ct *scheduler.CardTx) error {
		h, err := s.loadHold(ctx, ct.Tx, holdID, true)
		if err != nil {
			return err
		}
		if req.Version != h.Version {
			return ErrVersion
		}
		if h.State != StateScheduled && h.State != StateWaiting && h.State != StateActive {
			return ErrConflict
		}
		before := map[string]any{"budget_mib": h.BudgetMiB, "gpu_uuid": h.GPUUUID, "deadline_at": fmtTime(h.DeadlineAt)}
		next := h
		if req.BudgetMiB != nil {
			if *req.BudgetMiB <= 0 || *req.BudgetMiB > 1<<20 {
				return ErrInvalid
			}
			next.BudgetMiB = *req.BudgetMiB
		}
		if req.ClearDeadline {
			next.DeadlineAt = nil
		} else if req.DeadlineAt != nil {
			d := req.DeadlineAt.UTC()
			if !d.After(next.StartAt) || !d.After(s.now()) {
				return ErrInvalid
			}
			next.DeadlineAt = &d
		}
		if req.PreferredGPUUUID != nil && *req.PreferredGPUUUID != h.GPUUUID {
			if h.State == StateActive {
				return ErrConflict
			}
			if _, ok := ct.Card(*req.PreferredGPUUUID); !ok {
				return ErrInvalid
			}
			next.GPUUUID = *req.PreferredGPUUUID
			next.PreferredGPUUUID = *req.PreferredGPUUUID
		}
		open, err := s.loadOpenHolds(ctx, ct.Tx)
		if err != nil {
			return err
		}
		for _, o := range open {
			if o.HoldID != h.HoldID && o.GPUUUID == next.GPUUUID && windowsOverlap(o.StartAt, o.DeadlineAt, next.StartAt, next.DeadlineAt) {
				return ErrConflict
			}
		}
		card, _ := ct.Card(next.GPUUUID)
		if next.BudgetMiB > card.HoldCapacityMiB {
			return ErrCapacity
		}
		out, err = scanHold(ct.Tx.QueryRow(ctx, `UPDATE station.gpu_card_holds
			SET budget_mib=$3, deadline_at=$4, gpu_uuid=$5, node_uid=$6, preferred_gpu_uuid=$7,
			    budget_measured = budget_measured AND budget_mib=$3, version=version+1, updated_at=now()
			WHERE station_id=$1 AND hold_id=$2 RETURNING `+holdColumns,
			s.StationID, h.HoldID, next.BudgetMiB, next.DeadlineAt, next.GPUUUID, card.NodeUID, next.PreferredGPUUUID))
		if err != nil {
			return err
		}
		payload := actorPayload(caller, actor)
		payload["before"] = before
		payload["after"] = map[string]any{"budget_mib": out.BudgetMiB, "gpu_uuid": out.GPUUUID, "deadline_at": fmtTime(out.DeadlineAt)}
		return ct.AppendEvent(ctx, out.GPUUUID, scheduler.CardEvent{
			EntityType: "hold", EntityID: h.HoldID, FromState: h.State, ToState: out.State, ReasonCode: "HOLD_ADMIN_PATCHED", BudgetMiB: out.BudgetMiB, Payload: payload,
		})
	})
	return out, err
}

func fmtTime(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// transition updates state fields and appends the matching card event.
func (s *Service) transition(ctx context.Context, ct *scheduler.CardTx, h Hold, to, reason, endReason string, payload map[string]any) (Hold, error) {
	now := s.now()
	var activated, ended *time.Time
	if to == StateActive && h.ActivatedAt == nil {
		activated = &now
	}
	if to == StateClosed || to == StateFailed || to == StateCancelled {
		ended = &now
	}
	out, err := scanHold(ct.Tx.QueryRow(ctx, `UPDATE station.gpu_card_holds
		SET state=$3, blocking_reason='none', end_reason=CASE WHEN $4<>'' THEN $4 ELSE end_reason END,
		    activated_at=COALESCE(activated_at,$5), ended_at=COALESCE(ended_at,$6),
		    version=version+1, updated_at=now()
		WHERE station_id=$1 AND hold_id=$2 RETURNING `+holdColumns,
		s.StationID, h.HoldID, to, endReason, activated, ended))
	if err != nil {
		return Hold{}, err
	}
	if payload == nil {
		payload = map[string]any{}
	}
	if endReason != "" {
		payload["end_reason"] = endReason
	}
	err = ct.AppendEvent(ctx, h.GPUUUID, scheduler.CardEvent{
		EntityType: "hold", EntityID: h.HoldID, FromState: h.State, ToState: to, ReasonCode: reason, BudgetMiB: h.BudgetMiB, Payload: payload,
	})
	return out, err
}

func (s *Service) Release(ctx context.Context, caller scheduler.CallerIdentity, holdID string, req ActionRequest) (Hold, error) {
	admin := scheduler.IsAdminCaller(caller)
	actor, err := trimLen(req.ActorUserID, 128)
	if err != nil {
		return Hold{}, err
	}
	var out Hold
	var toEnd []string
	err = s.Locker.InCardLock(ctx, func(ctx context.Context, ct *scheduler.CardTx) error {
		h, err := s.loadHold(ctx, ct.Tx, holdID, true)
		if err != nil {
			return err
		}
		if !admin && h.HolderAppID != caller.AppID {
			return ErrNotFound
		}
		payload := actorPayload(caller, actor)
		endReason := "holder_released"
		if admin && h.HolderAppID != caller.AppID {
			endReason = "admin_released"
		}
		switch h.State {
		case StateScheduled:
			out, err = s.transition(ctx, ct, h, StateCancelled, "HOLD_CANCELLED", endReason, payload)
			return err
		case StateWaiting:
			if h.ActivatedAt == nil {
				out, err = s.transition(ctx, ct, h, StateCancelled, "HOLD_CANCELLED", endReason, payload)
				if err != nil {
					return err
				}
				toEnd, err = s.holderLeaseIDs(ctx, ct.Tx, h)
				return err
			}
			fallthrough
		case StateActive:
			out, err = s.transition(ctx, ct, h, StateEnding, "HOLD_RELEASED", endReason, payload)
			if err != nil {
				return err
			}
			toEnd, err = s.holderLeaseIDs(ctx, ct.Tx, h)
			return err
		default:
			out = h
			return nil
		}
	})
	if err == nil {
		s.terminateLeases(ctx, toEnd)
	}
	return out, err
}

// ForceClear terminates other apps' task leases on the card of a waiting hold.
// Residencies (ComfyUI/Blender instances) are reported, not touched: they go through
// the existing administrator force-drain with its instance confirmation.
func (s *Service) ForceClear(ctx context.Context, caller scheduler.CallerIdentity, holdID string, req ActionRequest) (ForceClearResult, error) {
	if !scheduler.IsAdminCaller(caller) {
		return ForceClearResult{}, ErrForbidden
	}
	actor, err := trimLen(req.ActorUserID, 128)
	if err != nil {
		return ForceClearResult{}, err
	}
	var res ForceClearResult
	var toEnd []string
	err = s.Locker.InCardLock(ctx, func(ctx context.Context, ct *scheduler.CardTx) error {
		h, err := s.loadHold(ctx, ct.Tx, holdID, true)
		if err != nil {
			return err
		}
		if h.State != StateWaiting {
			return ErrConflict
		}
		foreign, err := s.foreignLeases(ctx, ct.Tx, h)
		if err != nil {
			return err
		}
		res.BlockingResidences, err = s.foreignResidencies(ctx, ct.Tx, h)
		if err != nil {
			return err
		}
		for _, l := range foreign {
			res.TerminatedLeases = append(res.TerminatedLeases, l.leaseID)
			toEnd = append(toEnd, l.leaseID)
			if err := ct.AppendEvent(ctx, h.GPUUUID, scheduler.CardEvent{
				EntityType: "lease", EntityID: l.leaseID, FromState: l.state, ToState: l.state, ReasonCode: "LEASE_FORCE_CLEARED_BY_HOLD",
				Payload: map[string]any{"hold_id": h.HoldID, "holder_app_id": l.app, "actor_user_id": actor, "pod_uid": l.podUID},
			}); err != nil {
				return err
			}
		}
		payload := actorPayload(caller, actor)
		payload["terminated_leases"] = res.TerminatedLeases
		payload["blocking_residencies"] = res.BlockingResidences
		if err := ct.AppendEvent(ctx, h.GPUUUID, scheduler.CardEvent{
			EntityType: "hold", EntityID: h.HoldID, FromState: h.State, ToState: h.State, ReasonCode: "HOLD_FORCE_CLEAR", BudgetMiB: h.BudgetMiB, Payload: payload,
		}); err != nil {
			return err
		}
		res.Hold = h
		return nil
	})
	if err == nil {
		s.terminateLeases(ctx, toEnd)
		if res.TerminatedLeases == nil {
			res.TerminatedLeases = []string{}
		}
		if res.BlockingResidences == nil {
			res.BlockingResidences = []string{}
		}
	}
	return res, err
}

type leaseRef struct {
	leaseID, podUID, app, state string
	budget                      int64
}

func (s *Service) leasesOnCard(ctx context.Context, tx pgx.Tx, gpuUUID, holderApp string, foreign bool) ([]leaseRef, error) {
	op := "="
	if foreign {
		op = "<>"
	}
	rows, err := tx.Query(ctx, `SELECT lease_id::text, pod_uid, holder_app_id, state, peak_budget_mib
		FROM station.gpu_resource_leases
		WHERE station_id=$1 AND state = ANY($2) AND $3 = ANY(gpu_uuids || reserved_gpu_uuids)
		  AND holder_app_id `+op+` $4
		ORDER BY lease_id`, s.StationID, liveLeaseStates, gpuUUID, holderApp)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []leaseRef
	for rows.Next() {
		var l leaseRef
		if err := rows.Scan(&l.leaseID, &l.podUID, &l.app, &l.state, &l.budget); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

func (s *Service) foreignLeases(ctx context.Context, tx pgx.Tx, h Hold) ([]leaseRef, error) {
	return s.leasesOnCard(ctx, tx, h.GPUUUID, h.HolderAppID, true)
}

func (s *Service) holderLeaseIDs(ctx context.Context, tx pgx.Tx, h Hold) ([]string, error) {
	ls, err := s.leasesOnCard(ctx, tx, h.GPUUUID, h.HolderAppID, false)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, l := range ls {
		ids = append(ids, l.leaseID)
	}
	return ids, nil
}

// foreignResidencies lists other apps' instances still holding VRAM on the card.
func (s *Service) foreignResidencies(ctx context.Context, tx pgx.Tx, h Hold) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT instance_id FROM station.gpu_instance_residency
		WHERE station_id=$1 AND gpu_uuid=$2 AND app_id<>$3
		  AND residency_state <> 'zero_vram_standby'
		  AND (COALESCE(vram_allocated_mib,0) > 0 OR pinned_budget_mib > 0)
		ORDER BY instance_id`, s.StationID, h.GPUUUID, h.HolderAppID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// terminateLeases seals each lease (existing guard seal) and deletes its pod so the
// container exits; the periodic reconcile then verifies container_exited and reclaims.
func (s *Service) terminateLeases(ctx context.Context, leaseIDs []string) {
	seen := map[string]bool{}
	for _, id := range leaseIDs {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		if err := s.terminateLease(ctx, id); err != nil {
			s.log().Warn("leasemgmt_terminate_failed", "lease_id", id, "err", err.Error())
		}
	}
}

func (s *Service) terminateLease(ctx context.Context, leaseID string) error {
	if s.Sealer == nil || s.Pods == nil {
		return errors.New("lease termination unavailable")
	}
	pod, err := s.Sealer.SealLease(ctx, leaseID)
	if err != nil {
		return err
	}
	return s.Pods.DeletePodByUID(ctx, pod)
}

// PatchLease changes a running task lease's budget or administrator deadline.
// The lease version is deliberately not bumped so the holder's own calls stay valid.
func (s *Service) PatchLease(ctx context.Context, caller scheduler.CallerIdentity, leaseID string, req LeasePatchRequest) error {
	if !scheduler.IsAdminCaller(caller) {
		return ErrForbidden
	}
	if _, err := uuid.Parse(leaseID); err != nil {
		return ErrNotFound
	}
	actor, err := trimLen(req.ActorUserID, 128)
	if err != nil {
		return err
	}
	if req.BudgetMiB != nil && (*req.BudgetMiB <= 0 || *req.BudgetMiB > 1<<20) {
		return ErrInvalid
	}
	if req.AdminDeadlineAt != nil && !req.AdminDeadlineAt.After(s.now()) {
		return ErrInvalid
	}
	return s.Locker.InCardLock(ctx, func(ctx context.Context, ct *scheduler.CardTx) error {
		var state string
		var gpus []string
		var budget int64
		var deadline *time.Time
		err := ct.Tx.QueryRow(ctx, `SELECT state, gpu_uuids, peak_budget_mib, admin_deadline_at
			FROM station.gpu_resource_leases WHERE station_id=$1 AND lease_id=$2 FOR UPDATE`, s.StationID, leaseID).Scan(&state, &gpus, &budget, &deadline)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if !containsString(liveLeaseStates, state) || len(gpus) == 0 {
			return ErrConflict
		}
		newBudget, newDeadline := budget, deadline
		if req.BudgetMiB != nil {
			newBudget = *req.BudgetMiB
		}
		if req.ClearAdminDeadline {
			newDeadline = nil
		} else if req.AdminDeadlineAt != nil {
			d := req.AdminDeadlineAt.UTC()
			newDeadline = &d
		}
		if _, err := ct.Tx.Exec(ctx, `UPDATE station.gpu_resource_leases SET peak_budget_mib=$3, admin_deadline_at=$4
			WHERE station_id=$1 AND lease_id=$2`, s.StationID, leaseID, newBudget, newDeadline); err != nil {
			return err
		}
		payload := actorPayload(caller, actor)
		payload["before"] = map[string]any{"budget_mib": budget, "admin_deadline_at": fmtTime(deadline)}
		payload["after"] = map[string]any{"budget_mib": newBudget, "admin_deadline_at": fmtTime(newDeadline)}
		return ct.AppendEvent(ctx, gpus[0], scheduler.CardEvent{
			EntityType: "lease", EntityID: leaseID, FromState: state, ToState: state, ReasonCode: "LEASE_ADMIN_PATCHED", BudgetMiB: newBudget, Payload: payload,
		})
	})
}

// TerminateLease seals the lease and deletes its pod; the existing reconcile reclaims it.
func (s *Service) TerminateLease(ctx context.Context, caller scheduler.CallerIdentity, leaseID string, req ActionRequest) error {
	if !scheduler.IsAdminCaller(caller) {
		return ErrForbidden
	}
	if _, err := uuid.Parse(leaseID); err != nil {
		return ErrNotFound
	}
	actor, err := trimLen(req.ActorUserID, 128)
	if err != nil {
		return err
	}
	cancelled := false
	err = s.Locker.InCardLock(ctx, func(ctx context.Context, ct *scheduler.CardTx) error {
		var state, app, pod string
		var gpus, reserved []string
		err := ct.Tx.QueryRow(ctx, `SELECT state, pod_uid, holder_app_id, gpu_uuids, reserved_gpu_uuids
			FROM station.gpu_resource_leases WHERE station_id=$1 AND lease_id=$2 FOR UPDATE`, s.StationID, leaseID).Scan(&state, &pod, &app, &gpus, &reserved)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		// A queued task has no worker to stop: people manage the queue, so the
		// administrator simply removes it and the holder sees it ended on its next poll.
		if state == "queued" || state == "draining" {
			if _, err := ct.CancelQueuedLease(ctx, leaseID, "LEASE_ADMIN_CANCELLED_QUEUED"); err != nil {
				return err
			}
			eventGPU := ""
			if len(reserved) > 0 {
				eventGPU = reserved[0]
			} else if cards := ct.Cards(); len(cards) > 0 {
				eventGPU = cards[0].GPUUUID
			}
			payload := actorPayload(caller, actor)
			payload["holder_app_id"] = app
			payload["reason"] = strings.TrimSpace(req.Reason)
			cancelled = true
			return ct.AppendEvent(ctx, eventGPU, scheduler.CardEvent{
				EntityType: "lease", EntityID: leaseID, FromState: state, ToState: "expired", ReasonCode: "LEASE_ADMIN_CANCELLED_QUEUED", Payload: payload,
			})
		}
		if !containsString(liveLeaseStates, state) || len(gpus) == 0 || strings.TrimSpace(pod) == "" {
			return ErrConflict
		}
		payload := actorPayload(caller, actor)
		payload["pod_uid"] = pod
		payload["holder_app_id"] = app
		payload["reason"] = strings.TrimSpace(req.Reason)
		return ct.AppendEvent(ctx, gpus[0], scheduler.CardEvent{
			EntityType: "lease", EntityID: leaseID, FromState: state, ToState: state, ReasonCode: "LEASE_ADMIN_TERMINATED", Payload: payload,
		})
	})
	if err != nil || cancelled {
		return err
	}
	if err := s.terminateLease(ctx, leaseID); err != nil {
		return err
	}
	// A lease bound to a container the node never observed cannot settle by container_exited;
	// once its pod is gone, an idle card lets the scheduler finish it (best effort, logged).
	if s.Idle != nil {
		if err := s.Idle.ReleaseCardIdle(ctx, leaseID); err != nil {
			s.log().Info("leasemgmt_card_idle_release_skipped", "lease_id", leaseID, "err", err.Error())
		}
	}
	return nil
}

func containsString(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}
