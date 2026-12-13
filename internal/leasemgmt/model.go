// Package leasemgmt manages exclusive GPU card holds (time-slot leases) and the
// administrator actions on running task leases. It never edits lease reconcile:
// holds live in their own table, admission reads them through the scheduler, and
// every termination deletes the workload pod so the existing reconcile reclaims it.
package leasemgmt

import (
	"errors"
	"time"
)

const (
	StateScheduled = "scheduled"
	StateWaiting   = "waiting"
	StateActive    = "active"
	StateEnding    = "ending"
	StateClosed    = "closed"
	StateFailed    = "failed"
	StateCancelled = "cancelled"
)

// Live task-lease states: the lease may still occupy VRAM on its card.
var liveLeaseStates = []string{"leased", "running", "legacy_acquired", "releasing", "reclaiming", "reconciling", "draining"}

var openHoldStates = []string{StateScheduled, StateWaiting, StateActive, StateEnding}

var (
	ErrInvalid   = errors.New("invalid request")
	ErrForbidden = errors.New("forbidden")
	ErrNotFound  = errors.New("not found")
	ErrConflict  = errors.New("conflict")
	ErrVersion   = errors.New("version conflict")
	// ErrCapacity: the hold budget can never be admitted on the chosen card.
	ErrCapacity = errors.New("insufficient card capacity")
)

// Hold is one exclusive card hold as served to callers.
type Hold struct {
	HoldID           string       `json:"hold_id"`
	NodeUID          string       `json:"node_uid"`
	GPUUUID          string       `json:"gpu_uuid"`
	PreferredGPUUUID string       `json:"preferred_gpu_uuid,omitempty"`
	HolderAppID      string       `json:"holder_app_id"`
	Purpose          string       `json:"purpose"`
	RequestedBy      string       `json:"requested_by"`
	CreatedByAdmin   bool         `json:"created_by_admin"`
	ConfigKey        string       `json:"config_key"`
	StartAt          time.Time    `json:"start_at"`
	DeadlineAt       *time.Time   `json:"deadline_at"`
	BudgetMiB        int64        `json:"budget_mib"`
	BudgetMeasured   bool         `json:"budget_measured"`
	ObservedPeakMiB  *int64       `json:"observed_peak_mib"`
	State            string       `json:"state"`
	BlockingReason   string       `json:"blocking_reason"`
	EndReason        string       `json:"end_reason,omitempty"`
	ActivatedAt      *time.Time   `json:"activated_at"`
	EndedAt          *time.Time   `json:"ended_at"`
	Version          int64        `json:"version"`
	CreatedAt        time.Time    `json:"created_at"`
	UpdatedAt        time.Time    `json:"updated_at"`
	Series           []UsagePoint `json:"series,omitempty"`
}

type UsagePoint struct {
	At  time.Time `json:"at"`
	MiB int64     `json:"mib"`
}

type CreateRequest struct {
	HolderAppID      string     `json:"holder_app_id"`
	IdempotencyKey   string     `json:"idempotency_key"`
	StartAt          *time.Time `json:"start_at"`
	DeadlineAt       *time.Time `json:"deadline_at"`
	BudgetMiB        int64      `json:"budget_mib"`
	Purpose          string     `json:"purpose"`
	ConfigKey        string     `json:"config_key"`
	PreferredGPUUUID string     `json:"preferred_gpu_uuid"`
	ActorUserID      string     `json:"actor_user_id"`
}

type PatchRequest struct {
	Version          int64      `json:"version"`
	BudgetMiB        *int64     `json:"budget_mib"`
	DeadlineAt       *time.Time `json:"deadline_at"`
	ClearDeadline    bool       `json:"clear_deadline"`
	PreferredGPUUUID *string    `json:"preferred_gpu_uuid"`
	ActorUserID      string     `json:"actor_user_id"`
}

type ActionRequest struct {
	ActorUserID string `json:"actor_user_id"`
	Reason      string `json:"reason"`
}

type LeasePatchRequest struct {
	BudgetMiB          *int64     `json:"budget_mib"`
	AdminDeadlineAt    *time.Time `json:"admin_deadline_at"`
	ClearAdminDeadline bool       `json:"clear_admin_deadline"`
	ActorUserID        string     `json:"actor_user_id"`
}

type ListFilter struct {
	HolderAppID string
	GPUUUID     string
	States      []string
	From, To    *time.Time
}

// ForceClearResult reports what force-clear terminated and what still blocks the card.
type ForceClearResult struct {
	Hold               Hold     `json:"hold"`
	TerminatedLeases   []string `json:"terminated_leases"`
	BlockingResidences []string `json:"blocking_residencies"`
}

// Suggestion is the budget proposal for a holder app and config key.
type Suggestion struct {
	BudgetMiB int64  `json:"budget_mib"`
	PeakMiB   *int64 `json:"peak_mib"`
	Measured  bool   `json:"measured"`
}

// suggestBudget applies the approved rule: ceil(measured peak x 1.2).
func suggestBudget(peakMiB int64) int64 {
	return (peakMiB*12 + 9) / 10
}

// windowsOverlap reports whether [aStart,aEnd) and [bStart,bEnd) intersect; nil end = open.
func windowsOverlap(aStart time.Time, aEnd *time.Time, bStart time.Time, bEnd *time.Time) bool {
	if aEnd != nil && !aEnd.After(bStart) {
		return false
	}
	if bEnd != nil && !bEnd.After(aStart) {
		return false
	}
	return true
}
