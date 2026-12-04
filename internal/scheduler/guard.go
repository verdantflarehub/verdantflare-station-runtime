package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type GuardRequest struct {
	LeaseID    string `json:"lease_id"`
	Generation int64  `json:"generation"`
	WorkerUID  string `json:"worker_uid"`
}

type GuardReceipt struct {
	GuardRequest
	ReceiptID string `json:"receipt_id"`
	Action    string `json:"action"`
}

type guardLease struct {
	owner, state  string
	target        VerifyTerminatedRequest
	cards         []string
	generation    int64
	seal, reclaim *GuardReceipt
}

func (l guardLease) transition(ctx context.Context, caller CallerIdentity, req GuardRequest, action string, verifier NodeVerifier) (*GuardReceipt, error) {
	if caller.Kind != CallerAdmin && (caller.Kind != CallerConsumer || caller.AppID != l.owner) {
		return nil, ErrForbiddenCaller
	}
	if req.Generation != l.generation || req.WorkerUID != l.target.PodUID {
		return nil, ErrVersionConflict
	}
	switch action {
	case "seal":
		if l.seal != nil {
			return l.seal, nil
		}
		if l.state != "running" && l.state != "leased" {
			return nil, ErrLeaseInactive
		}
	case "reclaim":
		if l.seal == nil {
			return nil, ErrLeaseInactive
		}
		if l.reclaim != nil {
			return l.reclaim, nil
		}
		if l.state != "reclaiming" {
			return nil, ErrLeaseInactive
		}
		if verifier == nil || len(l.cards) == 0 || l.target.ContainerID == "" || l.target.NodeUID == "" {
			return nil, ErrNodeStateUnknown
		}
		for _, card := range l.cards {
			if card == "" {
				return nil, ErrNodeStateUnknown
			}
			probe := l.target
			probe.GPUUUID = card
			probe.Mode = "container_exited"
			evidence, err := verifier.VerifyTerminated(ctx, probe)
			if err != nil || evidence.ErrorCode != "" {
				return nil, ErrNodeStateUnknown
			}
			if !evidence.Verified || !evidence.ContainerExited || evidence.UnkillableDState || evidence.GPUProcessCount != 0 || evidence.CgroupWorkerCount != 0 || len(evidence.SurvivingPIDs) != 0 {
				return nil, ErrReclaimQuarantined
			}
		}
	default:
		return nil, ErrInvalidRequest
	}
	return &GuardReceipt{GuardRequest: req, Action: action, ReceiptID: uuid.NewString()}, nil
}

func (s *Service) guard(ctx context.Context, caller CallerIdentity, req GuardRequest, action string) (*GuardReceipt, error) {
	id, err := uuid.Parse(req.LeaseID)
	if err != nil || req.Generation <= 0 || strings.TrimSpace(req.WorkerUID) == "" {
		return nil, ErrInvalidRequest
	}
	req.LeaseID = id.String()
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollbackTx(tx)
	var l guardLease
	var receipts []byte
	err = tx.QueryRow(ctx, `SELECT holder_app_id,state,fencing_token,node_uid,pod_uid,container_id,boot_id,gpu_uuids,
 jsonb_build_object('seal',response_cache->'guard_seal','reclaim',response_cache->'guard_reclaim')
 FROM station.gpu_resource_leases WHERE station_id=$1 AND lease_id=$2 FOR UPDATE`, s.StationID, req.LeaseID).Scan(&l.owner, &l.state, &l.generation, &l.target.NodeUID, &l.target.PodUID, &l.target.ContainerID, &l.target.BootID, &l.cards, &receipts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrLeaseNotFound
	}
	if err != nil {
		return nil, err
	}
	var stored struct{ Seal, Reclaim *GuardReceipt }
	if err = json.Unmarshal(receipts, &stored); err != nil {
		return nil, err
	}
	l.seal, l.reclaim = stored.Seal, stored.Reclaim
	receipt, err := l.transition(ctx, caller, req, action, s.Verifier)
	if err != nil {
		return nil, err
	}
	if receipt == l.seal || receipt == l.reclaim {
		return receipt, nil
	}
	state, reason := "reclaiming", "guard_sealed"
	if action == "reclaim" {
		state, reason = "released", "none"
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	_, err = tx.Exec(ctx, `UPDATE station.gpu_resource_leases SET state=$3,blocking_reason=$4,
 response_cache=coalesce(response_cache,'{}'::jsonb)||jsonb_build_object($5::text,$6::jsonb),
 version=version+1,updated_at=now() WHERE station_id=$1 AND lease_id=$2`, s.StationID, req.LeaseID, state, reason, "guard_"+action, string(raw))
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	if action == "reclaim" {
		s.PromoteQueuedLeases(ctx, l.target.NodeUID)
	}
	return receipt, nil
}
