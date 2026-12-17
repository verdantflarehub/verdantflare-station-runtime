package instances

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type Observation struct {
	Stop     string       `json:"stop_operation_id,omitempty"`
	Instance string       `json:"instance_id"`
	Start    string       `json:"start_operation_id"`
	Pod      string       `json:"pod_uid"`
	Service  string       `json:"service_uid"`
	Claim    string       `json:"pvc_uid"`
	Volume   string       `json:"pv_uid"`
	Node     string       `json:"node_name"`
	Phase    string       `json:"phase"`
	At       time.Time    `json:"observed_at"`
	Source   WorkerSource `json:"source"`
}

func (s *Service) nodeEpoch(ctx context.Context, name string) (string, string) {
	n, err := s.Client.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	if err == nil && n.DeletionTimestamp == nil {
		for _, v := range n.Status.Conditions {
			if v.Type == corev1.NodeReady && v.Status == corev1.ConditionTrue {
				return string(n.UID), n.Status.NodeInfo.BootID
			}
		}
	}
	return "", ""
}

// Reconcile shares the Start/Stop lock. Each read and retry is fenced by the
// exact start operation. Observation never resolves any worker credentials.
func (s *Service) Reconcile(ctx context.Context, in AccessRequest) (Observation, error) {
	var out Observation
	if in.StationID != s.StationID || (in.Kind != "observe" && in.Kind != "settle" && in.Kind != "workspace") {
		return out, ErrInvalid
	}
	for _, v := range []string{in.StationID, in.OrganizationID, in.UserID, in.ProjectID, in.InstanceID, in.StartOperationID} {
		id, e := uuid.Parse(v)
		if e != nil || id == uuid.Nil || id.String() != v {
			return out, ErrInvalid
		}
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return out, err
	}
	defer tx.Rollback(context.Background())
	var locked bool
	if err = tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, "runtime-instance:"+in.StationID+":"+in.InstanceID).Scan(&locked); err != nil {
		return out, err
	}
	if !locked {
		return out, ErrBusy
	}
	if in.Kind == "workspace" {
		// For a stopped workspace the fence is its latest create/stop operation.
		var operation, action, status, phase string
		err = tx.QueryRow(ctx, `SELECT operation_id::text,action,status,phase FROM station.runtime_instance_executions WHERE instance_id=$1 ORDER BY created_at DESC,operation_id DESC LIMIT 1`, in.InstanceID).Scan(&operation, &action, &status, &phase)
		if err != nil {
			return out, err
		}
		if operation != in.StartOperationID || (action != "create" && action != "stop") || status != "succeeded" || phase != "stopped" {
			return out, ErrConflict
		}
		b, e := scanBinding(tx.QueryRow(ctx, `SELECT `+bindingColumns+` FROM station.runtime_instance_workspaces WHERE instance_id=$1`, in.InstanceID))
		if e != nil {
			return out, e
		}
		if b.Retained || b.InstanceID != in.InstanceID || b.StationID != in.StationID || b.OrganizationID != in.OrganizationID || b.ProjectID != in.ProjectID {
			return out, ErrBinding
		}
		profile, ok := s.pinnedProfile(b.ProfileID, b.ProfileHash)
		if !ok {
			return out, ErrBinding
		}
		if _, e = Inspect(ctx, s.Client, b.Identity, profile.StorageProfile, b.PVCName, &b, nil); e != nil {
			if errors.Is(e, ErrCapacity) {
				return out, ErrBinding
			}
			return out, e
		}
		if e = verifyClaimOwner(ctx, s.Client, b.Identity, b); e != nil {
			return out, e
		}
		return Observation{Instance: in.InstanceID, Start: operation, Claim: b.PVCUID, Volume: b.PVUID, Node: b.NodeName, Phase: "bound", At: time.Now().UTC()}, nil
	}
	snap, err := s.runningExecution(ctx, tx, in)
	if errors.Is(err, ErrConflict) {
		// Only replay the latest interruption receipt, never a historical stop.
		var raw []byte
		err = tx.QueryRow(ctx, `SELECT state FROM station.runtime_instance_executions WHERE instance_id=$1 AND station_id=$2 AND organization_id=$3 AND project_id=$4 ORDER BY created_at DESC,operation_id DESC LIMIT 1`, in.InstanceID, in.StationID, in.OrganizationID, in.ProjectID).Scan(&raw)
		if err != nil || json.Unmarshal(raw, &out) != nil || out.Phase != "released" || out.Instance != in.InstanceID || out.Start != in.StartOperationID {
			return Observation{}, ErrConflict
		}
		return out, nil
	}
	if err != nil {
		return out, err
	}
	out, err = s.inspectExecution(ctx, snap)
	if err != nil || in.Kind == "observe" || out.Phase != "exited" {
		return out, err
	}
	state := snap.state
	if state.ExitedUID == "" {
		// Commit evidence first so a lost deletion response cannot strand the volume.
		state.ExitedUID = state.Worker.PodUID
		raw, _ := json.Marshal(state)
		if _, err = tx.Exec(ctx, `UPDATE station.runtime_instance_executions SET state=$2,updated_at=now() WHERE operation_id=$1`, in.StartOperationID, raw); err != nil {
			return out, err
		}
		out.Phase = "removing"
		return out, tx.Commit(ctx)
	}
	gone, err := removeWorker(ctx, s.Client, snap.request, snap.profile, snap.volume, state.Worker)
	if err != nil {
		return out, err
	}
	if gone {
		gone, err = gpuReleased(ctx, tx, in.StationID, state.Worker.PodUID)
		if err != nil {
			return out, err
		}
	}
	if !gone {
		out.Phase = "removing"
		return out, nil
	}
	// An interruption has no save or drain receipt. Keep the original source
	// digest so Start still verifies the working copy before attaching it.
	out.Phase = "released"
	out.Stop = uuid.NewString()
	raw, _ := json.Marshal(out)
	input, _ := json.Marshal(in)
	hash := sha256.Sum256(input)
	_, err = tx.Exec(ctx, `INSERT INTO station.runtime_instance_executions(operation_id,instance_id,station_id,organization_id,user_id,project_id,action,request_hash,profile_hash,input,status,phase,state) VALUES($1,$2,$3,$4,$5,$6,'stop',$7,$8,$9,'succeeded','stopped',$10)`, out.Stop, in.InstanceID, in.StationID, in.OrganizationID, in.UserID, in.ProjectID, hash[:], snap.profile.Hash[:], input, raw)
	if err != nil {
		return Observation{}, err
	}
	return out, tx.Commit(ctx)
}

func (s *Service) inspectExecution(ctx context.Context, x executionSnapshot) (Observation, error) {
	r, b, p, st := x.request, x.volume, x.profile, x.state
	w := st.Worker
	out := Observation{Instance: r.InstanceID, Start: r.OperationID, Pod: w.PodUID, Service: w.ServiceUID, Claim: b.PVCUID, Volume: b.PVUID, Node: p.NodeName, At: time.Now().UTC(), Source: r.source(), Phase: "checking"}
	desired, svc, err := workerObjects(r.identity(), p, b, r.OperationID, r.source())
	if err != nil {
		return out, err
	}
	api := s.Client.CoreV1()
	pod, err := api.Pods(p.Namespace).Get(ctx, desired.Name, metav1.GetOptions{})
	allowed := map[types.UID]bool{}
	if apierrors.IsNotFound(err) {
		pod = nil
	} else if err != nil {
		return out, err
	} else {
		if !workerPodMatches(pod, desired, w.PodUID) || pod.Spec.NodeName != p.NodeName {
			return out, ErrBinding
		}
		allowed[pod.UID] = true
	}
	service, err := api.Services(p.Namespace).Get(ctx, svc.Name, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return out, err
	}
	if err == nil && !helperServiceMatches(service, svc, w.ServiceUID) {
		return out, ErrBinding
	}
	if _, err = Inspect(ctx, s.Client, r.identity(), p.StorageProfile, b.PVCName, &b, allowed); err != nil {
		return out, err
	}
	if err = verifyClaimOwner(ctx, s.Client, r.identity(), b); err != nil {
		return out, err
	}
	node, boot := s.nodeEpoch(ctx, p.NodeName)
	if node == "" || st.NodeUID != "" && node != st.NodeUID {
		return out, ErrComputeUnknown
	}
	if pod == nil {
		if st.ExitedUID == w.PodUID || (st.NodeUID == node && st.BootID != "" && boot != "" && boot != st.BootID) {
			out.Phase = "exited"
		}
	} else if pod.DeletionTimestamp == nil {
		if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
			out.Phase = "exited"
		} else if pod.Status.Phase == corev1.PodRunning {
			out.Phase = "present"
		}
	}
	return out, nil
}

// Only the scheduler can release a lease. Do not complete a stop until it has
// reconciled all live reservations for this exact Pod.
func gpuReleased(ctx context.Context, tx pgx.Tx, station, pod string) (bool, error) {
	var free bool
	err := tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM station.gpu_resource_leases
 WHERE station_id=$1 AND pod_uid=$2 AND state IN ('leased','running','legacy_acquired','releasing','reclaiming','reconciling','draining'))`, station, pod).Scan(&free)
	return free, err
}
