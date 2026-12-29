package instances

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/jackc/pgx/v5"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// FirstExit pins one request and its recorded resources. ManagerReady checks the
// managed installation after the upgrade, independently of the caller.
type FirstExit struct {
	Request, Resources string
	ManagerReady       func(context.Context, StartRequest) error
}

func exitFingerprint(parts ...string) string {
	d := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return hex.EncodeToString(d[:])
}

func (g *FirstExit) matches(in StartRequest) bool {
	return g != nil && g.Request == exitFingerprint(in.StationID, in.OrganizationID, in.InstanceID, in.OperationID)
}

func exitResources(b VolumeBinding, w WorkerObservation, request, profile []byte) string {
	return exitFingerprint(b.PVCUID, b.PVUID, b.NodeName, w.PodUID, w.ServiceUID, hex.EncodeToString(request), hex.EncodeToString(profile))
}

// InspectFirstExit runs the same checks under the instance lock, without
// entering the worker creation, recovery or terminal write paths.
func (s *Service) InspectFirstExit(ctx context.Context, in StartRequest) error {
	_, err := s.start(ctx, in, true)
	return err
}

func (s *Service) firstExit(ctx context.Context, tx pgx.Tx, in StartRequest, created CreateRequest, p HelperProfile, b VolumeBinding, state startState, out StartProgress, request, profile []byte, inspect bool) (StartProgress, error) {
	w := state.Worker
	if out.Status != "running" || (out.Phase != "launching" && out.Phase != "loading") ||
		state.Proof != nil || state.Recovery != nil || state.SavedRecovery != nil || state.SupersededBy != "" ||
		state.ExitedUID != "" || state.TerminalCode != "" || state.TerminalReason != "" ||
		w.PodUID == "" || w.ServiceUID == "" || w.Namespace != p.Namespace ||
		in.source() != (WorkerSource{created.SourceRevisionID, created.SourceSHA256, created.SourceSize, created.EmptySource}) ||
		s.FirstExit.Resources != exitResources(b, w, request, profile) {
		return StartProgress{}, ErrBinding
	}

	var other bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM station.runtime_instance_executions
 WHERE instance_id=$1 AND operation_id<>$2 AND action<>'create')`, in.InstanceID, in.OperationID).Scan(&other)
	if err != nil {
		return StartProgress{}, err
	}
	if other {
		return StartProgress{}, ErrBinding
	}
	if !inspect {
		if s.FirstExit.ManagerReady == nil {
			return StartProgress{}, ErrBusy
		}
		if err = s.FirstExit.ManagerReady(ctx, in); err != nil {
			return StartProgress{}, err
		}
	}
	if _, err = Inspect(ctx, s.Client, in.identity(), p.StorageProfile, b.PVCName, &b, map[types.UID]bool{types.UID(w.PodUID): true}); err != nil {
		return StartProgress{}, err
	}
	if err = verifyClaimOwner(ctx, s.Client, in.identity(), b); err != nil {
		return StartProgress{}, err
	}
	if _, err = credential(ctx, s.Client, in.identity(), p.Namespace, state.SecretUID, false); err != nil {
		return StartProgress{}, err
	}
	_, want, err := workerObjects(in.identity(), p, b, in.OperationID, in.source())
	if err != nil {
		return StartProgress{}, err
	}
	svc, err := s.Client.CoreV1().Services(p.Namespace).Get(ctx, want.Name, metav1.GetOptions{})
	if err != nil {
		return StartProgress{}, err
	}
	base := "http://" + want.Name + "." + p.Namespace + ".svc.cluster.local:"
	if svc.DeletionTimestamp != nil || !helperServiceMatches(svc, want, w.ServiceUID) || len(svc.Spec.Ports) != 3 ||
		w.ControlEndpoint != base+"48084" || w.FileEndpoint != base+"48085" || w.GUIEndpoint != base+"48083" {
		return StartProgress{}, ErrBinding
	}
	pod, err := s.Client.CoreV1().Pods(p.Namespace).Get(ctx, w.PodName, metav1.GetOptions{})
	if err != nil {
		return StartProgress{}, err
	}
	if pod.DeletionTimestamp != nil || string(pod.UID) != w.PodUID {
		return StartProgress{}, ErrBinding
	}
	if err = verifyCurrentTerminal(ctx, s.Client, in, p, b, w, false); err != nil {
		return StartProgress{}, err
	}
	if inspect {
		return out, nil
	}
	state.ExitedUID = w.PodUID
	state.TerminalCode = "WORKER_EXITED"
	state.Worker.PodReady = false
	raw, err := json.Marshal(state)
	if err != nil {
		return StartProgress{}, err
	}
	tag, err := tx.Exec(ctx, `UPDATE station.runtime_instance_executions
 SET status='failed',phase='failed',error_code='WORKER_EXITED',state=$3,updated_at=now()
 WHERE operation_id=$1 AND instance_id=$2 AND action='start' AND status='running' AND phase=$4
 AND request_hash=$5 AND profile_hash=$6`, in.OperationID, in.InstanceID, raw, out.Phase, request, profile)
	if err != nil {
		return StartProgress{}, err
	}
	if tag.RowsAffected() != 1 {
		return StartProgress{}, ErrConflict
	}
	if err = tx.Commit(ctx); err != nil {
		return StartProgress{}, err
	}
	out.Status, out.Phase, out.ErrorCode, out.Worker = "failed", "failed", state.TerminalCode, &state.Worker
	return out, nil
}
