package executor

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/releasebinding"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Service struct {
	pb.UnimplementedAppRuntimeServer
	pb.UnimplementedAppCenterRuntimeServer
	Pool           *pgxpool.Pool
	StationID      string
	Targets        map[string]Target
	Charts         *OCIChartSource
	Driver         Driver
	Timeout        time.Duration
	Releases       *releasebinding.Source
	SnapshotReader SnapshotKubernetesReader
	SnapshotProbe  *channelActivityProbe
	SnapshotEtcd   *etcdSnapshotClient
	SnapshotNow    func() time.Time
}

func (s *Service) Reconcile(ctx context.Context, in *pb.AppRequest) (*pb.AppProgress, error) {
	return s.reconcile(ctx, in, nil)
}

func (s *Service) reconcile(ctx context.Context, in *pb.AppRequest, guard *pb.AppCenterGuard) (*pb.AppProgress, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "Command required")
	}
	for _, v := range []string{in.OperationId, in.UserId, in.OrganizationId, in.StationId} {
		if _, e := uuid.Parse(v); e != nil {
			return nil, status.Error(codes.InvalidArgument, "Invalid identity or operation ID")
		}
	}
	if in.StationId != s.StationID {
		return nil, status.Error(codes.PermissionDenied, "Station mismatch")
	}
	if in.RequestId == "" || len(in.RequestId) > 128 || !validName(in.AppId) || !versionPattern.MatchString(in.AppVersion) || !slices.Contains([]string{"install", "upgrade", "start", "stop", "restart", "delete", "adopt"}, in.Action) {
		return nil, status.Error(codes.InvalidArgument, "Invalid application command")
	}
	if in.Action == "adopt" {
		if _, e := uuid.Parse(in.ExpectedWorkloadUid); e != nil {
			return nil, status.Error(codes.InvalidArgument, "Expected workload UID required")
		}
	} else if in.ExpectedWorkloadUid != "" {
		return nil, status.Error(codes.InvalidArgument, "Unexpected workload UID")
	}
	target, targetExists := s.Targets[in.AppId+"@"+in.AppVersion]
	hash := operationHash(in, len(target.InstallationBindings) > 0 || (in.PreinstalledRelease != nil && in.InstallationId != ""))
	if guard != nil {
		hash = appCenterOperationHash(&pb.AppCenterRequest{Command: in, Guard: guard})
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "Runtime database unavailable")
	}
	defer tx.Rollback(context.Background())
	// Workload registrations are station-wide; serialize even across organizations.
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "runtime-app:"+s.StationID+":"+in.AppId); err != nil {
		return nil, status.Error(codes.Unavailable, "Runtime busy")
	}
	out := &pb.AppProgress{OperationId: in.OperationId, Status: "running", Phase: "checking"}
	var savedHash, targetHash, savedBinding []byte
	var created time.Time
	err = tx.QueryRow(ctx, `SELECT request_hash,target_hash,status,phase,error_code,error_message,created_at,target_binding FROM station.runtime_app_executions WHERE operation_id=$1`, in.OperationId).Scan(&savedHash, &targetHash, &out.Status, &out.Phase, &out.ErrorCode, &out.ErrorMessage, &created, &savedBinding)
	if err == nil {
		// A removed registration must still allow an exact terminal replay. Both
		// known wire formats are checked against the saved digest, never rewritten.
		boundHash := operationHash(in, true)
		if string(savedHash) != string(hash[:]) && (guard != nil || targetExists || string(savedHash) != string(boundHash[:])) {
			return nil, status.Error(codes.AlreadyExists, "Operation ID payload conflict")
		}
		if guard != nil && guard.SchemaVersion == unifiedUpgrade {
			var stored struct {
				Activity *pb.UpgradeActivity `json:"upgradeActivity"`
			}
			if json.Unmarshal(savedBinding, &stored) != nil {
				return nil, status.Error(codes.FailedPrecondition, "Invalid upgrade state")
			}
			out.Activity = stored.Activity
		}
		if out.Status != "running" {
			return out, nil
		}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Error(codes.Unavailable, "Runtime state unavailable")
	}
	// Exact terminal replay above does not depend on live discovery or a remaining baseline.
	bases := s.Targets
	if guard != nil && len(savedBinding) > 0 {
		stored, decodeErr := decodeAppCenterTarget(savedBinding, in.AppId, in.AppVersion, targetHash)
		if decodeErr != nil {
			return nil, status.Error(codes.FailedPrecondition, "Accepted execution binding changed")
		}
		bases = map[string]Target{in.AppId + "@" + in.AppVersion: stored}
	} else if guard != nil {
		if _, registered := findBaseTarget(s.Targets, in.AppId, in.AppVersion); registered || !(in.Action == "install" && guard.SchemaVersion == 1 && s.Charts != nil) {
			var resolveErr error
			bases, resolveErr = s.protectedBases(ctx, in, guard)
			if resolveErr != nil {
				if !(in.Action == "delete" && (guard.SchemaVersion == 1 || guard.SchemaVersion == appCenterAbsentDeleteProtocol) && s.Charts != nil && !registered) {
					return nil, status.Error(codes.FailedPrecondition, "Recovery base unavailable")
				}
				bases = s.Targets
			}
		}
	}
	target, targetExists = bases[in.AppId+"@"+in.AppVersion]
	_, registeredBase := findBaseTarget(s.Targets, in.AppId, in.AppVersion)
	// Historical protocol-1 static executions still report a changed template
	// as a durable conflict. Only a real OCI execution needs registry retries.
	if guard != nil && guard.SchemaVersion == 4 {
		if e := checkAdoptionGPU(ctx, tx, in.StationId, guard); e != nil {
			return nil, e
		}
	}
	needsOCI := guard != nil && (len(savedBinding) > 0 || (guard.SchemaVersion >= 2 && guard.SchemaVersion != appCenterAbsentDeleteProtocol) || !registeredBase || (s.Charts != nil && (!targetExists || "sha256:"+hex.EncodeToString(target.Hash[:]) != guard.TemplateDigest)))
	if needsOCI {
		if s.Charts == nil {
			return nil, status.Error(codes.Unavailable, "Fixed OCI source unavailable; retry original operation")
		}
		ociTarget, ok := s.Charts.resolve(ctx, bases, in.AppId, in.AppVersion, guard.ReleaseDigest, guard.TemplateDigest, guard.SchemaVersion == 4, museSite{in.StationId, in.OrganizationId, in.InstallationId})
		if !ok {
			return nil, status.Error(codes.Unavailable, "Fixed OCI source unavailable; retry original operation")
		}
		if len(savedBinding) > 0 && (target.museTransport != ociTarget.museTransport || target.museDomains != ociTarget.museDomains) {
			return nil, status.Error(codes.FailedPrecondition, "Accepted Muse transport configuration changed")
		}
		target, targetExists = ociTarget, true
	}
	// Do not accept a new execution while a conversion is active: an accepted
	// ordinary execution would otherwise block the converter's own recovery.
	// Exact terminal replay above is read-only and remains available.
	var transitioning bool
	if e := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM station.app_installation_transitions WHERE station_id=$1 AND app_id=$2 AND status NOT IN ('succeeded','failed'))`, s.StationID, in.AppId).Scan(&transitioning); e != nil {
		return nil, status.Error(codes.Unavailable, "Installation transition state unavailable")
	}
	if transitioning {
		return nil, status.Error(codes.Aborted, "Application has an active installation transition")
	}
	if !targetExists {
		if err == nil {
			return s.finish(ctx, tx, in.OperationId, failed("CONFLICT", "Registered template missing during recovery"))
		}
		return nil, status.Error(codes.FailedPrecondition, "Application version has no registered execution template")
	}
	if s.verifyPreinstalled(in, target) != nil {
		return nil, status.Error(codes.PermissionDenied, "Preinstalled release binding is not trusted")
	}
	target.Preinstalled = in.PreinstalledRelease != nil
	boundTarget, bindingErr := bindInstallation(target, in)
	if bindingErr != nil {
		return nil, status.Error(codes.FailedPrecondition, "Registered application requires a valid installation binding")
	}
	if guard != nil {
		boundTarget, bindingErr = bindAppCenterTarget(boundTarget, in, guard)
		if bindingErr != nil {
			if err == nil {
				return s.finish(ctx, tx, in.OperationId, failed("CONFLICT", "Protected execution template changed"))
			}
			return nil, bindingErr
		}
		checker, ok := s.Driver.(AppCenterDriver)
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "Protected execution driver unavailable")
		}
		if e := checker.CheckAppCenter(ctx, boundTarget, in.Action, in.OperationId, in.StationId, in.OrganizationId, errors.Is(err, pgx.ErrNoRows)); e != nil {
			if err == nil && status.Code(e) == codes.FailedPrecondition {
				return s.finish(ctx, tx, in.OperationId, failed("CONFLICT", "Protected workload identity or ownership changed"))
			}
			return nil, e
		}
	}
	if errors.Is(err, pgx.ErrNoRows) {
		if e := reapStaleExecutions(ctx, tx, s.StationID, in.AppId, s.effectiveTimeout()); e != nil {
			return nil, status.Error(codes.Unavailable, "Runtime state unavailable")
		}
		var busy bool
		if e := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM station.runtime_app_executions WHERE station_id=$1 AND app_id=$2 AND status='running')`, s.StationID, in.AppId).Scan(&busy); e != nil {
			return nil, status.Error(codes.Unavailable, "Runtime state unavailable")
		}
		if busy {
			return nil, status.Error(codes.Aborted, "Application has an active execution")
		}
		var stored []byte
		if guard != nil {
			var encodeErr error
			stored, encodeErr = encodeAppCenterTarget(target)
			if encodeErr != nil {
				return nil, status.Error(codes.FailedPrecondition, "Cannot bind accepted OCI target")
			}
		}
		_, err = tx.Exec(ctx, `INSERT INTO station.runtime_app_executions(operation_id,station_id,organization_id,user_id,request_hash,app_id,app_version,action,target_hash,status,phase,target_binding) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,'running','checking',$10)`, in.OperationId, in.StationId, in.OrganizationId, in.UserId, hash[:], in.AppId, in.AppVersion, in.Action, target.Hash[:], stored)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "Cannot record runtime execution")
		}
		// Commit identity and start time before any external side effect.
		if err = tx.Commit(ctx); err != nil {
			return nil, status.Error(codes.Unavailable, "Cannot persist runtime execution")
		}
		return out, nil
	}
	if string(targetHash) != string(target.Hash[:]) {
		return s.finish(ctx, tx, in.OperationId, failed("CONFLICT", "Registered template changed while operation was running"))
	}
	timeout := s.effectiveTimeout()
	if time.Since(created) > timeout {
		return s.finish(ctx, tx, in.OperationId, failed("SERVICE_UNAVAILABLE", "Runtime operation timed out; inspect workload before retrying"))
	}
	if term, termErr := isCoreOperationTerminal(ctx, tx, in.OperationId); termErr != nil {
		return nil, status.Error(codes.Unavailable, "Runtime state unavailable")
	} else if term {
		return s.finish(ctx, tx, in.OperationId, failed("OPERATION_SUPERSEDED", "superseded after operation terminal or timeout"))
	}
	if guard == nil {
		boundTarget.ExpectedUID = in.ExpectedWorkloadUid
	}
	result, err := s.Driver.Step(ctx, boundTarget, in.Action, in.OperationId, in.StationId, in.OrganizationId)
	if err != nil {
		// Kubernetes/network uncertainty is retryable; preserve the operation and start time.
		return nil, status.Error(codes.Unavailable, "Kubernetes observation unavailable; retry original operation")
	}
	if policy := boundTarget.update; policy != nil && policy.activity != nil {
		out.Activity = policy.activity
		raw, e := json.Marshal(policy.activity)
		if e != nil {
			return nil, e
		}
		if _, e = tx.Exec(ctx, `UPDATE station.runtime_app_executions SET target_binding=jsonb_set(target_binding,'{upgradeActivity}',$2::jsonb) WHERE operation_id=$1`, in.OperationId, raw); e != nil {
			return nil, status.Error(codes.Unavailable, "Cannot persist upgrade check")
		}
	}
	progress, e := s.finish(ctx, tx, in.OperationId, result)
	if e == nil {
		progress.Activity = out.Activity
	}
	return progress, e
}
func (s *Service) finish(ctx context.Context, tx pgx.Tx, id string, r Result) (*pb.AppProgress, error) {
	if _, err := tx.Exec(ctx, `UPDATE station.runtime_app_executions SET status=$2,phase=$3,error_code=$4,error_message=$5,updated_at=now() WHERE operation_id=$1`, id, r.Status, r.Phase, r.Code, r.Message); err != nil {
		return nil, status.Error(codes.Unavailable, "Cannot persist runtime progress")
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, status.Error(codes.Unavailable, "Cannot commit runtime progress")
	}
	return &pb.AppProgress{OperationId: id, Status: r.Status, Phase: r.Phase, ErrorCode: r.Code, ErrorMessage: r.Message}, nil
}
