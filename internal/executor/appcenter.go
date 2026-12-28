package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"regexp"

	"github.com/google/uuid"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// CheckAppCenter is read-only. The same guard must also be enforced by Step
// before external writes; an admission read alone is not an execution guard.
type AppCenterDriver interface {
	CheckAppCenter(context.Context, Target, string, string, string, string, bool) error
}

var appCenterDigest = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

func (s *Service) ReconcileBound(ctx context.Context, in *pb.AppCenterRequest) (*pb.AppProgress, error) {
	if err := validateAppCenterRequest(in); err != nil {
		return nil, err
	}
	return s.reconcile(ctx, in.Command, in.Guard)
}

func validateAppCenterRequest(in *pb.AppCenterRequest) error {
	invalid := status.Error(codes.InvalidArgument, "Invalid protected execution binding")
	if in == nil || in.Command == nil || in.Guard == nil || proto.Size(in) > 16384 ||
		len(in.ProtoReflect().GetUnknown()) != 0 || len(in.Command.ProtoReflect().GetUnknown()) != 0 || len(in.Guard.ProtoReflect().GetUnknown()) != 0 {
		return invalid
	}
	c, g := in.Command, in.Guard
	if (c.Action == "adopt" || c.Action == "rollback") && g.SchemaVersion == 1 {
		return status.Error(codes.FailedPrecondition, "Action has no protected execution support")
	}
	id, err := uuid.Parse(c.InstallationId)
	if err != nil || id.Version() != 7 || id.String() != c.InstallationId || !appCenterProtocolSupported(g.SchemaVersion, c.Action) ||
		!appCenterDigest.MatchString(g.ReleaseDigest) || !appCenterDigest.MatchString(g.TemplateDigest) || !appCenterDigest.MatchString(g.PolicyRevision) ||
		c.ExpectedWorkloadUid != "" || c.PreinstalledRelease != nil {
		return invalid
	}
	if g.SchemaVersion != unifiedUpgrade && (g.RequireIdle || g.KeepStopped) {
		return invalid
	}
	if g.SchemaVersion == appCenterForceUpgradeProtocol {
		// A force upgrade overrides one earlier INSTALLATION_BUSY refusal and is
		// never combined with recovery.
		basis, err := uuid.Parse(g.ForceBasisOperationId)
		if err != nil || basis == uuid.Nil || basis.String() != g.ForceBasisOperationId || g.ForceBasisOperationId == c.OperationId ||
			g.RecoveryBaselineId != "" || g.RecoveryBaselineDigest != "" {
			return invalid
		}
	} else if g.SchemaVersion == appCenterAbsentDeleteProtocol || g.SchemaVersion == unifiedUpgrade {
		if g.ForceBasisOperationId != "" || g.RecoveryBaselineId != "" || g.RecoveryBaselineDigest != "" {
			return invalid
		}
	} else if g.ForceBasisOperationId != "" {
		return invalid
	} else if g.SchemaVersion >= 3 {
		if !validName(g.RecoveryBaselineId) || !appCenterDigest.MatchString(g.RecoveryBaselineDigest) {
			return invalid
		}
	} else if g.RecoveryBaselineId != "" || g.RecoveryBaselineDigest != "" {
		return invalid
	}
	if (c.Action == "install" && g.SchemaVersion == 1) || (c.Action == "delete" && g.SchemaVersion == appCenterAbsentDeleteProtocol) {
		if g.WorkloadUid != "" {
			return invalid
		}
	} else {
		uid, err := uuid.Parse(g.WorkloadUid)
		if err != nil || uid == uuid.Nil || uid.String() != g.WorkloadUid {
			return invalid
		}
	}

	return nil
}

// Version 5 is an administrator force upgrade of an OCI channel app. Executors
// that predate it reject the version instead of running an ordinary upgrade.
const appCenterForceUpgradeProtocol = 5

// Version 6 is an idempotent delete when the bound workload is already absent
// (for example, cleaning up an incomplete/failed installation record).
const appCenterAbsentDeleteProtocol = 6
const unifiedUpgrade = 7

// Version 2 fences same-version recovery against rollback to an executor that
// predates the live-image version floor. Other commands retain protocol 1.
func appCenterProtocolSupported(version uint32, action string) bool {
	switch version {
	case 1:
		return action == "install" || action == "upgrade" || action == "start" || action == "stop" || action == "restart" || action == "delete"
	case 2, 3:
		return action == "upgrade"
	case 4:
		return action == "install"
	case appCenterForceUpgradeProtocol, unifiedUpgrade:
		return action == "upgrade"
	case appCenterAbsentDeleteProtocol:
		return action == "delete"
	default:
		return false
	}
}

func appCenterOperationHash(in *pb.AppCenterRequest) [32]byte {
	copy := proto.Clone(in).(*pb.AppCenterRequest)
	copy.Command.RequestId = ""
	raw, _ := proto.MarshalOptions{Deterministic: true}.Marshal(copy)
	return sha256.Sum256(append([]byte("station.runtime.appcenter.v1\x00"), raw...))
}

func bindAppCenterTarget(t Target, in *pb.AppRequest, guard *pb.AppCenterGuard) (Target, error) {
	if guard.SchemaVersion >= 2 && guard.SchemaVersion != appCenterAbsentDeleteProtocol && t.OCIChart == nil {
		return Target{}, status.Error(codes.FailedPrecondition, "Recovery requires a verified OCI release")
	}
	if guard.TemplateDigest != "sha256:"+hex.EncodeToString(t.Hash[:]) {
		return Target{}, status.Error(codes.FailedPrecondition, "Protected execution template changed")
	}
	// Ownership is mandatory even for templates without injected environment.
	t.AppCenter, t.InstallationID, t.ExpectedUID = true, in.InstallationId, guard.WorkloadUid
	t.AdoptExisting = guard.SchemaVersion == 4
	t.AbsentDelete = guard.SchemaVersion == appCenterAbsentDeleteProtocol
	t.RecoveryBaselineID, t.RecoveryBaselineDigest = guard.RecoveryBaselineId, guard.RecoveryBaselineDigest
	if guard.SchemaVersion == unifiedUpgrade {
		t.update = &upgradePolicy{idle: guard.RequireIdle, stopped: guard.KeepStopped}
	}
	if guard.SchemaVersion == appCenterForceUpgradeProtocol {
		t.ForceUpgrade, t.ForceBasisOperationID = true, guard.ForceBasisOperationId
	}
	return t, nil
}
