package executor

import (
	"context"
	"encoding/hex"

	"github.com/google/uuid"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type AppCenterInspector interface {
	InspectAppCenter(context.Context, Target, string, string, string) (*pb.AppCenterObservation, error)
}

func (s *Service) InspectBound(ctx context.Context, in *pb.AppCenterInspection) (*pb.AppCenterObservation, error) {
	invalid := status.Error(codes.InvalidArgument, "Invalid protected inspection")
	if in == nil || proto.Size(in) > 4096 || len(in.ProtoReflect().GetUnknown()) != 0 || !appCenterProtocolSupported(in.SchemaVersion, in.Action) ||
		!validName(in.AppId) || !versionPattern.MatchString(in.AppVersion) || len(in.AppVersion) > 64 || !appCenterDigest.MatchString(in.TemplateDigest) {
		return nil, invalid
	}
	if in.SchemaVersion >= 3 && in.SchemaVersion != unifiedUpgrade && in.SchemaVersion != appCenterForceUpgradeProtocol && in.SchemaVersion != appCenterAbsentDeleteProtocol {
		if !validName(in.RecoveryBaselineId) || !appCenterDigest.MatchString(in.RecoveryBaselineDigest) {
			return nil, invalid
		}
	} else if in.RecoveryBaselineId != "" || in.RecoveryBaselineDigest != "" {
		return nil, invalid
	}
	for _, value := range []string{in.UserId, in.OrganizationId, in.StationId} {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil || id.String() != value {
			return nil, invalid
		}
	}
	if in.StationId != s.StationID {
		return nil, status.Error(codes.PermissionDenied, "Station mismatch")
	}
	if in.Action == "install" && in.SchemaVersion == 1 {
		if in.InstallationId != "" {
			return nil, invalid
		}
	} else {
		id, err := uuid.Parse(in.InstallationId)
		if err != nil || id.Version() != 7 || id.String() != in.InstallationId {
			return nil, invalid
		}
	}

	bases := s.Targets
	_, registeredBase := findBaseTarget(s.Targets, in.AppId, in.AppVersion)
	if in.SchemaVersion == 4 || (!registeredBase && !(in.Action == "install" && in.SchemaVersion == 1 && s.Charts != nil)) {
		var err error
		bases, err = s.protectedBases(ctx, &pb.AppRequest{AppId: in.AppId, AppVersion: in.AppVersion, InstallationId: in.InstallationId, StationId: in.StationId, OrganizationId: in.OrganizationId, Action: in.Action}, &pb.AppCenterGuard{SchemaVersion: in.SchemaVersion, TemplateDigest: in.TemplateDigest, RecoveryBaselineId: in.RecoveryBaselineId, RecoveryBaselineDigest: in.RecoveryBaselineDigest})
		if err != nil {
			if !(in.Action == "delete" && (in.SchemaVersion == 1 || in.SchemaVersion == appCenterAbsentDeleteProtocol) && s.Charts != nil && !registeredBase) {
				return nil, status.Error(codes.FailedPrecondition, "Protected installation base unavailable")
			}
			bases = s.Targets
		}
	}
	manifest := ""
	if in.SchemaVersion == 4 {
		b, err := adoptionProof(in.RecoveryBaselineId, in.RecoveryBaselineDigest)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, "Missing adoption proof")
		}
		if s.Pool == nil && b.Adoption.LeaseHolder != "" {
			return nil, status.Error(codes.Unavailable, "Adoption lease observation unavailable")
		}
		if err := checkAdoptionGPU(ctx, s.Pool, in.StationId, &pb.AppCenterGuard{RecoveryBaselineId: in.RecoveryBaselineId, RecoveryBaselineDigest: in.RecoveryBaselineDigest}); err != nil {
			return nil, err
		}
		manifest = b.Adoption.ManifestDigest
	}
	t, exists := bases[in.AppId+"@"+in.AppVersion]
	if s.Charts != nil && (!exists || (in.SchemaVersion >= 2 && in.SchemaVersion != appCenterAbsentDeleteProtocol) || !registeredBase || in.TemplateDigest != "sha256:"+hex.EncodeToString(t.Hash[:])) {
		if ociTarget, ok := s.Charts.resolve(ctx, bases, in.AppId, in.AppVersion, manifest, in.TemplateDigest, in.SchemaVersion == 4, museSite{in.StationId, in.OrganizationId, in.InstallationId}); ok {
			t, exists = ociTarget, true
		}
	}
	if !exists || t.Deployment == nil || t.AppID != in.AppId || t.Version != in.AppVersion ||
		in.TemplateDigest != "sha256:"+hex.EncodeToString(t.Hash[:]) || !validInstallationBindings(t) ||
		t.DiskBytes > 0 || len(t.Models) > 0 || (in.SchemaVersion >= 2 && in.SchemaVersion != appCenterAbsentDeleteProtocol && t.OCIChart == nil) {
		return nil, status.Error(codes.FailedPrecondition, "Protected execution template or preparation support unavailable")
	}
	if in.InstallationId != "" {
		var err error
		t, err = bindInstallation(t, &pb.AppRequest{InstallationId: in.InstallationId, StationId: in.StationId, OrganizationId: in.OrganizationId, AppId: in.AppId, AppVersion: in.AppVersion})
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, "Invalid installation binding")
		}
	}
	t.AppCenter, t.InstallationID = true, in.InstallationId
	if in.SchemaVersion == unifiedUpgrade {
		t.update = &upgradePolicy{}
	}
	t.AdoptExisting = in.SchemaVersion == 4
	t.AbsentDelete = in.SchemaVersion == appCenterAbsentDeleteProtocol
	t.RecoveryBaselineID, t.RecoveryBaselineDigest = in.RecoveryBaselineId, in.RecoveryBaselineDigest
	inspector, ok := s.Driver.(AppCenterInspector)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "Protected inspection driver unavailable")
	}
	out, err := inspector.InspectAppCenter(ctx, t, in.Action, in.StationId, in.OrganizationId)
	if err == nil && out != nil {
		out.SchemaVersion = in.SchemaVersion
	}
	return out, err
}

// No database, creation marker or synthetic installation is needed to inspect
// an absent workload. An existing installation uses a fresh UID and then checks
// it again alongside all resource ownership before returning an observation.
func (k *Kubernetes) InspectAppCenter(ctx context.Context, t Target, action, station, org string) (*pb.AppCenterObservation, error) {
	out := &pb.AppCenterObservation{SchemaVersion: 1, TemplateDigest: "sha256:" + hex.EncodeToString(t.Hash[:]), Namespace: t.Deployment.Namespace, WorkloadName: t.Deployment.Name}
	live, err := k.Client.AppsV1().Deployments(out.Namespace).Get(ctx, out.WorkloadName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if !(action == "install" && !t.AdoptExisting) && !(action == "delete" && t.AbsentDelete) {
			return nil, status.Error(codes.FailedPrecondition, "Installed workload is missing")
		}
		out.State = "absent"
	} else if err != nil {
		return nil, status.Error(codes.Unavailable, "Workload observation unavailable")
	} else {
		if (action == "install" && !t.AdoptExisting) || (action == "delete" && t.AbsentDelete) {
			return nil, status.Error(codes.FailedPrecondition, "Install requires an absent workload")
		}
		id, e := uuid.Parse(string(live.UID))
		if e != nil || id == uuid.Nil || id.String() != string(live.UID) {
			return nil, status.Error(codes.FailedPrecondition, "Workload has invalid identity")
		}
		isStopped := live.Spec.Replicas != nil && *live.Spec.Replicas == 0 &&
			live.Status.ObservedGeneration >= live.Generation && live.Status.Replicas == 0
		isRunning := live.Spec.Replicas != nil && *live.Spec.Replicas > 0 &&
			live.Status.ObservedGeneration >= live.Generation && live.Status.AvailableReplicas > 0
		isDesiredActive := live.Spec.Replicas == nil || *live.Spec.Replicas > 0
		allSubordinatesStopped := true
		anySubordinateActive := false
		for _, sub := range t.SubordinateDeployments {
			subLive, subErr := k.Client.AppsV1().Deployments(sub.Namespace).Get(ctx, sub.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(subErr) {
				continue
			}
			if subErr != nil {
				return nil, status.Error(codes.Unavailable, "Workload observation unavailable")
			}
			subStopped := subLive.Spec.Replicas != nil && *subLive.Spec.Replicas == 0 &&
				subLive.Status.ObservedGeneration >= subLive.Generation && subLive.Status.Replicas == 0
			if !subStopped {
				allSubordinatesStopped = false
				anySubordinateActive = true
			}
		}
		switch action {
		case "install":
			if !isStopped || !allSubordinatesStopped {
				return nil, status.Error(codes.FailedPrecondition, "Adoption requires an observed stopped workload")
			}
			out.State = "stopped"
		case "start":
			if !isStopped || !allSubordinatesStopped {
				return nil, status.Error(codes.FailedPrecondition, "Start requires an observed stopped workload")
			}
			out.State = "stopped"
		case "stop":
			if !isRunning && !(isStopped && anySubordinateActive) {
				return nil, status.Error(codes.FailedPrecondition, "Stop requires an observed running workload")
			}
			out.State = "running"
		case "restart", "delete", "upgrade":
			if isStopped && allSubordinatesStopped {
				out.State = "stopped"
			} else if isRunning || isDesiredActive || anySubordinateActive {
				out.State = "running"
			} else if action == "delete" {
				out.State = "stopped"
			} else {
				return nil, status.Error(codes.FailedPrecondition, "Action requires an observed running or stopped workload")
			}
		default:
			return nil, status.Error(codes.FailedPrecondition, "Action has no protected execution support")
		}
		t.ExpectedUID, out.WorkloadUid = string(live.UID), string(live.UID)
	}
	if err := k.CheckAppCenter(ctx, t, action, "", station, org, true); err != nil {
		return nil, err
	}
	if action == "install" || action == "upgrade" {
		if err := k.dependencies(ctx, t); err != nil {
			return nil, status.Error(codes.FailedPrecondition, "Required workload dependencies are unavailable")
		}
	}
	if t.update != nil {
		reader, ok := k.Charts.(*HelmLifecycle)
		if !ok {
			return nil, status.Error(codes.Unimplemented, "Upgrade checks unavailable")
		}
		out.Activity, err = reader.previewActivity(ctx, t, station, org)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, "Installed release changed")
		}
	}
	return out, nil
}
