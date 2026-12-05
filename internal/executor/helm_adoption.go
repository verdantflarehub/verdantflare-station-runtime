package executor

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/recoverybaseline"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/release"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func adoptionProof(id, digest string) (recoverybaseline.Baseline, error) {
	b, err := recoverybaseline.Find(os.Getenv(recoverybaseline.AdoptionEnv), id, digest, time.Now())
	if err != nil || b.Adoption == nil {
		return recoverybaseline.Baseline{}, errors.New("adoption evidence missing or expired")
	}
	return b, nil
}

func legacyReleaseUnbound(rel *release.Release, appID string) bool {
	if rel.Name != appID {
		return false
	}
	switch bound := rel.Config["station"].(type) {
	case nil:
		return true
	case map[string]interface{}:
		for _, field := range []string{"stationId", "organizationId", "installationId", "templateHash", "packageDigest", "recoveryBaselineId", "recoveryBaselineDigest", "recoveryOperation"} {
			if value := bound[field]; value != nil && value != "" {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func hasStationOwnership(annotations map[string]string) bool {
	for _, key := range []string{ownerKey, orgKey, installationKey, hashKey, appCenterOperationKey} {
		if annotations[key] != "" {
			return true
		}
	}
	return false
}

func observedAdoptionDeployment(obj runtime.Object) (*appsv1.Deployment, error) {
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	var d appsv1.Deployment
	if err != nil || runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &d) != nil ||
		d.Spec.Replicas == nil || *d.Spec.Replicas != 0 || d.Status.Replicas != 0 || d.Status.ObservedGeneration < d.Generation {
		return nil, errors.New("adoption requires an observed zero-replica Deployment")
	}
	return &d, nil
}

func checkAdoptionClaims(cfg *action.Configuration, b recoverybaseline.Baseline, deployment *appsv1.Deployment) error {
	claims := map[string]bool{}
	for _, volume := range deployment.Spec.Template.Spec.Volumes {
		if volume.PersistentVolumeClaim != nil {
			claims[volume.PersistentVolumeClaim.ClaimName] = true
		}
	}
	if len(claims) != len(b.Adoption.Claims) {
		return errors.New("adoption external claim inventory changed")
	}
	for name, expected := range b.Adoption.Claims {
		if !claims[name] || b.Resources["PersistentVolumeClaim/"+b.Namespace+"/"+name].UID != "" {
			return errors.New("adoption requires existing external claims")
		}
		manifest := fmt.Sprintf("apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata:\n  name: %s\n  namespace: %s\n", name, b.Namespace)
		rows, err := cfg.KubeClient.Build(strings.NewReader(manifest), false)
		if err != nil || len(rows) != 1 || rows[0].Get() != nil {
			return errors.New("adoption external claim unavailable")
		}
		raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(rows[0].Object)
		var claim corev1.PersistentVolumeClaim
		if err != nil || runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &claim) != nil ||
			claim.Name != name || claim.Namespace != b.Namespace || string(claim.UID) != expected.UID ||
			claim.DeletionTimestamp != nil || claim.Status.Phase != corev1.ClaimBound || claim.Spec.VolumeName != expected.VolumeName {
			return errors.New("adoption external claim binding changed")
		}
	}
	return nil
}

func checkAdoptedResources(cfg *action.Configuration, rel *release.Release, b recoverybaseline.Baseline, t Target, operation, station, org string) error {
	if rel.Version != b.HelmRevision+1 && rel.Version != b.HelmRevision+2 {
		return errors.New("adoption release revision changed")
	}
	rows, err := cfg.KubeClient.Build(strings.NewReader(rel.Manifest), false)
	if err != nil || len(rows) != len(b.Resources) {
		return errors.New("adoption resource inventory changed")
	}
	var deployment *appsv1.Deployment
	seen := map[string]bool{}
	for _, info := range rows {
		key := recoveryResourceKey(info)
		expected, ok := b.Resources[key]
		if !ok || seen[key] || info.Get() != nil {
			return errors.New("adoption resource unavailable")
		}
		seen[key] = true
		a, err := meta.Accessor(info.Object)
		if err != nil || a.GetDeletionTimestamp() != nil || string(a.GetUID()) != expected.UID ||
			!adoptionResourceUnchanged(info.Object, expected, a, key, b, t, operation, station, org) {
			return errors.New("adopted resource identity changed")
		}
		if info.Mapping.GroupVersionKind.Kind == "Deployment" && info.Name == b.WorkloadName {
			deployment, err = observedAdoptionDeployment(info.Object)
			if err != nil {
				return err
			}
		}
	}
	if deployment == nil {
		return errors.New("adopted workload absent")
	}
	return checkAdoptionClaims(cfg, b, deployment)
}

// Only exact annotations from the original Operation may be discarded to
// re-compute the original digest. The first attempt never accepts them.
func adoptionResourceUnchanged(live runtime.Object, expected recoverybaseline.Resource, accessor metav1.Object, key string, b recoverybaseline.Baseline, t Target, operation, station, org string) bool {
	annotations := accessor.GetAnnotations()
	if operation == "" || annotations[appCenterOperationKey] != operation ||
		annotations[ownerKey] != station || annotations[orgKey] != org ||
		annotations[installationKey] != t.InstallationID || annotations[appKey] != t.AppID ||
		annotations[hashKey] != hex.EncodeToString(t.Hash[:]) {
		return false
	}
	original := live.DeepCopyObject()
	a, err := meta.Accessor(original)
	if err != nil {
		return false
	}
	originalAnnotations := a.GetAnnotations()
	for _, annotation := range []string{appCenterOperationKey, ownerKey, orgKey, installationKey, hashKey} {
		delete(originalAnnotations, annotation)
	}
	a.SetAnnotations(originalAnnotations)
	if digest, err := recoveryResourceDigest(original); err == nil && digest == expected.Digest {
		return true
	}
	if key == "Deployment/"+b.Namespace+"/"+b.WorkloadName {
		return false
	}
	// Some original resources carried an app-id, while others gained it
	// through the fixed post-renderer. The pinned digest disambiguates them.
	delete(originalAnnotations, appKey)
	a.SetAnnotations(originalAnnotations)
	digest, err := recoveryResourceDigest(original)
	return err == nil && digest == expected.Digest
}

func adoptionFailedAttempt(rel *release.Release, b recoverybaseline.Baseline, t Target, operation, station, org string) bool {
	if operation == "" || rel == nil || rel.Info == nil || rel.Info.Status != release.StatusFailed ||
		rel.Name != b.AppID || rel.Namespace != b.Namespace || rel.Version != b.HelmRevision+1 ||
		!releaseBoundToInstallation(rel, t, station, org) || releasePackageDigest(rel) != b.TargetPackageDigest {
		return false
	}
	bound, _ := rel.Config["station"].(map[string]interface{})
	return bound["recoveryBaselineId"] == b.ID && bound["recoveryBaselineDigest"] == b.Digest &&
		bound["recoveryOperation"] == operation && bound["templateHash"] == hex.EncodeToString(t.Hash[:])
}

type adoptionLeaseReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Check the existing scheduler before each read and write attempt. A queued
// request may still arrive afterwards; the metadata-only wire guard and
// deployment resourceVersion prevent the adoption from overwriting scale.
func checkAdoptionGPU(ctx context.Context, db adoptionLeaseReader, station string, guard *pb.AppCenterGuard) error {
	b, err := adoptionProof(guard.RecoveryBaselineId, guard.RecoveryBaselineDigest)
	if err != nil {
		return status.Error(codes.FailedPrecondition, "Adoption evidence unavailable")
	}
	if b.Adoption.LeaseHolder == "" {
		return nil
	}
	if db == nil {
		return status.Error(codes.Unavailable, "Adoption lease observation unavailable")
	}
	var active bool
	err = db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM station.gpu_resource_leases
     WHERE station_id=$1 AND holder_app_id=$2 AND stage_id=$3 AND state NOT IN ('released','expired'))`,
		station, b.Adoption.LeaseHolder, b.Adoption.LeaseStage).Scan(&active)
	if err != nil {
		return status.Error(codes.Unavailable, "Adoption lease observation unavailable")
	}
	if active {
		return status.Error(codes.Aborted, "Adoption GPU stage has an active lease")
	}
	return nil
}
