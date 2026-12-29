package executor

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/google/uuid"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/release"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"os"
	"strings"
	"time"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/recoverybaseline"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Missing legacy templates can only be reconstructed for a bound repair. This
// private base is never registered as a new legacy install/stop/delete target.
func (s *Service) recoveryBases(ctx context.Context, app, version, installation, station, org, uid, operation, baselineID, baselineDigest, packageDigest string) (map[string]Target, error) {
	if !appCenterDigest.MatchString(packageDigest) {
		return nil, errors.New("invalid recovery package")
	}
	if _, exists := findBaseTarget(s.Targets, app, version); exists {
		return s.Targets, nil
	}
	driver, ok := s.Driver.(*Kubernetes)
	if !ok || driver.Client == nil {
		return nil, errors.New("recovery observation unavailable")
	}
	var live *appsv1.Deployment
	b, err := recoverybaseline.Find(os.Getenv(recoverybaseline.Env), baselineID, baselineDigest, time.Now())
	if err == nil {
		if b.AppID != app || b.TargetVersion != version || b.InstallationID != installation || b.StationID != station || b.OrganizationID != org || b.TargetPackageDigest != packageDigest || uid != "" && b.WorkloadUID != uid {
			return nil, errors.New("recovery base binding changed")
		}
		live, err = driver.Client.AppsV1().Deployments(b.Namespace).Get(ctx, b.WorkloadName, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		uid = b.WorkloadUID
	} else {
		// A restart after Helm committed must still resume after evidence removal.
		// Search only already-controlled namespaces and only the exact guarded UID
		// with this operation's completed ownership marker. Full Helm proof follows.
		if operation == "" || uid == "" {
			return nil, err
		}
		namespaces := map[string]bool{}
		for _, t := range s.Targets {
			if t.Deployment != nil && t.Deployment.Namespace != "default" {
				namespaces[t.Deployment.Namespace] = true
			}
		}
		if len(namespaces) == 0 || len(namespaces) > 16 {
			return nil, errors.New("recovery namespace unavailable")
		}
		for ns := range namespaces {
			rows, e := driver.Client.AppsV1().Deployments(ns).List(ctx, metav1.ListOptions{})
			if e != nil {
				return nil, e
			}
			for i := range rows.Items {
				d := &rows.Items[i]
				if string(d.UID) == uid && d.Annotations[appCenterOperationKey] == operation && d.Annotations[hashKey] == packageDigest[len("sha256:"):] {
					if live != nil {
						return nil, errors.New("duplicate recovery UID")
					}
					live = d.DeepCopy()
				}
			}
		}
	}
	if live == nil || live.DeletionTimestamp != nil || string(live.UID) != uid || live.Annotations[ownerKey] != station || live.Annotations[orgKey] != org || live.Annotations[installationKey] != installation || live.Annotations[appKey] != app {
		return nil, errors.New("recovery workload ownership changed")
	}
	// No runtime registry or cached legacy target is modified. The OCI loader
	// supplies the exact verified package and the normal full recovery proof
	// rechecks every resource, original Helm record and conditional write.
	bases := make(map[string]Target, len(s.Targets)+1)
	for key, t := range s.Targets {
		bases[key] = t
	}
	base := Target{AppID: app, Version: version, Deployment: live.DeepCopy()}
	if err == nil {
		for key := range b.Resources {
			parts := strings.Split(key, "/")
			if len(parts) == 3 && parts[0] == "Service" {
				if parts[1] != live.Namespace {
					return nil, errors.New("recovery Service outside bound namespace")
				}
				base.Services = append(base.Services, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: parts[1], Name: parts[2]}})
			}
		}
	}
	bases[app+"@"+version] = base
	return bases, nil
}

// RefVSR Chart 0.1.2 marked its only Deployment as a subordinate. Admit
// that exact candidate to the normal ownership, UID and InstalledOCIBase
// checks. The requested version during upgrade belongs to the destination.
func legacyRefVSRPrimary(d *appsv1.Deployment) bool {
	return d.Namespace == "verdantflare-app" && d.Name == "video-refvsr" &&
		d.Annotations[appKey] == d.Name && d.Labels["app.kubernetes.io/version"] == "0.18.42" &&
		d.Labels[appCenterServiceLabel] == "false" && d.Annotations[appCenterServiceLabel] == "false" &&
		d.Annotations[hashKey] == "6ed4563b420b0d7c1f83b79ddbfc24d0b3b38e586dd004f7f26498eeea6c65cf"
}

// A completed repair remains usable after restart, without adding a legacy
// registry entry. Only protected requests can discover these installations.
func (s *Service) protectedBases(ctx context.Context, in *pb.AppRequest, guard *pb.AppCenterGuard) (map[string]Target, error) {
	if guard.SchemaVersion == 4 {
		b, err := adoptionProof(guard.RecoveryBaselineId, guard.RecoveryBaselineDigest)
		if err != nil {
			return nil, err
		}
		if b.AppID != in.AppId || b.TargetVersion != in.AppVersion || b.InstallationID != in.InstallationId ||
			b.StationID != in.StationId || b.OrganizationID != in.OrganizationId ||
			b.TargetPackageDigest != guard.TemplateDigest || (guard.WorkloadUid != "" && b.WorkloadUID != guard.WorkloadUid) {
			return nil, errors.New("adoption baseline does not match the command")
		}
		driver, ok := s.Driver.(*Kubernetes)
		if !ok || driver.Client == nil {
			return nil, errors.New("adoption observation unavailable")
		}
		live, err := driver.Client.AppsV1().Deployments(b.Namespace).Get(ctx, b.WorkloadName, metav1.GetOptions{})
		if err != nil || string(live.UID) != b.WorkloadUID || live.DeletionTimestamp != nil {
			return nil, errors.New("adoption workload identity changed")
		}
		base := Target{AppID: b.AppID, Version: b.TargetVersion, Deployment: live}
		for key := range b.Resources {
			parts := strings.Split(key, "/")
			if len(parts) == 3 && parts[0] == "Service" {
				if parts[1] != b.Namespace {
					return nil, errors.New("adoption Service outside bound namespace")
				}
				base.Services = append(base.Services, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: parts[1], Name: parts[2]}})
			}
		}
		return map[string]Target{b.AppID + "@" + b.TargetVersion: base}, nil
	}
	if _, ok := findBaseTarget(s.Targets, in.AppId, in.AppVersion); ok {
		return s.Targets, nil
	}
	if guard.SchemaVersion == 3 {
		return s.recoveryBases(ctx, in.AppId, in.AppVersion, in.InstallationId, in.StationId, in.OrganizationId, guard.WorkloadUid, in.OperationId, guard.RecoveryBaselineId, guard.RecoveryBaselineDigest, guard.TemplateDigest)
	}
	driver, ok := s.Driver.(*Kubernetes)
	if !ok || driver.Client == nil || in.Action == "install" || in.InstallationId == "" {
		return nil, errors.New("protected installation base unavailable")
	}
	verifier, ok := driver.Charts.(interface {
		InstalledOCIBase(context.Context, Target, string, string) (Target, error)
	})
	if !ok {
		return nil, errors.New("recovered installation proof unavailable")
	}
	namespaces := map[string]bool{}
	for _, t := range s.Targets {
		if t.Deployment != nil && t.Deployment.Namespace != "default" {
			namespaces[t.Deployment.Namespace] = true
		}
	}
	if len(namespaces) == 0 || len(namespaces) > 16 {
		return nil, errors.New("controlled namespace unavailable")
	}
	var base *Target
	for ns := range namespaces {
		rows, err := driver.Client.AppsV1().Deployments(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, err
		}
		for i := range rows.Items {
			live := &rows.Items[i]
			if isSubordinateAppCenterDeployment(live) && !legacyRefVSRPrimary(live) {
				continue
			}
			a := live.Annotations
			if a[appKey] != in.AppId || a[ownerKey] != in.StationId || a[orgKey] != in.OrganizationId || a[installationKey] != in.InstallationId || !appCenterDigest.MatchString("sha256:"+a[hashKey]) || guard.WorkloadUid != "" && guard.WorkloadUid != string(live.UID) {
				continue
			}
			candidate := Target{AppID: in.AppId, Version: in.AppVersion, InstallationID: in.InstallationId, ExpectedUID: string(live.UID), Deployment: live.DeepCopy()}
			// A force retry uses the same pinned source and destination proof.
			// The force protocol validates the prior busy operation separately.
			jimengRetry := guard.SchemaVersion == appCenterForceUpgradeProtocol &&
				in.AppId == "jimeng" && in.AppVersion == "0.1.16" && guard.TemplateDigest == jimengDestination
			if in.Action == "upgrade" && (guard.SchemaVersion == 2 || guard.SchemaVersion == unifiedUpgrade || jimengRetry) {
				candidate.inspectionUpgradeDigest = guard.TemplateDigest
			}
			expected, err := verifier.InstalledOCIBase(ctx, candidate, in.StationId, in.OrganizationId)
			if err != nil {
				return nil, err
			}
			candidate = expected
			if base != nil {
				return nil, errors.New("multiple recovered installation bases")
			}
			base = &candidate
		}
	}
	if base == nil {
		return nil, errors.New("recovered installation base missing")
	}
	out := make(map[string]Target, len(s.Targets)+1)
	for key, t := range s.Targets {
		out[key] = t
	}
	out[in.AppId+"@"+in.AppVersion] = *base
	return out, nil
}
func (h *HelmLifecycle) InstalledOCIBase(ctx context.Context, t Target, station, org string) (Target, error) {
	if ctx.Err() != nil {
		return Target{}, ctx.Err()
	}
	cfg, err := h.configuration(t.Deployment.Namespace)
	if err != nil {
		return Target{}, err
	}
	rel, err := cfg.Releases.Last(t.AppID)
	if err != nil {
		return Target{}, err
	}
	return installedOCIBaseProof(cfg, rel, t, station, org)
}
func installedOCIBaseProof(cfg *action.Configuration, rel *release.Release, t Target, station, org string) (Target, error) {
	if rel == nil || t.Deployment == nil {
		return Target{}, errors.New("fixed OCI installation absent")
	}
	bound, _ := rel.Config["station"].(map[string]interface{})
	hash, err := hex.DecodeString(t.Deployment.Annotations[hashKey])
	if err != nil || len(hash) != 32 {
		return Target{}, errors.New("installation has no fixed OCI template")
	}
	copy(t.Hash[:], hash)
	digest := t.inspectionUpgradeDigest
	t.inspectionUpgradeDigest = ""
	legacy := h3Original(rel, t, station, org, digest, t.Deployment)
	blender := blenderOriginal(rel, t, station, org, digest, t.Deployment)
	if blender {
		t.Deployment = t.Deployment.DeepCopy()
		t.Deployment.Spec.Template.Spec.Containers[0].Image = blenderImage + "25"
	}
	photo := pcOriginal(cfg, rel, t, station, org, digest, t.Deployment)
	if photo {
		t.Deployment = t.Deployment.DeepCopy()
		t.Deployment.Spec.Template.Spec.Containers[0].Image = pcRecorded
	}
	if legacy {
		t.Deployment = t.Deployment.DeepCopy()
		t.Deployment.Spec.Template.Spec.Containers[0].Image = h3Image + "0.1.18"
	}
	t.OCIChart = &OCIChartMeta{PackageDigest: "sha256:" + t.Deployment.Annotations[hashKey]}
	if requireDeployedRelease(rel, t.Deployment.Namespace) != nil || !releaseBoundToInstallation(rel, t, station, org) || bound["templateHash"] != t.Deployment.Annotations[hashKey] || releasePackageDigest(rel) != t.OCIChart.PackageDigest || checkChartManifest(t, rel.Manifest, chartValues(t, station, org)) != nil {
		return Target{}, errors.New("fixed OCI installation binding changed")
	}
	expected, err := renderedChartDeployment(rel.Manifest, t.Deployment.Name, t.Deployment.Namespace)
	if err != nil {
		return Target{}, err
	}
	out := t
	out.Deployment = expected
	out.SubordinateDeployments = nil
	out.Services = nil
	resources, err := cfg.KubeClient.Build(strings.NewReader(rel.Manifest), false)
	if err != nil {
		return Target{}, err
	}
	for _, info := range resources {
		wanted := info.Object.DeepCopyObject()
		if err := info.Get(); err != nil {
			return Target{}, err
		}
		observedObject := info.Object
		kind := info.Mapping.GroupVersionKind.Kind
		if kind == "Service" {
			a, _ := meta.Accessor(wanted)
			if a == nil {
				return Target{}, errors.New("invalid installed Service")
			}
			out.Services = append(out.Services, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: a.GetName(), Namespace: a.GetNamespace()}})
		}
		if kind == "Deployment" && info.Namespace == t.Deployment.Namespace {
			want, err := runtime.DefaultUnstructuredConverter.ToUnstructured(wanted)
			if err != nil {
				return Target{}, err
			}
			have, err := runtime.DefaultUnstructuredConverter.ToUnstructured(info.Object)
			if err != nil {
				return Target{}, err
			}
			if info.Name == t.Deployment.Name {
				a, _ := meta.Accessor(info.Object)
				if a == nil || string(a.GetUID()) != t.ExpectedUID {
					return Target{}, errors.New("installed workload UID changed")
				}
				if blender {
					if !blenderOriginal(rel, t, station, org, digest, h3Observed(info.Object)) {
						return Target{}, errBlender
					}
					observedObject, err = blenderRecordedCopy(info.Object)
					if err != nil {
						return Target{}, err
					}
				}
				if photo {
					if !pcOriginal(cfg, rel, t, station, org, digest, h3Observed(info.Object)) {
						return Target{}, errors.New("PhotoCraft source changed during inspection")
					}
					observedObject, err = pcRecordedCopy(info.Object)
					if err != nil {
						return Target{}, err
					}
				}
				if legacy {
					if !h3Original(rel, t, station, org, digest, h3Observed(info.Object)) {
						return Target{}, errors.New("H3 source changed during inspection")
					}
					observedObject, err = h3RecordedCopy(info.Object)
					if err != nil {
						return Target{}, err
					}
				}
				desired, found, _ := unstructured.NestedInt64(want, "spec", "replicas")
				if !found || desired < 1 {
					desired = 1
				}
				desiredReplica := int32(desired)
				expected.Spec.Replicas = &desiredReplica
				observed, found, _ := unstructured.NestedInt64(have, "spec", "replicas")
				if !found || observed != 0 && observed != desired {
					return Target{}, errors.New("installed replicas differ from lifecycle states")
				}
				if err := unstructured.SetNestedField(want, observed, "spec", "replicas"); err != nil {
					return Target{}, err
				}
			} else {
				sub, err := renderedChartDeployment(rel.Manifest, info.Name, info.Namespace)
				if err != nil {
					return Target{}, err
				}
				desired, wantFound, _ := unstructured.NestedInt64(want, "spec", "replicas")
				if !wantFound {
					desired = 1
				}
				if desired < 0 {
					return Target{}, errors.New("invalid subordinate workload replicas")
				}
				desiredReplica := int32(desired)
				if desired == 0 && wantFound && restoreRefVSRWorker(rel, expected, sub) {
					desiredReplica = 1
				}
				sub.Spec.Replicas = &desiredReplica
				out.SubordinateDeployments = append(out.SubordinateDeployments, sub)
				observed, haveFound, _ := unstructured.NestedInt64(have, "spec", "replicas")
				if wantFound || haveFound {
					maxAllowed := desired
					if maxAllowed == 0 {
						maxAllowed = 1
					}
					if !haveFound || (observed != 0 && observed != maxAllowed) {
						return Target{}, errors.New("installed replicas differ from lifecycle states")
					}
					if err := unstructured.SetNestedField(want, observed, "spec", "replicas"); err != nil {
						return Target{}, err
					}
				}
			}
			const key = "station.verdantflare.com/restart-operation"
			value, found, _ := unstructured.NestedString(have, "spec", "template", "metadata", "annotations", key)
			if found {
				operation, err := uuid.Parse(value)
				if err != nil || operation.Version() != 7 || operation.String() != value {
					return Target{}, errors.New("invalid lifecycle restart marker")
				}
				if err := unstructured.SetNestedField(want, value, "spec", "template", "metadata", "annotations", key); err != nil {
					return Target{}, err
				}
			}
			wanted = &unstructured.Unstructured{Object: want}
		}
		if kind == "ConfigMap" {
			observedObject = jimengComparison(rel, t, station, org, digest, wanted, observedObject)
		}
		matches, err := releaseResourceMatches(wanted, observedObject, rel, kind)
		if err != nil || !matches {
			return Target{}, errors.New("fixed OCI installation resources changed")
		}
	}
	return out, nil
}

// Both pinned charts declare one control and one resident worker. The stopped
// post-renderer wrote zero into the release manifest, not into the chart values.
func refVSRResident(d metav1.Object, name, role string) bool {
	a, l := d.GetAnnotations(), d.GetLabels()
	if d.GetNamespace() != "verdantflare-app" || d.GetName() != name || l["app.kubernetes.io/name"] != name ||
		l[appCenterServiceLabel] != role || a[appCenterServiceLabel] != role || a[appKey] != "video-refvsr" ||
		a[ownerKey] == "" || a[orgKey] == "" || a[installationKey] == "" {
		return false
	}
	switch l["app.kubernetes.io/version"] {
	case "0.18.46":
		return a[hashKey] == "d15a85c3c611294cbf6e58916a3101c5b5f02d12d87b4a20fe1c1392219d178c"
	case "0.18.47":
		return a[hashKey] == "77af2222ea232f6bf0b7a523189efe97117e70c1d799f1601a7d82424fb682a0"
	}
	return false
}

func restoreRefVSRWorker(rel *release.Release, control, worker *appsv1.Deployment) bool {
	if rel.Chart == nil || !refVSRResident(control, "video-refvsr", "true") || !refVSRResident(worker, "video-refvsr-worker", "false") {
		return false
	}
	for _, k := range []string{ownerKey, orgKey, installationKey, hashKey} {
		if control.Annotations[k] != worker.Annotations[k] {
			return false
		}
	}
	replicas, ok := rel.Config["replicas"]
	if !ok {
		replicas = rel.Chart.Values["replicas"]
	}
	return replicas == json.Number("1") || replicas == float64(1) || replicas == int64(1) || replicas == 1
}
