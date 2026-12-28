package executor

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const appCenterOperationKey = "station.verdantflare.com/appcenter-creation-operation"

func ownedWorkload(a map[string]string, t Target, station, org string) bool {
	if t.OCIChart == nil {
		return owned(a, t, station, org)
	}
	if a[ownerKey] != station || a[orgKey] != org || a[appKey] != t.AppID || len(a[hashKey]) != 64 {
		return false
	}
	if t.InstallationID != "" && a[installationKey] != t.InstallationID {
		return false
	}
	return true
}

func workloadCompatible(t Target, live *appsv1.Deployment) bool {
	if t.OCIChart == nil {
		return preinstalledDeploymentCompatible(t.Deployment, live)
	}
	return live != nil && t.Deployment != nil && live.Namespace == t.Deployment.Namespace && live.Name == t.Deployment.Name && sameImages(live, t.Deployment)
}

func serviceCompatible(t Target, wanted, live *corev1.Service) bool {
	if t.OCIChart == nil {
		return preinstalledServiceCompatible(wanted, live)
	}
	return live != nil && wanted != nil && live.Namespace == wanted.Namespace && live.Name == wanted.Name
}

func appCenterWorkloadMatches(t Target, live *appsv1.Deployment, action, operation, station, org string) bool {
	compatible := workloadCompatible(t, live)
	if t.OCIChart != nil && action == "upgrade" {
		compatible = live != nil && t.Deployment != nil && live.Namespace == t.Deployment.Namespace && live.Name == t.Deployment.Name &&
			(ociChartUpgradeImagesAllowedWithMigrations(live, t.Deployment, t.OCIChart.ImageMigrations) ||
				legacyDevPrimaryUpgrade(live, t.Deployment))
	} else if t.OCIChart != nil && action == "delete" {
		compatible = live != nil && t.Deployment != nil && live.Namespace == t.Deployment.Namespace && live.Name == t.Deployment.Name &&
			(sameImages(live, t.Deployment) || ociChartUpgradeImagesAllowed(t.Deployment, live))
	}
	if (live.DeletionTimestamp != nil && action != "delete") || !ownedWorkload(live.Annotations, t, station, org) || !compatible {
		return false
	}
	if action == "install" {
		return live.Annotations[appCenterOperationKey] == operation
	}
	return (action == "start" || action == "stop" || action == "restart" || action == "delete" || action == "upgrade") && string(live.UID) == t.ExpectedUID
}

// Only an existing single-container primary can leave a legacy -dev.<run>
// build this way. Never relax the shared parser used for targets and deletion.
func legacyDevPrimaryUpgrade(live, target *appsv1.Deployment) bool {
	from, to := &live.Spec.Template.Spec, &target.Spec.Template.Spec
	if len(from.Containers) != 1 || len(to.Containers) != 1 || len(from.InitContainers) != 0 || len(to.InitContainers) != 0 {
		return false
	}
	old, next := from.Containers[0], to.Containers[0]
	if old.Name == "" || old.Name != next.Name {
		return false
	}
	base, run, found := strings.Cut(old.Image, "-dev.")
	if !found || run == "" || run[0] == '0' {
		return false
	}
	if _, err := strconv.ParseUint(run, 10, 64); err != nil {
		return false
	}
	family, current, ok := stableImageVersion(base)
	nextFamily, version, nextOK := stableImageVersion(next.Image)
	return ok && nextOK && family == nextFamily && strings.HasSuffix(family, ":"+live.Name+"-v") &&
		slices.Compare(version[:], current[:]) > 0
}

func appCenterSubordinateMatches(t Target, wanted, live *appsv1.Deployment, action, operation, station, org string) bool {
	if wanted == nil || live == nil || live.Namespace != wanted.Namespace || live.Name != wanted.Name {
		return false
	}
	compatible := sameImages(live, wanted)
	if t.OCIChart != nil && action == "upgrade" {
		compatible = ociChartUpgradeImagesAllowedWithMigrations(live, wanted, t.OCIChart.ImageMigrations)
	} else if t.OCIChart != nil && action == "delete" {
		compatible = sameImages(live, wanted) || ociChartUpgradeImagesAllowed(wanted, live)
	}
	if (live.DeletionTimestamp != nil && action != "delete") || !ownedWorkload(live.Annotations, t, station, org) || !compatible {
		return false
	}
	if action == "install" {
		return live.Annotations[appCenterOperationKey] == operation
	}
	return action == "start" || action == "stop" || action == "restart" || action == "delete" || action == "upgrade"
}

// Compare actual container versions rather than a potentially stale installation
// or Helm version. Unknown image migrations require an explicit migration path.
func upgradeImagesAllowed(live, target *appsv1.Deployment) bool {
	return compareUpgradeContainerPairs(live, target, false, nil, false)
}

// ociChartUpgradeImagesAllowed permits an OCI Chart upgrade to add new pinned
// semantic-version containers (for example converging a subordinate engine into
// the primary pod) while still requiring every existing container to remain
// present in its group and upgrade monotonically without downgrades.
func ociChartUpgradeImagesAllowed(live, target *appsv1.Deployment) bool {
	return compareUpgradeContainerPairs(live, target, true, nil, false)
}

// ociChartUpgradeImagesAllowedWithMigrations additionally lets a container
// change image family when the fixed package declares exactly that change for
// this Deployment and container (see image_migrations.go).
func ociChartUpgradeImagesAllowedWithMigrations(live, target *appsv1.Deployment, migrations []ImageMigration) bool {
	return compareUpgradeContainerPairs(live, target, true, migrations, true)
}

func compareUpgradeContainerPairs(live, target *appsv1.Deployment, allowAdded bool, migrations []ImageMigration, allowPinnedUpgrade bool) bool {
	// New containers can reuse an exact digest only when an existing regular
	// container advances to that same pin in this verified OCI upgrade.
	sharedPins := map[string]bool{}
	names := map[string]bool{}
	for group, pair := range [][2][]corev1.Container{
		{live.Spec.Template.Spec.Containers, target.Spec.Template.Spec.Containers},
		{live.Spec.Template.Spec.InitContainers, target.Spec.Template.Spec.InitContainers},
	} {
		if (!allowAdded && len(pair[0]) != len(pair[1])) || len(pair[1]) < len(pair[0]) {
			return false
		}
		images := make(map[string]string, len(pair[1]))
		for _, c := range pair[1] {
			if c.Name == "" {
				return false
			}
			if _, dup := images[c.Name]; dup {
				return false
			}
			if names[c.Name] {
				return false
			}
			names[c.Name] = true
			images[c.Name] = c.Image
		}
		existing := make(map[string]bool, len(pair[0]))
		for _, c := range pair[0] {
			existing[c.Name] = true
			image, ok := images[c.Name]
			if !ok {
				return false
			}
			if c.Image == image {
				continue
			}
			// Only verified OCI upgrades can introduce a digest. Leave the
			// original references intact for exact manifest and rollout checks.
			if allowPinnedUpgrade && (strings.Contains(c.Image, "@") || strings.Contains(image, "@")) {
				if !pinnedImageUpgrade(c.Image, image) {
					return false
				}
				if group == 0 {
					sharedPins[image] = true
				}
				continue
			}
			family, current, ok := stableImageVersion(c.Image)
			nextFamily, next, nextOK := stableImageVersion(image)
			if !ok || !nextOK {
				return false
			}
			if family != nextFamily {
				// Only an approved, declared migration of this exact container
				// may change family; versions across families are not compared.
				if m := findImageMigration(migrations, target.Name, c.Name); m != nil && m.From == family && m.To == nextFamily {
					continue
				}
				return false
			}
			for i := range current {
				if next[i] < current[i] {
					return false
				}
				if next[i] > current[i] {
					break
				}
			}
		}
		if allowAdded {
			for _, c := range pair[1] {
				if !existing[c.Name] && !sharedPins[c.Image] {
					if _, _, ok := stableImageVersion(c.Image); !ok {
						return false
					}
				}
			}
		}
	}
	return true
}

// A changed pinned reference must advance within the same image family.
// Never turn a digest into a mutable tag or repoint an existing version.
func pinnedImageUpgrade(from, to string) bool {
	oldTag, oldDigest, pinned := strings.Cut(from, "@")
	newTag, newDigest, _ := strings.Cut(to, "@")
	if (pinned && !appCenterDigest.MatchString(oldDigest)) || !appCenterDigest.MatchString(newDigest) {
		return false
	}
	family, oldVersion, ok := stableImageVersion(oldTag)
	nextFamily, newVersion, nextOK := stableImageVersion(newTag)
	if !ok || !nextOK || family != nextFamily {
		return false
	}
	return slices.Compare(oldVersion[:], newVersion[:]) < 0
}

func stableImageVersion(image string) (string, [3]uint64, bool) {
	var version [3]uint64
	i := strings.LastIndex(image, ":")
	if i <= strings.LastIndex(image, "/") || strings.Contains(image, "@") {
		return "", version, false
	}
	tag, prefix := image[i+1:], ""
	if j := strings.LastIndex(tag, "-v"); j >= 0 {
		prefix, tag = tag[:j+2], tag[j+2:]
	} else if j := strings.LastIndex(tag, "-"); j > 0 && versionPattern.MatchString(tag[j+1:]) {
		prefix, tag = tag[:j+1], tag[j+1:]
	} else if strings.HasPrefix(tag, "v") {
		prefix, tag = "v", tag[1:]
	}
	if !versionPattern.MatchString(tag) {
		return "", version, false
	}
	for n, part := range strings.Split(tag, ".") {
		value, err := strconv.ParseUint(part, 10, 64)
		if err != nil || len(part) > 1 && part[0] == '0' {
			return "", version, false
		}
		version[n] = value
	}
	return image[:i+1] + prefix, version, true
}

func appCenterServiceMatches(t Target, wanted, live *corev1.Service, action, operation, station, org string) bool {
	return (live.DeletionTimestamp == nil || action == "delete") && ownedWorkload(live.Annotations, t, station, org) &&
		serviceCompatible(t, wanted, live) && (action != "install" || live.Annotations[appCenterOperationKey] == operation)
}

func (k *Kubernetes) CheckAppCenter(ctx context.Context, t Target, action, operation, station, org string, first bool) error {
	conflict := status.Error(codes.FailedPrecondition, "Protected workload identity or ownership changed")
	if !t.AppCenter || (t.InstallationID == "" && !(first && action == "install")) || t.Deployment == nil ||
		(action != "install" && action != "upgrade" && action != "start" && action != "stop" && action != "restart" && action != "delete") ||
		((action == "upgrade" || action == "start" || action == "stop" || action == "restart" || (action == "delete" && !t.AbsentDelete)) && t.ExpectedUID == "") ||
		(t.AbsentDelete && (action != "delete" || t.ExpectedUID != "")) {
		return conflict
	}
	if t.RecoveryBaselineID != "" {
		recovery, ok := k.Charts.(interface {
			CheckRecovery(context.Context, Target, string, string, string) error
		})
		if !ok || (action != "upgrade" && !(action == "install" && t.AdoptExisting)) {
			return conflict
		}
		if t.AdoptExisting {
			if err := k.checkAdoptionPods(ctx, t); err != nil {
				return err
			}
		}
		if err := recovery.CheckRecovery(ctx, t, operation, station, org); err != nil {
			return status.Error(codes.FailedPrecondition, err.Error())
		}
		return nil
	}
	live, err := k.Client.AppsV1().Deployments(t.Deployment.Namespace).Get(ctx, t.Deployment.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if action != "install" && !(action == "delete" && (!first || t.AbsentDelete)) {
			return conflict
		}
	} else if err != nil {
		return status.Error(codes.Unavailable, "Protected workload observation unavailable")
	} else if (first && action == "install") || (action == "delete" && t.AbsentDelete) || (first && action == "delete" && live.DeletionTimestamp != nil) || !appCenterWorkloadMatches(t, live, action, operation, station, org) {
		return conflict
	}
	for _, sub := range t.SubordinateDeployments {
		subLive, err := k.Client.AppsV1().Deployments(sub.Namespace).Get(ctx, sub.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			if action != "install" && action != "upgrade" && !(action == "delete" && (!first || t.AbsentDelete)) {
				return conflict
			}
			continue
		}
		if err != nil {
			return status.Error(codes.Unavailable, "Protected workload observation unavailable")
		}
		if (first && action == "install") || (first && action == "delete" && !t.AbsentDelete && subLive.DeletionTimestamp != nil) || !appCenterSubordinateMatches(t, sub, subLive, action, operation, station, org) {
			return conflict
		}
	}
	for _, wanted := range t.Services {
		live, err := k.Client.CoreV1().Services(wanted.Namespace).Get(ctx, wanted.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return status.Error(codes.Unavailable, "Protected Service observation unavailable")
		}
		if (first && action == "install") || (first && action == "delete" && live.DeletionTimestamp != nil) || !appCenterServiceMatches(t, wanted, live, action, operation, station, org) {
			return conflict
		}
	}
	return nil
}

func (k *Kubernetes) checkAdoptionPods(ctx context.Context, t Target) error {
	selector, err := metav1.LabelSelectorAsSelector(t.Deployment.Spec.Selector)
	if err != nil || selector.Empty() {
		return status.Error(codes.FailedPrecondition, "Adoption workload selector unavailable")
	}
	pods, err := k.Client.CoreV1().Pods(t.Deployment.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String(), Limit: 100})
	if err != nil {
		return status.Error(codes.Unavailable, "Adoption Pod observation unavailable")
	}
	if pods.Continue != "" {
		return status.Error(codes.FailedPrecondition, "Adoption Pod inventory exceeds limit")
	}
	for _, pod := range pods.Items {
		if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
			return status.Error(codes.Aborted, "Adoption workload still has active Pods")
		}
	}
	return nil
}
