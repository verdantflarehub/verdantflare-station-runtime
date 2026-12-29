package executor

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/instances"
	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/postrender"
	"helm.sh/helm/v3/pkg/release"
	"helm.sh/helm/v3/pkg/storage/driver"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metameta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/cli-runtime/pkg/genericclioptions"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/yaml"
)

// ChartLifecycle is deliberately separate from the legacy Deployment driver.
// An OCI operation must never fall back to creating only part of its Chart.
type ChartLifecycle interface {
	Ensure(context.Context, Target, string, string, string, string) (bool, error)
	Uninstall(context.Context, Target, string, string) (bool, error)
}

type HelmLifecycle struct {
	blender atomic.Pointer[instances.Service]
	Getter  genericclioptions.RESTClientGetter
	// Client mints and revokes per-App GPU scheduler caller Secrets.
	Client kubernetes.Interface
	// activityProbe overrides the channel upgrade gate transport in tests.
	activityProbe *channelActivityProbe
}

// channelProbe returns the channel transport with a live readiness lookup.
func (h *HelmLifecycle) channelProbe() channelActivityProbe {
	probe := defaultChannelActivityProbe()
	if h.activityProbe != nil {
		probe = *h.activityProbe
	}
	if probe.Ready == nil && h.Getter != nil {
		probe.Ready = func(ctx context.Context, namespace, name string) (int32, error) {
			config, err := h.Getter.ToRESTConfig()
			if err != nil {
				return 0, err
			}
			client, err := kubernetes.NewForConfig(config)
			if err != nil {
				return 0, err
			}
			d, err := client.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return 0, err
			}
			return d.Status.ReadyReplicas, nil
		}
	}
	return probe
}

const helmPendingGrace = 6 * time.Minute

func (h *HelmLifecycle) configuration(namespace string) (*action.Configuration, error) {
	if h == nil || h.Getter == nil {
		return nil, errors.New("Helm execution is unavailable")
	}
	cfg := new(action.Configuration)
	if err := cfg.Init(h.Getter, namespace, "secret", func(string, ...interface{}) {}); err != nil {
		return nil, err
	}
	return cfg, nil
}

func chartValues(t Target, station, org string) map[string]interface{} {
	values := map[string]interface{}{
		"appId":        t.AppID,
		"appVersion":   t.Version,
		"namespace":    t.Deployment.Namespace,
		"workloadName": t.Deployment.Name,
		"station": map[string]interface{}{
			"stationId":      station,
			"organizationId": org,
			"installationId": t.InstallationID,
			"templateHash":   hex.EncodeToString(t.Hash[:]),
			"packageDigest":  t.OCIChart.PackageDigest,
		},
	}
	applyVideoBridgeSite(t, station, org, values)
	applyMusicHandoffSite(t, station, org, values)
	applyBudgetSite(t, station, org, values)
	applyMuseAccountSite(t, station, org, values)
	applyImagePhotoSite(t, station, org, values)
	return values
}

// Keep only explicit site configuration that the previous release can prove
// has the same default in the target Chart. "analysis" carries the site-created
// certificate and token Secrets that open a channel's World analysis listener. Version and identity values always
// come from the verified target rather than an earlier release.
func preserveUpgradeSiteValues(current *release.Release, next *chart.Chart, values map[string]interface{}) error {
	return preserveUpgradeSiteValuesWithRender(current, next, values, nil)
}

// Drop conflicting overrides only when the exact verified package renders the
// same complete manifest with all such overrides and with none of them. Check
// the group together: individually redundant overrides can interact in Helm.
func preserveUpgradeSiteValuesWithRender(current *release.Release, next *chart.Chart, values map[string]interface{}, render func(map[string]interface{}) (string, error)) error {
	if current == nil || current.Config == nil {
		return nil
	}
	conflicts := map[string]interface{}{}
	firstConflict := ""
	for _, key := range []string{"replicas", "services", "channelDiscovery", "gpuTask", "runtime", "storage", "persistence", "pvcs", "analysis"} {
		override, exists := current.Config[key]
		if !exists {
			continue
		}
		if current.Chart == nil || next == nil {
			return fmt.Errorf("cannot verify existing %s environment values", key)
		}
		oldDefault, oldExists := current.Chart.Values[key]
		newDefault, newExists := next.Values[key]
		// A previously explicit value may have become the target default.
		// Dropping that redundant override uses only the verified target and
		// avoids treating a newly packaged default as an unresolved site change.
		if newExists && reflect.DeepEqual(override, newDefault) {
			continue
		}
		if !oldExists || !newExists || !reflect.DeepEqual(oldDefault, newDefault) {
			if render == nil {
				return fmt.Errorf("Chart default for %s changed; review environment values before upgrade", key)
			}
			conflicts[key] = override
			if firstConflict == "" {
				firstConflict = key
			}
			continue
		}
		encoded, err := json.Marshal(override)
		if err != nil {
			return fmt.Errorf("copy %s environment values: %w", key, err)
		}
		var copied interface{}
		if err := json.Unmarshal(encoded, &copied); err != nil {
			return fmt.Errorf("copy %s environment values: %w", key, err)
		}
		values[key] = copied
	}
	if len(conflicts) > 0 {
		encoded, err := json.Marshal(values)
		if err != nil {
			return err
		}
		var withOverrides map[string]interface{}
		if err := json.Unmarshal(encoded, &withOverrides); err != nil {
			return err
		}
		for key, value := range conflicts {
			withOverrides[key] = value
		}
		base, err := render(values)
		if err != nil {
			return fmt.Errorf("verify target environment defaults: %w", err)
		}
		overridden, err := render(withOverrides)
		if err != nil {
			return fmt.Errorf("verify existing environment overrides: %w", err)
		}
		if base != overridden {
			return fmt.Errorf("Chart default for %s changed; review environment values before upgrade", firstConflict)
		}
	}
	return nil
}

// A local Helm render checks the exact downloaded package, including .Files,
// before any API mutation. The manifest also provides a bounded migration
// inventory for installations previously recorded by a synthetic Helm Secret.
func renderChart(t Target, vals map[string]interface{}, operation string) (string, error) {
	chart, err := loader.LoadArchive(bytes.NewReader(t.OCIChart.Package))
	if err != nil {
		return "", err
	}
	if chart.Metadata == nil || chart.Metadata.Name != t.AppID || chart.Metadata.Version != t.OCIChart.ChartVersion {
		return "", errors.New("verified Chart identity changed")
	}
	if _, err := operatorTemplates(chart); err != nil {
		return "", err
	}
	install := action.NewInstall(new(action.Configuration))
	install.ClientOnly = true
	install.DryRun = true
	install.DisableHooks = true
	install.ReleaseName = t.AppID
	install.Namespace = t.Deployment.Namespace
	install.PostRenderer = &stationPostRenderer{target: t, station: vals["station"].(map[string]interface{}), operation: operation}
	rel, err := install.Run(chart, vals)
	if err != nil {
		return "", err
	}
	// Helm keeps hooks outside rel.Manifest and does not pass them through the
	// post-renderer. Reject the package rather than silently ignoring resources
	// that would bypass the installation namespace and ownership checks.
	if len(rel.Hooks) != 0 {
		return "", errors.New("Chart contains unsupported Helm hooks")
	}
	if err := checkChartManifest(t, rel.Manifest, vals); err != nil {
		return "", err
	}
	return rel.Manifest, nil
}

func checkChartManifest(t Target, manifest string, vals map[string]interface{}) error {
	if museParticipant(t.AppID) && (t.museDomains.original != (vals[museImageOriginal] == true) || t.museDomains.createImage != (vals[museImageCreation] == true) || t.museDomains.createVideo != (vals[museVideoCreation] == true)) {
		return errors.New("Muse creation differs from fixed target")
	}
	if museParticipant(t.AppID) && (t.museDomains.image != (vals[museImageCollection] == true) || t.museDomains.video != (vals[museVideoCollection] == true)) {
		return errors.New("Muse collection differs from fixed target")
	}
	if museParticipant(t.AppID) && (t.museTransport != (vals[museTransportFlag] == true) || t.museTransport && vals[museAccountFlag] != true) {
		return errors.New("Muse transport differs from fixed target")
	}
	serviceFound := false
	decoder := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(manifest), 4096)
	found := false
	var deployments []*appsv1.Deployment
	allowedKinds := map[string]bool{"Deployment": true, "ServiceAccount": true, "Service": true, "ConfigMap": true, "NetworkPolicy": true, "PersistentVolumeClaim": true}
	for {
		var raw map[string]interface{}
		if err := decoder.Decode(&raw); err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		if len(raw) == 0 {
			continue
		}
		meta, _ := raw["metadata"].(map[string]interface{})
		name, _ := meta["name"].(string)
		namespace, _ := meta["namespace"].(string)
		kind, _ := raw["kind"].(string)
		if !allowedKinds[kind] || name == "" {
			return fmt.Errorf("Chart contains unsupported resource kind %s", kind)
		}
		if namespace != t.Deployment.Namespace {
			return fmt.Errorf("Chart resource %s is outside the installation namespace", name)
		}
		if kind == "ServiceAccount" && raw["apiVersion"] != "v1" {
			return errors.New("invalid ServiceAccount apiVersion")
		}
		if t.museTransport && kind == "Service" {
			var svc corev1.Service
			encoded, err := json.Marshal(raw)
			if err != nil || json.Unmarshal(encoded, &svc) != nil || serviceFound || len(t.Services) != 1 || !serviceCompatible(t, t.Services[0], &svc) || !validMuseService(t.AppID, &svc) || !reflect.DeepEqual(svc.Spec.Selector, t.Services[0].Spec.Selector) {
				return errors.New("Muse service differs from fixed target")
			}
			serviceFound = true
		}
		if kind != "Deployment" {
			continue
		}
		var rendered appsv1.Deployment
		encoded, err := json.Marshal(raw)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(encoded, &rendered); err != nil {
			return err
		}
		if rendered.APIVersion != "apps/v1" {
			return errors.New("invalid Deployment apiVersion")
		}
		deployments = append(deployments, &rendered)
		if name == t.Deployment.Name {
			found = true
			if !sameImages(&rendered, t.Deployment) {
				return errors.New("Chart workload image differs from the fixed execution target")
			}
		}
		stationValues := vals["station"].(map[string]interface{})
		for key, value := range map[string]interface{}{
			ownerKey: stationValues["stationId"], orgKey: stationValues["organizationId"],
			installationKey: stationValues["installationId"], hashKey: stationValues["templateHash"],
		} {
			if rendered.Annotations[key] != value {
				return fmt.Errorf("Chart workload lacks bound %s", key)
			}
		}
	}
	primary, err := chartPrimary(deployments)
	if err != nil {
		return err
	}
	if primary.Name != t.Deployment.Name {
		return errors.New("Chart primary differs from bound Deployment")
	}
	if len(deployments) > 1 || primary.Labels[appCenterServiceLabel] == "true" {
		for _, d := range deployments {
			if err := checkOperatorDeployment(d); err != nil {
				return err
			}
		}
	}
	if !found {
		return errors.New("Chart does not render the bound Deployment")
	}
	if t.museTransport && !serviceFound {
		return errors.New("missing Muse transport service")
	}
	return checkPVCRetention(manifest)
}

func (h *HelmLifecycle) Ensure(ctx context.Context, t Target, actionName, operation, station, org string) (bool, error) {
	if t.OCIChart == nil || len(t.OCIChart.Package) == 0 || t.InstallationID == "" {
		return false, errors.New("verified Chart and installation identity are required")
	}
	vals := chartValues(t, station, org)
	chart, err := loader.LoadArchive(bytes.NewReader(t.OCIChart.Package))
	if err != nil {
		return false, err
	}
	cfg, err := h.configuration(t.Deployment.Namespace)
	if err != nil {
		return false, err
	}
	current, err := cfg.Releases.Last(t.AppID)
	if errors.Is(err, driver.ErrReleaseNotFound) {
		if actionName != "install" || t.AdoptExisting {
			return false, errors.New("Helm release is absent during upgrade")
		}
		manifest, err := renderChart(t, vals, operation)
		if err != nil {
			return false, err
		}
		if err := ensureGPUCaller(ctx, h.Client, t, manifest); err != nil {
			return false, err
		}
		install := action.NewInstall(cfg)
		install.ReleaseName = t.AppID
		install.Namespace = t.Deployment.Namespace
		install.DisableHooks = true
		install.PostRenderer = &stationPostRenderer{target: t, station: vals["station"].(map[string]interface{}), operation: operation}
		_, err = install.RunWithContext(ctx, chart, vals)
		return err == nil, err
	}
	if err != nil {
		return false, err
	}
	if t.RecoveryBaselineID != "" {
		if actionName != "upgrade" && !(actionName == "install" && t.AdoptExisting) {
			return false, errors.New("recovery supports only OCI upgrade")
		}
		if current != nil {
			if err := checkMuseAccountUpgrade(t.AppID, current.Config, vals); err != nil {
				return false, err
			}
		}
		return h.ensureRecovery(ctx, cfg, current, t, operation, station, org)
	}
	if current.Info != nil && current.Info.Status.IsPending() {
		if releaseBoundToInstallation(current, t, station, org) && releasePackageDigest(current) == t.OCIChart.PackageDigest && current.Manifest != "" &&
			current.Namespace == t.Deployment.Namespace && freshHelmTransition(current.Info.LastDeployed.Time) {
			return true, nil
		}
		return false, fmt.Errorf("Helm release %s is stuck in %s; inspect the release before retrying", t.AppID, current.Info.Status)
	}
	if err := requireDeployedRelease(current, t.Deployment.Namespace); err != nil {
		return false, err
	}
	if current.Manifest != "" && !releaseBoundToInstallation(current, t, station, org) {
		return false, errors.New("Helm release installation identity differs")
	}
	if t.ImageUpgrade != nil {
		if previous := imageUpgradeHelmValues(current); previous != nil {
			vals["station"].(map[string]interface{})["imageUpgradeAdmission"] = previous
		}
	}
	if actionName == "upgrade" {
		if err := checkMusicHandoffUpgrade(t.AppID, current.Config, vals); err != nil {
			return false, err
		}
		if err := checkMuseAccountUpgrade(t.AppID, current.Config, vals); err != nil {
			return false, err
		}
		if err := checkBudgetUpgrade(t.AppID, current.Config, vals); err != nil {
			return false, err
		}
		if err := checkImagePhotoUpgrade(t.AppID, current.Config, vals); err != nil {
			return false, err
		}
		if err := checkVideoBridgeUpgrade(t.AppID, current.Config, vals); err != nil {
			return false, err
		}
		if err := preserveUpgradeSiteValuesWithRender(current, chart, vals, func(v map[string]interface{}) (string, error) { return renderChart(t, v, operation) }); err != nil {
			return false, err
		}
	}
	manifest, err := renderChart(t, vals, operation)
	if err != nil {
		return false, err
	}
	if err := ensureGPUCaller(ctx, h.Client, t, manifest); err != nil {
		return false, err
	}
	if current.Manifest != "" {
		// Jimeng's Deployment is still at the recorded image. Compare the
		// metadata against the original release, outside image reconciliation.
		var compareConfig func(runtime.Object, runtime.Object) runtime.Object
		if actionName == "upgrade" && t.AppID == "jimeng" && t.OCIChart.PackageDigest == jimengDestination {
			compareConfig = func(expected, live runtime.Object) runtime.Object {
				return jimengComparison(current, t, station, org, t.OCIChart.PackageDigest, expected, live)
			}
		}
		present, err := releaseResourcesForUpgrade(cfg, current, nil, nil, compareConfig)
		if err != nil && actionName == "upgrade" && !sameReleaseTarget(current, t.OCIChart.PackageDigest, vals) {
			// A verified release may reconcile an image that was deployed early.
			// All other controlled resources and fields must still match.
			var target *appsv1.Deployment
			target, err = renderedChartDeployment(manifest, t.Deployment.Name, t.Deployment.Namespace)
			if err == nil {
				present, err = releaseResourcesForUpgrade(cfg, current, target, func(live runtime.Object) bool {
					if t.AppID == "blender" {
						return blenderOriginal(current, t, station, org, t.OCIChart.PackageDigest, h3Observed(live))
					}
					if t.AppID == "photocraft" {
						return pcDeployment(target, pcRepository+"-control-v0.2.13", pcRepository+"-v0.2.13") && pcOriginal(cfg, current, t, station, org, t.OCIChart.PackageDigest, h3Observed(live))
					}
					return h3Controller(target, "0.1.21") && h3Original(current, t, station, org, t.OCIChart.PackageDigest, h3Observed(live))
				}, nil)
			}
		}
		if err != nil {
			return false, err
		}
		if sameReleaseTarget(current, t.OCIChart.PackageDigest, vals) && present {
			if t.update != nil {
				t.update.sameRelease = true
			}
			return false, nil
		}
	}
	if actionName == "install" && current.Manifest != "" && releasePackageDigest(current) != t.OCIChart.PackageDigest {
		return false, errors.New("existing Helm release has a different package")
	}
	if actionName == "install" && current.Manifest != "" && !reflect.DeepEqual(current.Config, vals) {
		return false, errors.New("existing Helm release has different installation values")
	}
	// A force upgrade skips this refusal; it only closes admission before Helm.
	if actionName == "upgrade" && current.Manifest != "" && !t.ForceUpgrade && t.update == nil {
		if err := checkChannelActivity(ctx, current, t.AppID, t.Deployment.Namespace, t.Deployment.Name, h.channelProbe()); err != nil {
			return false, err
		}
	}
	if actionName == "upgrade" && t.AppID == "image-mcp" {
		if err := checkImageUpgradeTaskStore(t, current.Manifest, manifest); err != nil {
			return false, err
		}
		if t.update == nil {
			err := imageUpgradeAdmission(ctx, t.Deployment.Namespace, t.ImageUpgrade.operation, "drain", defaultChannelActivityProbe())
			if t.ForceUpgrade && err != nil && ctx.Err() == nil {
				// Force mode closes admission once and replaces the release without
				// waiting for queued, running or unconfirmed tasks to drain.
				slog.Warn("force_upgrade_image_drain_skipped", "operation_id", t.ImageUpgrade.operation, "error", err.Error())
				err = nil
			}
			if err != nil {
				return false, err
			}
		}
		vals["station"].(map[string]interface{})["imageUpgradeAdmission"] = t.ImageUpgrade.helmValues()
	}
	upgrade := action.NewUpgrade(cfg)
	upgrade.Namespace = t.Deployment.Namespace
	upgrade.DisableHooks = true
	upgrade.PostRenderer = &stationPostRenderer{target: t, station: vals["station"].(map[string]interface{}), operation: operation}
	if current.Manifest == "" {
		if err := verifyLegacyAdoption(ctx, cfg, manifest, t, station, org); err != nil {
			return false, err
		}
		upgrade.TakeOwnership = true
	}
	run := func() error {
		if t.AppID == "blender" && t.OCIChart.PackageDigest == blenderTo && current.Version == 12 && releasePackageDigest(current) == blenderFrom && blenderIdentity(station, org, t.InstallationID, t.ExpectedUID) {
			if err := h.checkBlender(ctx, current, t, station, org); err != nil {
				return err
			}
		}
		_, err := upgrade.RunWithContext(ctx, t.AppID, chart, vals)
		return err
	}
	if t.update != nil {
		err = runUpdate(ctx, current, t, t.forceOperationID, h.channelProbe(), run)
	} else if actionName == "upgrade" && t.ForceUpgrade {
		err = runForceUpgrade(ctx, current, t, t.forceOperationID, h.forceHandoverEnv(), run)
	} else {
		err = run()
	}
	return err == nil, err
}

func releasePackageDigest(rel *release.Release) string {
	if rel == nil || rel.Config == nil {
		return ""
	}
	station, _ := rel.Config["station"].(map[string]interface{})
	digest, _ := station["packageDigest"].(string)
	return digest
}

func sameReleaseTarget(rel *release.Release, digest string, values map[string]interface{}) bool {
	return releasePackageDigest(rel) == digest && reflect.DeepEqual(rel.Config, values)
}

func requireDeployedRelease(rel *release.Release, namespace string) error {
	if rel == nil || rel.Namespace != namespace || rel.Info == nil {
		return errors.New("Helm release is not in the bound namespace")
	}
	if rel.Info.Status != release.StatusDeployed {
		return fmt.Errorf("Helm release %s is %s; inspect the release before retrying", rel.Name, rel.Info.Status)
	}
	return nil
}

func freshHelmTransition(started time.Time) bool {
	age := time.Since(started)
	return !started.IsZero() && age >= -10*time.Second && age < helmPendingGrace
}

func releaseBoundToInstallation(rel *release.Release, t Target, station, org string) bool {
	if rel == nil || rel.Config == nil {
		return false
	}
	bound, _ := rel.Config["station"].(map[string]interface{})
	return bound["stationId"] == station && bound["organizationId"] == org && bound["installationId"] == t.InstallationID
}

func releaseResourcesPresent(cfg *action.Configuration, rel *release.Release) (bool, error) {
	return releaseResourcesPresentWithTarget(cfg, rel, nil)
}

func releaseResourcesPresentWithTarget(cfg *action.Configuration, rel *release.Release, target *appsv1.Deployment) (bool, error) {
	return releaseResourcesForUpgrade(cfg, rel, target, nil, nil)
}
func releaseResourcesForUpgrade(cfg *action.Configuration, rel *release.Release, target *appsv1.Deployment, legacy func(runtime.Object) bool, compareConfig func(runtime.Object, runtime.Object) runtime.Object) (bool, error) {
	if rel == nil || rel.Name == "" || rel.Namespace == "" {
		return false, errors.New("Helm release identity is incomplete")
	}
	resources, err := cfg.KubeClient.Build(strings.NewReader(rel.Manifest), false)
	if err != nil {
		return false, err
	}
	allAtChartReplicas := true
	for _, info := range resources {
		if info.Object == nil {
			return false, errors.New("Helm manifest resource is empty")
		}
		expected := info.Object.DeepCopyObject()
		if err := info.Get(); apierrors.IsNotFound(err) {
			return false, nil
		} else if err != nil {
			return false, err
		}
		kind := info.Mapping.GroupVersionKind.Kind
		observedObject := info.Object
		if target != nil && kind == "Deployment" && info.Name == target.Name && info.Namespace == target.Namespace {
			if legacy != nil && legacy(info.Object) {
				// Compare the complete original manifest against a copy with just the recorded image restored.
				if rel.Name == "blender" {
					observedObject, err = blenderRecordedCopy(info.Object)
				} else if rel.Name == "photocraft" {
					observedObject, err = pcRecordedCopy(info.Object)
				} else {
					observedObject, err = h3RecordedCopy(info.Object)
				}
			} else {
				expected, err = reconciledDeploymentExpectation(expected, info.Object, target)
			}
			if err != nil {
				return false, err
			}
		}
		if kind == "Deployment" {
			adjusted, exactReplicas, repErr := alignLifecycleDeploymentReplicas(expected, info.Object)
			if repErr != nil {
				return false, fmt.Errorf("Helm resource %s/%s has controlled field drift", kind, info.Name)
			}
			expected = adjusted
			if !exactReplicas {
				allAtChartReplicas = false
			}
		}
		if kind == "ConfigMap" && compareConfig != nil {
			observedObject = compareConfig(expected, observedObject)
		}
		matches, err := releaseResourceMatches(expected, observedObject, rel, kind)
		if err != nil {
			return false, err
		}
		if !matches {
			return false, fmt.Errorf("Helm resource %s/%s has controlled field drift", kind, info.Name)
		}
	}
	return allAtChartReplicas, nil
}

func alignLifecycleDeploymentReplicas(expected, live runtime.Object) (runtime.Object, bool, error) {
	want, err := runtime.DefaultUnstructuredConverter.ToUnstructured(expected)
	if err != nil {
		return nil, false, err
	}
	have, err := runtime.DefaultUnstructuredConverter.ToUnstructured(live)
	if err != nil {
		return nil, false, err
	}
	wantReplicas, wantFound, _ := unstructured.NestedInt64(want, "spec", "replicas")
	haveReplicas, haveFound, _ := unstructured.NestedInt64(have, "spec", "replicas")
	if !wantFound {
		if !haveFound || haveReplicas == 1 {
			return expected, true, nil
		}
		if haveReplicas == 0 {
			return expected, false, nil
		}
		return nil, false, errors.New("installed replicas differ from lifecycle states")
	}
	if !haveFound {
		return nil, false, errors.New("missing live Deployment replicas")
	}
	if haveReplicas == wantReplicas {
		return expected, true, nil
	}
	wantLabels, _, _ := unstructured.NestedStringMap(want, "metadata", "labels")
	wantAnns, _, _ := unstructured.NestedStringMap(want, "metadata", "annotations")
	isSub := wantLabels[appCenterServiceLabel] == "false" ||
		(wantLabels[appCenterServiceLabel] != "true" && wantAnns[appCenterServiceLabel] == "false")
	// A stopped RefVSR upgrade recorded zero even for the resident control service.
	restoredControl := refVSRResident(&unstructured.Unstructured{Object: want}, "video-refvsr", "true")
	allowed := haveReplicas == 0 || ((isSub || restoredControl) && wantReplicas == 0 && haveReplicas == 1)
	if !allowed {
		return nil, false, errors.New("installed replicas differ from lifecycle states")
	}
	if err := unstructured.SetNestedField(want, haveReplicas, "spec", "replicas"); err != nil {
		return nil, false, err
	}
	return &unstructured.Unstructured{Object: want}, false, nil
}

func reconciledDeploymentExpectation(expected, live runtime.Object, target *appsv1.Deployment) (runtime.Object, error) {
	want, err := runtime.DefaultUnstructuredConverter.ToUnstructured(expected)
	if err != nil {
		return nil, err
	}
	have, err := runtime.DefaultUnstructuredConverter.ToUnstructured(live)
	if err != nil {
		return nil, err
	}
	var observed appsv1.Deployment
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(have, &observed); err != nil {
		return nil, err
	}
	if !sameImages(&observed, target) {
		return nil, errors.New("live images differ from the verified reconciliation target")
	}
	for field, containers := range map[string][]corev1.Container{"containers": target.Spec.Template.Spec.Containers, "initContainers": target.Spec.Template.Spec.InitContainers} {
		path := []string{"spec", "template", "spec", field}
		items, _, err := unstructured.NestedSlice(want, path...)
		if err != nil || len(items) != len(containers) {
			return nil, errors.New("reconciliation container identity changed")
		}
		images := map[string]string{}
		for _, c := range containers {
			images[c.Name] = c.Image
		}
		for _, item := range items {
			container, ok := item.(map[string]interface{})
			if !ok {
				return nil, errors.New("invalid reconciliation container")
			}
			name, _ := container["name"].(string)
			image, exists := images[name]
			if !exists {
				return nil, errors.New("reconciliation container identity changed")
			}
			container["image"] = image
		}
		if len(items) > 0 {
			if err := unstructured.SetNestedSlice(want, items, path...); err != nil {
				return nil, err
			}
		}
	}
	oldLabel, _, _ := unstructured.NestedString(want, "metadata", "labels", "app.kubernetes.io/version")
	if oldLabel != "" {
		if observed.Labels["app.kubernetes.io/version"] != oldLabel && observed.Labels["app.kubernetes.io/version"] != target.Labels["app.kubernetes.io/version"] {
			return nil, errors.New("reconciliation version label changed")
		}
		if err := unstructured.SetNestedField(want, observed.Labels["app.kubernetes.io/version"], "metadata", "labels", "app.kubernetes.io/version"); err != nil {
			return nil, err
		}
	}
	return &unstructured.Unstructured{Object: want}, nil
}

// Resolve builds the execution target from a historical template, whose labels
// can lag the image. Reconciliation metadata must come from the verified render.
func renderedChartDeployment(manifest, name, namespace string) (*appsv1.Deployment, error) {
	decoder := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(manifest), 4096)
	for {
		var raw map[string]interface{}
		if err := decoder.Decode(&raw); err != nil {
			if err == io.EOF {
				return nil, errors.New("rendered application Deployment is absent")
			}
			return nil, err
		}
		if raw["kind"] != "Deployment" {
			continue
		}
		var deployment appsv1.Deployment
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &deployment); err != nil {
			return nil, err
		}
		if deployment.Name == name && deployment.Namespace == namespace {
			return &deployment, nil
		}
	}
}

func releaseResourceMatches(expected, live runtime.Object, rel *release.Release, kind string) (bool, error) {
	want, err := runtime.DefaultUnstructuredConverter.ToUnstructured(expected)
	if err != nil {
		return false, err
	}
	have, err := runtime.DefaultUnstructuredConverter.ToUnstructured(live)
	if err != nil {
		return false, err
	}
	wantMeta, _ := want["metadata"].(map[string]interface{})
	haveMeta, _ := have["metadata"].(map[string]interface{})
	annotations, _ := haveMeta["annotations"].(map[string]interface{})
	labels, _ := haveMeta["labels"].(map[string]interface{})
	if annotations["meta.helm.sh/release-name"] != rel.Name || annotations["meta.helm.sh/release-namespace"] != rel.Namespace || labels["app.kubernetes.io/managed-by"] != "Helm" {
		return false, errors.New("Helm resource ownership differs from release")
	}
	for _, field := range []string{"labels", "annotations"} {
		if specified, ok := wantMeta[field]; ok && !specifiedFieldsEqual(specified, haveMeta[field]) {
			return false, nil
		}
	}
	switch kind {
	case "ServiceAccount":
		for _, field := range []string{"automountServiceAccountToken", "imagePullSecrets", "secrets"} {
			if specified, ok := want[field]; ok && !specifiedFieldsEqual(specified, have[field]) {
				return false, nil
			}
		}
		return true, nil
	case "NetworkPolicy":
		return networkPolicySpecsEqual(want["spec"], have["spec"]), nil
	case "Deployment", "Service":
		return specifiedFieldsEqual(want["spec"], have["spec"]), nil
	case "ConfigMap":
		for _, field := range []string{"data", "binaryData", "immutable"} {
			if specified, ok := want[field]; ok && !specifiedFieldsEqual(specified, have[field]) {
				return false, nil
			}
		}
		return true, nil
	case "PersistentVolumeClaim":
		return annotations["helm.sh/resource-policy"] == "keep", nil
	default:
		return false, errors.New("Helm resource kind is unsupported during drift check")
	}
}

// API serialization omits empty policy rule lists. They are equivalent only
// for an explicitly declared direction; compare every other field and every
// nonempty rule exactly, rather than accepting extra network permissions.
func networkPolicySpecsEqual(want, have interface{}) bool {
	normalize := func(value interface{}) map[string]interface{} {
		spec, ok := value.(map[string]interface{})
		if !ok {
			return nil
		}
		copy := make(map[string]interface{}, len(spec))
		for k, v := range spec {
			copy[k] = v
		}
		types, _ := spec["policyTypes"].([]interface{})
		for _, direction := range types {
			key := ""
			if direction == "Ingress" {
				key = "ingress"
			}
			if direction == "Egress" {
				key = "egress"
			}
			if key == "" {
				continue
			}
			if rules, ok := spec[key].([]interface{}); ok && len(rules) == 0 {
				delete(copy, key)
			}
			if spec[key] == nil {
				delete(copy, key)
			}
		}
		return copy
	}
	w, h := normalize(want), normalize(have)
	return w != nil && h != nil && reflect.DeepEqual(w, h)
}

func specifiedFieldsEqual(want, have interface{}) bool {
	switch expected := want.(type) {
	case map[string]interface{}:
		actual, ok := have.(map[string]interface{})
		if !ok {
			return false
		}
		for key, value := range expected {
			if !specifiedFieldsEqual(value, actual[key]) {
				return false
			}
		}
		return true
	case []interface{}:
		actual, ok := have.([]interface{})
		if !ok {
			return false
		}
		for i, value := range expected {
			match := -1
			if keyed, ok := value.(map[string]interface{}); ok {
				if keys := listItemKeys(keyed); len(keys) > 0 {
					for j, candidate := range actual {
						item, _ := candidate.(map[string]interface{})
						if listItemKeysMatch(keys, keyed, item) {
							match = j
							break
						}
					}
				}
			}
			if match < 0 {
				if i >= len(actual) {
					return false
				}
				match = i
			}
			if !specifiedFieldsEqual(value, actual[match]) {
				return false
			}
		}
		return true
	case string:
		// The API server omits empty-string fields (e.g. EnvVar.value: ""),
		// so an absent live value matches a specified empty string.
		if expected == "" && have == nil {
			return true
		}
		return reflect.DeepEqual(want, have)
	default:
		return reflect.DeepEqual(want, have)
	}
}

// listItemKeys returns the identity keys used to pair a specified list element
// with its live counterpart, following Kubernetes list-map semantics:
// volumeMounts are keyed by mountPath (several mounts may share one volume
// name), ports by (containerPort, protocol), and other named items by name.
func listItemKeys(item map[string]interface{}) []string {
	if _, ok := item["mountPath"]; ok {
		keys := []string{"mountPath"}
		if _, ok := item["name"]; ok {
			keys = append(keys, "name")
		}
		return keys
	}
	if _, ok := item["containerPort"]; ok {
		keys := []string{"containerPort"}
		if _, ok := item["protocol"]; ok {
			keys = append(keys, "protocol")
		}
		return keys
	}
	if _, ok := item["name"].(string); ok {
		return []string{"name"}
	}
	return nil
}

func listItemKeysMatch(keys []string, want, have map[string]interface{}) bool {
	if have == nil {
		return false
	}
	for _, key := range keys {
		if !reflect.DeepEqual(want[key], have[key]) {
			return false
		}
	}
	return true
}

func verifyLegacyAdoption(ctx context.Context, cfg *action.Configuration, manifest string, t Target, station, org string) error {
	resources, err := cfg.KubeClient.Build(strings.NewReader(manifest), false)
	if err != nil {
		return err
	}
	for _, info := range resources {
		if err := ctx.Err(); err != nil {
			return err
		}
		if info.Namespace != t.Deployment.Namespace || info.Mapping.Scope.Name() != metameta.RESTScopeNameNamespace {
			return errors.New("legacy release contains a resource outside the installation namespace")
		}
		if err := info.Get(); apierrors.IsNotFound(err) {
			continue
		} else if err != nil {
			return err
		}
		accessor, err := metameta.Accessor(info.Object)
		if err != nil {
			return err
		}
		annotations, labels := accessor.GetAnnotations(), accessor.GetLabels()
		if annotations["meta.helm.sh/release-name"] != t.AppID || annotations["meta.helm.sh/release-namespace"] != t.Deployment.Namespace || labels["app.kubernetes.io/managed-by"] != "Helm" {
			return fmt.Errorf("existing Chart resource %s is not owned by this release", info.Name)
		}
		if info.Name == t.Deployment.Name && info.Mapping.GroupVersionKind.Kind == "Deployment" &&
			(annotations[ownerKey] != station || annotations[orgKey] != org || annotations[installationKey] != t.InstallationID) {
			return errors.New("legacy Deployment installation identity differs")
		}
	}
	return nil
}

func (h *HelmLifecycle) RollbackUpgrade(ctx context.Context, t Target, station, org string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if t.OCIChart == nil || !appCenterDigest.MatchString(t.OCIChart.PackageDigest) || t.Deployment == nil || t.InstallationID == "" {
		return errors.New("verified upgrade target is incomplete")
	}
	cfg, err := h.configuration(t.Deployment.Namespace)
	if err != nil {
		return err
	}
	current, err := cfg.Releases.Last(t.AppID)
	if err != nil {
		return err
	}
	if current == nil || current.Namespace != t.Deployment.Namespace || current.Version <= 1 ||
		!releaseBoundToInstallation(current, t, station, org) || releasePackageDigest(current) != t.OCIChart.PackageDigest {
		return nil
	}
	version, err := previousUpgradeRevision(cfg, current.Version, t, station, org)
	if err != nil {
		return err
	}
	rb := action.NewRollback(cfg)
	rb.Version = version
	rb.DisableHooks = true
	rb.Wait = false
	return rb.Run(t.AppID)
}

func previousUpgradeRevision(cfg *action.Configuration, current int, t Target, station, org string) (int, error) {
	for v := current - 1; v >= 1; v-- {
		candidate, getErr := cfg.Releases.Get(t.AppID, v)
		if errors.Is(getErr, driver.ErrReleaseNotFound) {
			continue
		}
		if getErr != nil {
			return 0, getErr
		}
		if candidate == nil || candidate.Info == nil {
			continue
		}
		if candidate.Namespace != t.Deployment.Namespace || candidate.Manifest == "" ||
			!releaseBoundToInstallation(candidate, t, station, org) {
			continue
		}
		digest := releasePackageDigest(candidate)
		if digest == t.OCIChart.PackageDigest {
			continue
		}
		if candidate.Info.Status == release.StatusSuperseded || candidate.Info.Status == release.StatusDeployed {
			// Never silently cross an unidentified package to an older revision.
			if !appCenterDigest.MatchString(digest) {
				return 0, errors.New("previous Helm release has no valid package digest")
			}
			return v, nil
		}
	}
	return 0, errors.New("previous Helm release is not bound to this installation")
}

func (h *HelmLifecycle) Uninstall(ctx context.Context, t Target, station, org string) (bool, error) {
	cfg, err := h.configuration(t.Deployment.Namespace)
	if err != nil {
		return false, err
	}
	current, err := cfg.Releases.Last(t.AppID)
	if errors.Is(err, driver.ErrReleaseNotFound) {
		return false, revokeGPUCaller(ctx, h.Client, t)
	}
	if err != nil {
		return false, err
	}
	if current.Info != nil && current.Info.Status == release.StatusUninstalled {
		return false, revokeGPUCaller(ctx, h.Client, t)
	}
	if current.Info != nil && current.Info.Status == release.StatusUninstalling {
		if current.Namespace == t.Deployment.Namespace && releaseBoundToInstallation(current, t, station, org) &&
			uninstallPackageAllowed(current, t) && freshHelmTransition(current.Info.Deleted.Time) {
			return true, nil
		}
		return false, fmt.Errorf("Helm release %s is stuck uninstalling; inspect the release before retrying", t.AppID)
	}
	if current == nil || current.Namespace != t.Deployment.Namespace || current.Info == nil {
		return false, errors.New("Helm release is not in the bound namespace")
	}
	if current.Info.Status.IsPending() && freshHelmTransition(current.Info.LastDeployed.Time) {
		return false, fmt.Errorf("Helm release %s is %s; inspect the release before retrying", current.Name, current.Info.Status)
	}
	if current.Info.Status != release.StatusDeployed && current.Info.Status != release.StatusFailed && !current.Info.Status.IsPending() {
		return false, fmt.Errorf("Helm release %s is %s; inspect the release before retrying", current.Name, current.Info.Status)
	}
	if current.Manifest == "" {
		// The old executor recorded an empty release while creating the workload
		// directly. Adopt its resources through the verified Chart first, so the
		// next reconcile can uninstall the complete, owned release.
		if _, err := h.Ensure(ctx, t, "install", "", station, org); err != nil {
			return false, err
		}
		return true, nil
	}
	if !releaseBoundToInstallation(current, t, station, org) || !uninstallPackageAllowed(current, t) {
		return false, errors.New("Helm release differs from the bound installation")
	}
	if err := checkPVCRetention(current.Manifest); err != nil {
		return false, err
	}
	uninstall := action.NewUninstall(cfg)
	uninstall.Wait = false
	uninstall.DisableHooks = true
	if _, err = uninstall.Run(t.AppID); err != nil {
		return false, err
	}
	return true, revokeGPUCaller(ctx, h.Client, t)
}

func uninstallPackageAllowed(current *release.Release, t Target) bool {
	if t.OCIChart == nil {
		return false
	}
	pkg := releasePackageDigest(current)
	if pkg == t.OCIChart.PackageDigest {
		return true
	}
	if !appCenterDigest.MatchString(pkg) || t.Deployment == nil {
		return false
	}
	rendered, err := renderedChartDeployment(current.Manifest, t.Deployment.Name, t.Deployment.Namespace)
	if err != nil {
		return false
	}
	return sameImages(rendered, t.Deployment) || ociChartUpgradeImagesAllowed(t.Deployment, rendered)
}

func checkPVCRetention(manifest string) error {
	decoder := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(manifest), 4096)
	for {
		var raw map[string]interface{}
		if err := decoder.Decode(&raw); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if raw["kind"] != "PersistentVolumeClaim" {
			continue
		}
		meta, _ := raw["metadata"].(map[string]interface{})
		annotations, _ := meta["annotations"].(map[string]interface{})
		if annotations["helm.sh/resource-policy"] != "keep" {
			return errors.New("Chart PVC has no Helm keep policy")
		}
	}
}

var _ ChartLifecycle = (*HelmLifecycle)(nil)
var _ postrender.PostRenderer = (*stationPostRenderer)(nil)

type stationPostRenderer struct {
	target           Target
	station          map[string]interface{}
	operation        string
	resourceVersions map[string]string
}

func (p *stationPostRenderer) Run(in *bytes.Buffer) (*bytes.Buffer, error) {
	decoder := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(in.Bytes()), 4096)
	out := new(bytes.Buffer)
	for {
		var raw map[string]interface{}
		if err := decoder.Decode(&raw); err != nil {
			if err == io.EOF {
				return out, nil
			}
			return nil, err
		}
		if len(raw) == 0 {
			continue
		}
		metadata, _ := raw["metadata"].(map[string]interface{})
		if metadata == nil {
			return nil, errors.New("Chart resource has no metadata")
		}
		if namespace, _ := metadata["namespace"].(string); namespace != "" && namespace != p.target.Deployment.Namespace {
			return nil, errors.New("Chart resource targets another namespace")
		}
		metadata["namespace"] = p.target.Deployment.Namespace
		annotations, _ := metadata["annotations"].(map[string]interface{})
		if annotations == nil {
			annotations = map[string]interface{}{}
		}
		for key, value := range map[string]interface{}{
			ownerKey: p.station["stationId"], orgKey: p.station["organizationId"],
			installationKey: p.station["installationId"], hashKey: p.station["templateHash"], appKey: p.target.AppID,
		} {
			annotations[key] = value
		}
		if p.operation != "" {
			annotations[appCenterOperationKey] = p.operation
		}
		if p.resourceVersions != nil {
			key := fmt.Sprint(raw["kind"]) + "/" + p.target.Deployment.Namespace + "/" + fmt.Sprint(metadata["name"])
			rv, ok := p.resourceVersions[key]
			if !ok || rv == "" {
				return nil, errors.New("recovery resource inventory changed")
			}
			metadata["resourceVersion"] = rv
		}
		metadata["annotations"] = annotations
		raw["metadata"] = metadata
		if p.target.update != nil && p.target.update.stopped && raw["kind"] == "Deployment" {
			if err := unstructured.SetNestedField(raw, int64(0), "spec", "replicas"); err != nil {
				return nil, err
			}
		}
		encoded, err := yaml.Marshal(raw)
		if err != nil {
			return nil, err
		}
		if out.Len() > 0 {
			out.WriteString("---\n")
		}
		out.Write(encoded)
	}
}
