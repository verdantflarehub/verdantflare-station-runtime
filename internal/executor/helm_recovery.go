package executor

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"k8s.io/cli-runtime/pkg/genericclioptions"
	"k8s.io/client-go/rest"
	"net/http"
	"os"
	"reflect"
	"strings"
	"time"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/recoverybaseline"
	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/release"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/cli-runtime/pkg/resource"
)

// CheckRecovery validates exactly the evidence later consumed by Ensure. It
// does not initialize ownership or permit any normal action with a missing hash.
func (h *HelmLifecycle) CheckRecovery(ctx context.Context, t Target, operation, station, org string) error {
	cfg, err := h.configuration(t.Deployment.Namespace)
	if err != nil {
		return err
	}
	current, err := cfg.Releases.Last(t.AppID)
	if err != nil {
		return err
	}
	_, _, _, err = h.recoveryProof(ctx, cfg, current, t, operation, station, org)
	return err
}
func recoveryResourceKey(info *resource.Info) string {
	return info.Mapping.GroupVersionKind.Kind + "/" + info.Namespace + "/" + info.Name
}
func recoveryResourceDigest(obj runtime.Object) (string, error) {
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return "", err
	}
	metadata, _ := raw["metadata"].(map[string]interface{})
	annotations, _ := metadata["annotations"].(map[string]interface{})
	kept := map[string]interface{}{}
	for k, v := range annotations {
		if k != "deployment.kubernetes.io/revision" && k != "kubectl.kubernetes.io/last-applied-configuration" {
			kept[k] = v
		}
	}
	snapshot := map[string]interface{}{"uid": metadata["uid"], "labels": metadata["labels"], "annotations": kept}
	for _, key := range []string{"spec", "data", "binaryData", "immutable"} {
		if v, exists := raw[key]; exists {
			snapshot[key] = v
		}
	}
	return recoverybaseline.Hash(snapshot), nil
}
func recoveryIdentityMatches(b recoverybaseline.Baseline, t Target, station, org string) bool {
	return b.StationID == station && b.OrganizationID == org && b.AppID == t.AppID && b.InstallationID == t.InstallationID && b.WorkloadUID == t.ExpectedUID && b.Namespace == t.Deployment.Namespace && b.WorkloadName == t.Deployment.Name && b.TargetVersion == t.Version && t.OCIChart != nil && b.TargetPackageDigest == t.OCIChart.PackageDigest
}
func recoveryTyped(kind string) runtime.Object {
	switch kind {
	case "ServiceAccount":
		return &corev1.ServiceAccount{}
	case "Deployment":
		return &appsv1.Deployment{}
	case "Service":
		return &corev1.Service{}
	case "NetworkPolicy":
		return &networkingv1.NetworkPolicy{}
	case "ConfigMap":
		return &corev1.ConfigMap{}
	case "PersistentVolumeClaim":
		return &corev1.PersistentVolumeClaim{}
	}
	return nil
}

// Compare the actual three-way update, not a subset of target fields. This also
// catches removed old fields, new resources and expansions of network access.
func recoveryTargetUnchanged(old, target, live runtime.Object, kind, version string, adoption bool) (bool, error) {
	typed := recoveryTyped(kind)
	if typed == nil {
		return false, errors.New("unsupported recovery resource")
	}
	marshal := func(v runtime.Object) []byte { b, _ := json.Marshal(v); return b }
	lookup, err := strategicpatch.NewPatchMetaFromStruct(typed)
	if err != nil {
		return false, err
	}
	patch, err := strategicpatch.CreateThreeWayMergePatch(marshal(old), marshal(target), marshal(live), lookup, true)
	if err != nil {
		return false, err
	}
	updated, err := strategicpatch.StrategicMergePatch(marshal(live), patch, typed)
	if err != nil {
		return false, err
	}
	var desired, current map[string]interface{}
	if json.Unmarshal(updated, &desired) != nil || json.Unmarshal(marshal(live), &current) != nil {
		return false, errors.New("invalid recovery resource JSON")
	}
	metaProjection := func(raw map[string]interface{}) map[string]interface{} {
		metadata, _ := raw["metadata"].(map[string]interface{})
		out := map[string]interface{}{}
		for _, field := range []string{"name", "namespace", "labels", "annotations"} {
			if value, exists := metadata[field]; exists {
				out[field] = value
			}
		}
		annotations, _ := out["annotations"].(map[string]interface{})
		for _, key := range []string{ownerKey, orgKey, installationKey, appKey, hashKey, appCenterOperationKey} {
			delete(annotations, key)
		}
		if len(annotations) == 0 {
			delete(out, "annotations")
		}
		labels, _ := out["labels"].(map[string]interface{})
		if !adoption && labels["app.kubernetes.io/version"] == version {
			delete(labels, "app.kubernetes.io/version")
		}
		if len(labels) == 0 {
			delete(out, "labels")
		}
		return out
	}
	// Version labels are permitted only when target sets this fixed version.
	dm, _ := desired["metadata"].(map[string]interface{})
	cm, _ := current["metadata"].(map[string]interface{})
	dl, _ := dm["labels"].(map[string]interface{})
	cl, _ := cm["labels"].(map[string]interface{})
	if !adoption && dl["app.kubernetes.io/version"] == version {
		delete(cl, "app.kubernetes.io/version")
	}
	if !reflect.DeepEqual(metaProjection(desired), metaProjection(current)) {
		return false, nil
	}
	if kind == "Deployment" {
		var want, have appsv1.Deployment
		if json.Unmarshal(updated, &want) != nil || json.Unmarshal(marshal(live), &have) != nil {
			return false, nil
		}
		if adoption {
			return reflect.DeepEqual(want.Spec, have.Spec), nil
		}
		if !upgradeImagesAllowed(&have, &want) {
			return false, nil
		}
		normalize := func(d *appsv1.Deployment, base *appsv1.Deployment) {
			for i := range d.Spec.Template.Spec.Containers {
				d.Spec.Template.Spec.Containers[i].Image = base.Spec.Template.Spec.Containers[i].Image
			}
			for i := range d.Spec.Template.Spec.InitContainers {
				d.Spec.Template.Spec.InitContainers[i].Image = base.Spec.Template.Spec.InitContainers[i].Image
			}
			for i := range d.Spec.Template.Spec.Containers {
				env := d.Spec.Template.Spec.Containers[i].Env[:0]
				for _, v := range d.Spec.Template.Spec.Containers[i].Env {
					if (v.Name == "SERVICE_VERSION" || v.Name == "APP_VERSION") && v.ValueFrom == nil && strings.TrimPrefix(v.Value, "v") == version {
						found := false
						for _, previous := range base.Spec.Template.Spec.Containers[i].Env {
							if previous.Name == v.Name {
								env = append(env, previous)
								found = true
								break
							}
						}
						if !found {
							continue
						}
					} else {
						env = append(env, v)
					}
				}
				d.Spec.Template.Spec.Containers[i].Env = env
			}
			if d.Spec.Template.Labels["app.kubernetes.io/version"] == version {
				if base.Spec.Template.Labels["app.kubernetes.io/version"] == "" {
					delete(d.Spec.Template.Labels, "app.kubernetes.io/version")
				} else {
					d.Spec.Template.Labels["app.kubernetes.io/version"] = base.Spec.Template.Labels["app.kubernetes.io/version"]
				}
			}
		}
		normalize(&want, &have)
		if !reflect.DeepEqual(want.Spec, have.Spec) {
			return false, nil
		}
	} else if kind == "NetworkPolicy" {
		if !networkPolicySpecsEqual(desired["spec"], current["spec"]) {
			return false, nil
		}
	} else {
		for _, key := range []string{"spec", "data", "binaryData", "immutable", "automountServiceAccountToken", "imagePullSecrets", "secrets"} {
			if !reflect.DeepEqual(desired[key], current[key]) {
				return false, nil
			}
		}
	}
	return true, nil
}

// The only resume after evidence consumption is this operation's already
// deployed, fully checked target. It never performs a second migration.
func recoveryAlreadyCompleted(cfg *action.Configuration, current *release.Release, t Target, operation, station, org string) bool {
	if operation == "" || requireDeployedRelease(current, t.Deployment.Namespace) != nil || !releaseBoundToInstallation(current, t, station, org) || releasePackageDigest(current) != t.OCIChart.PackageDigest {
		return false
	}
	bound, _ := current.Config["station"].(map[string]interface{})
	if bound["recoveryBaselineId"] != t.RecoveryBaselineID || bound["recoveryBaselineDigest"] != t.RecoveryBaselineDigest || bound["recoveryOperation"] != operation || bound["templateHash"] != hex.EncodeToString(t.Hash[:]) {
		return false
	}
	if checkChartManifest(t, current.Manifest, chartValues(t, station, org)) != nil {
		return false
	}
	resources, err := cfg.KubeClient.Build(strings.NewReader(current.Manifest), false)
	if err != nil {
		return false
	}
	main := false
	for _, info := range resources {
		accessor, e := meta.Accessor(info.Object)
		if e != nil || accessor.GetAnnotations()[appCenterOperationKey] != operation {
			return false
		}
		expected := info.Object.DeepCopyObject()
		if info.Get() != nil {
			return false
		}
		if info.Mapping.GroupVersionKind.Kind == "Deployment" && info.Name == t.Deployment.Name {
			a, e := meta.Accessor(info.Object)
			if e != nil || string(a.GetUID()) != t.ExpectedUID {
				return false
			}
			main = true
		}
		match, e := releaseResourceMatches(expected, info.Object, current, info.Mapping.GroupVersionKind.Kind)
		if e != nil || !match {
			return false
		}
	}
	return main
}

func (h *HelmLifecycle) recoveryProof(ctx context.Context, cfg *action.Configuration, current *release.Release, t Target, operation, station, org string) (bool, map[string]interface{}, map[string]string, error) {
	fail := func(err error) (bool, map[string]interface{}, map[string]string, error) { return false, nil, nil, err }
	if ctx.Err() != nil {
		return fail(ctx.Err())
	}
	var b recoverybaseline.Baseline
	var failedAttempt *release.Release
	if t.AdoptExisting {
		var err error
		b, err = adoptionProof(t.RecoveryBaselineID, t.RecoveryBaselineDigest)
		if err != nil {
			return fail(err)
		}
		if !recoveryIdentityMatches(b, t, station, org) || b.Adoption.ManifestDigest != t.OCIChart.ManifestDigest {
			return fail(errors.New("adoption target identity changed"))
		}
		if recoveryAlreadyCompleted(cfg, current, t, operation, station, org) {
			if err := checkAdoptedResources(cfg, current, b, t, operation, station, org); err != nil {
				return fail(err)
			}
			return true, nil, nil, nil
		}
		if adoptionFailedAttempt(current, b, t, operation, station, org) {
			failedAttempt = current
			current, err = cfg.Releases.Get(b.AppID, b.HelmRevision)
			if err != nil {
				return fail(errors.New("adoption original release unavailable for retry"))
			}
		}

	} else {
		if recoveryAlreadyCompleted(cfg, current, t, operation, station, org) {
			return true, nil, nil, nil
		}
		var err error
		b, err = recoverybaseline.Find(os.Getenv(recoverybaseline.Env), t.RecoveryBaselineID, t.RecoveryBaselineDigest, time.Now())
		if err != nil {
			return fail(err)
		}
		if b.Adoption != nil {
			return fail(errors.New("adoption requires a protected adoption command"))
		}
	}
	if !recoveryIdentityMatches(b, t, station, org) || requireDeployedRelease(current, b.Namespace) != nil ||
		current.Version != b.HelmRevision || current.Manifest == "" ||
		recoverybaseline.BytesHash([]byte(current.Manifest)) != b.ManifestDigest || recoverybaseline.Hash(current.Config) != b.ConfigDigest {
		return fail(errors.New("recovery release snapshot changed"))
	}
	if t.AdoptExisting {
		if !legacyReleaseUnbound(current, t.AppID) {
			return fail(errors.New("adoption requires an unbound legacy release"))
		}
	} else if !releaseBoundToInstallation(current, t, station, org) {
		return fail(errors.New("recovery release installation changed"))
	}
	vals := chartValues(t, station, org)
	bound := vals["station"].(map[string]interface{})
	bound["recoveryBaselineId"] = b.ID
	bound["recoveryBaselineDigest"] = b.Digest
	bound["recoveryOperation"] = operation
	// The baseline binds every old value and every current resource. Preserve
	// those site settings, then require the selected target to leave all
	// non-version fields unchanged. Unlike an ordinary upgrade, this does not
	// choose new defaults or silently drop a custom PVC/network configuration.
	if err := preserveBoundRecoverySiteValues(current, vals); err != nil {
		return fail(err)
	}
	if t.AdoptExisting {
		vals["replicas"] = 0
	}
	if failedAttempt != nil && recoverybaseline.Hash(failedAttempt.Config) != recoverybaseline.Hash(vals) {
		return fail(errors.New("failed adoption attempt changed fixed values"))
	}
	manifest, err := renderChart(t, vals, operation)
	if err != nil {
		return fail(err)
	}
	oldResources, err := cfg.KubeClient.Build(strings.NewReader(current.Manifest), false)
	if err != nil {
		return fail(err)
	}
	newResources, err := cfg.KubeClient.Build(strings.NewReader(manifest), false)
	if err != nil {
		return fail(err)
	}
	if len(oldResources) != len(b.Resources) || len(newResources) != len(oldResources) {
		return fail(errors.New("recovery resource inventory changed"))
	}
	targets := map[string]runtime.Object{}
	for _, info := range newResources {
		key := recoveryResourceKey(info)
		if targets[key] != nil {
			return fail(errors.New("duplicate recovery target"))
		}
		targets[key] = info.Object
	}
	rvs := map[string]string{}
	main := false
	for _, info := range oldResources {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		key := recoveryResourceKey(info)
		evidence, ok := b.Resources[key]
		target := targets[key]
		if !ok || target == nil || rvs[key] != "" || info.Namespace != b.Namespace {
			return fail(errors.New("recovery resource binding changed"))
		}
		old := info.Object.DeepCopyObject()
		if err := info.Get(); err != nil {
			return fail(err)
		}
		live := info.Object
		accessor, err := meta.Accessor(live)
		if err != nil {
			return fail(err)
		}
		digest, err := recoveryResourceDigest(live)
		if err != nil {
			return fail(err)
		}
		annotations := accessor.GetAnnotations()
		alreadyAdopted := t.AdoptExisting && failedAttempt != nil &&
			adoptionResourceUnchanged(live, evidence, accessor, key, b, t, operation, station, org)
		if string(accessor.GetUID()) != evidence.UID || (digest != evidence.Digest && !alreadyAdopted) || accessor.GetDeletionTimestamp() != nil || annotations["meta.helm.sh/release-name"] != t.AppID || annotations["meta.helm.sh/release-namespace"] != b.Namespace || accessor.GetLabels()["app.kubernetes.io/managed-by"] != "Helm" {
			return fail(errors.New("recovery live resource snapshot changed"))
		}
		if t.AdoptExisting && ((hasStationOwnership(annotations) && !alreadyAdopted) || info.Mapping.GroupVersionKind.Kind == "PersistentVolumeClaim") {
			return fail(errors.New("adoption resource already owned or chart-managed claim"))
		}
		for key, expected := range map[string]string{ownerKey: station, orgKey: org, installationKey: t.InstallationID, appKey: t.AppID} {
			if value := annotations[key]; value != "" && value != expected {
				return fail(errors.New("recovery resource belongs to another installation"))
			}
		}
		if info.Mapping.GroupVersionKind.Kind == "Deployment" && info.Name != b.WorkloadName {
			return fail(errors.New("bounded repair supports one controller Deployment"))
		}
		if info.Mapping.GroupVersionKind.Kind == "Deployment" && info.Name == b.WorkloadName {
			if string(accessor.GetUID()) != b.WorkloadUID || annotations[appKey] != t.AppID {
				return fail(errors.New("recovery workload identity changed"))
			}
			if t.AdoptExisting {
				deployment, err := observedAdoptionDeployment(live)
				if err != nil {
					return fail(err)
				}
				if err := checkAdoptionClaims(cfg, b, deployment); err != nil {
					return fail(err)
				}
			} else if annotations[ownerKey] != station || annotations[orgKey] != org || annotations[installationKey] != t.InstallationID || annotations[hashKey] != b.TemplateHash {
				return fail(errors.New("recovery installation ownership changed"))
			}
			main = true
		}
		unchanged, err := recoveryTargetUnchanged(old, target, live, info.Mapping.GroupVersionKind.Kind, t.Version, t.AdoptExisting)
		if err != nil {
			return fail(err)
		}
		if !unchanged {
			return fail(fmt.Errorf("recovery would change unapproved fields of %s", key))
		}
		rvs[key] = accessor.GetResourceVersion()
		if rvs[key] == "" {
			return fail(errors.New("recovery resource version missing"))
		}
	}
	if !main {
		return fail(errors.New("recovery workload absent"))
	}
	return false, vals, rvs, nil
}
func (h *HelmLifecycle) ensureRecovery(ctx context.Context, cfg *action.Configuration, current *release.Release, t Target, operation, station, org string) (bool, error) {
	complete, vals, rvs, err := h.recoveryProof(ctx, cfg, current, t, operation, station, org)
	if err != nil {
		return false, err
	}
	if complete {
		return false, nil
	}
	if operation == "" {
		return false, errors.New("recovery operation missing")
	}
	next, err := loader.LoadArchive(bytes.NewReader(t.OCIChart.Package))
	if err != nil {
		return false, err
	}
	// Kubernetes patch preconditions bind every changed resource to the exact
	// resourceVersion observed above; concurrent edits fail rather than overwrite.
	guarded := new(action.Configuration)
	if err := guarded.Init(recoveryRESTGetter{RESTClientGetter: h.Getter, versions: recoveryResourcePaths(rvs), adoption: t.AdoptExisting, namespace: t.Deployment.Namespace, appID: t.AppID}, t.Deployment.Namespace, "secret", func(string, ...interface{}) {}); err != nil {
		return false, err
	}
	upgrade := action.NewUpgrade(guarded)
	upgrade.Namespace = t.Deployment.Namespace
	upgrade.DisableHooks = true
	upgrade.PostRenderer = &stationPostRenderer{target: t, station: vals["station"].(map[string]interface{}), operation: operation, resourceVersions: rvs}
	_, err = upgrade.RunWithContext(ctx, t.AppID, next, vals)
	return err == nil, err
}

// Helm's three-way diff can omit an unchanged resourceVersion. Inject the
// precondition into the actual wire patch, not merely the rendered manifest.
type recoveryRESTGetter struct {
	genericclioptions.RESTClientGetter
	versions         map[string]string
	adoption         bool
	namespace, appID string
}

func (g recoveryRESTGetter) ToRESTConfig() (*rest.Config, error) {
	config, err := g.RESTClientGetter.ToRESTConfig()
	if err != nil {
		return nil, err
	}
	config = rest.CopyConfig(config)
	previous := config.WrapTransport
	config.WrapTransport = func(inner http.RoundTripper) http.RoundTripper {
		if previous != nil {
			inner = previous(inner)
		}
		return recoveryPatchTransport{inner: inner, versions: g.versions, adoption: g.adoption, namespace: g.namespace, appID: g.appID}
	}
	return config, nil
}

type recoveryPatchTransport struct {
	inner            http.RoundTripper
	versions         map[string]string
	adoption         bool
	namespace, appID string
}

func (t recoveryPatchTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	version, controlled := t.versions[request.URL.Path]
	if t.adoption && request.Method != http.MethodGet && request.Method != http.MethodHead {
		secrets := "/api/v1/namespaces/" + t.namespace + "/secrets"
		storageWrite := (request.Method == http.MethodPost && request.URL.Path == secrets) ||
			(request.Method == http.MethodPut && strings.HasPrefix(request.URL.Path, secrets+"/sh.helm.release.v1."+t.appID+".v"))
		if !(controlled && request.Method == http.MethodPatch) && !storageWrite {
			return nil, errors.New("adoption cannot mutate resources outside the bound release")
		}
	}
	for path := range t.versions {
		collection := path[:strings.LastIndex(path, "/")]
		if request.URL.Path == collection && request.Method == http.MethodPost {
			return nil, errors.New("recovery cannot recreate a missing resource")
		}
	}
	if controlled && request.Method != http.MethodPatch && request.Method != http.MethodGet && request.Method != http.MethodHead {
		return nil, errors.New("recovery requires conditional patch of existing resource")
	}
	if !controlled || request.Method != http.MethodPatch {
		return t.inner.RoundTrip(request)
	}
	if request.Body == nil || !strings.Contains(request.Header.Get("Content-Type"), "merge-patch+json") {
		return nil, errors.New("recovery requires a conditional merge patch")
	}
	raw, err := io.ReadAll(io.LimitReader(request.Body, (4<<20)+1))
	request.Body.Close()
	if err != nil || len(raw) > 4<<20 {
		return nil, errors.New("recovery patch exceeds limit")
	}
	var patch map[string]interface{}
	if json.Unmarshal(raw, &patch) != nil {
		return nil, errors.New("invalid recovery patch")
	}
	metadata, _ := patch["metadata"].(map[string]interface{})
	if t.adoption {
		if len(patch) != 1 || metadata == nil {
			return nil, errors.New("adoption can only patch resource metadata")
		}
		for key := range metadata {
			if key != "annotations" && key != "resourceVersion" {
				return nil, errors.New("adoption metadata contains an unapproved field")
			}
		}
		annotations, _ := metadata["annotations"].(map[string]interface{})
		for key := range annotations {
			if key != appKey && key != ownerKey && key != orgKey && key != installationKey && key != hashKey && key != appCenterOperationKey {
				return nil, errors.New("adoption patch contains an unapproved annotation")
			}
		}
	}
	if metadata == nil {
		metadata = map[string]interface{}{}
	}
	metadata["resourceVersion"] = version
	patch["metadata"] = metadata
	raw, err = json.Marshal(patch)
	if err != nil {
		return nil, err
	}
	copy := request.Clone(request.Context())
	copy.Body = io.NopCloser(bytes.NewReader(raw))
	copy.ContentLength = int64(len(raw))
	copy.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(raw)), nil }
	return t.inner.RoundTrip(copy)
}
func recoveryResourcePaths(versions map[string]string) map[string]string {
	paths := map[string]string{}
	for key, version := range versions {
		parts := strings.Split(key, "/")
		if len(parts) != 3 {
			continue
		}
		prefix, plural := "/api/v1", ""
		switch parts[0] {
		case "ServiceAccount":
			plural = "serviceaccounts"
		case "Deployment":
			prefix, plural = "/apis/apps/v1", "deployments"
		case "NetworkPolicy":
			prefix, plural = "/apis/networking.k8s.io/v1", "networkpolicies"
		case "Service":
			plural = "services"
		case "ConfigMap":
			plural = "configmaps"
		case "PersistentVolumeClaim":
			plural = "persistentvolumeclaims"
		}
		if plural != "" {
			paths[prefix+"/namespaces/"+parts[1]+"/"+plural+"/"+parts[2]] = version
		}
	}
	return paths
}

func preserveBoundRecoverySiteValues(current *release.Release, values map[string]interface{}) error {
	if current == nil {
		return errors.New("bound release values absent")
	}
	for _, key := range []string{"replicas", "services", "channelDiscovery", "gpuTask", "runtime", "storage", "persistence", "pvcs", "networkPolicy", "network", "egressProxy", "gpu", "multiAccount", "nodeSelector", "secrets", "turn", "gpuScheduler", "referenceBaseUrl", "cacheRetentionHours", "modelCreditsJson", "analysis"} {
		value, exists := current.Config[key]
		if !exists {
			continue
		}
		raw, err := json.Marshal(value)
		if err != nil {
			return err
		}
		var copied interface{}
		if err := json.Unmarshal(raw, &copied); err != nil {
			return err
		}
		values[key] = copied
	}
	return nil
}
