package executor

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/kube"
	"helm.sh/helm/v3/pkg/release"
	"helm.sh/helm/v3/pkg/storage"
	"helm.sh/helm/v3/pkg/storage/driver"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/cli-runtime/pkg/resource"
	"k8s.io/client-go/kubernetes/scheme"
	restfake "k8s.io/client-go/rest/fake"
)

func TestPreviousUpgradeRevisionRequiresPackageDigest(t *testing.T) {
	current := "sha256:" + strings.Repeat("a", 64)
	old := "sha256:" + strings.Repeat("b", 64)
	target := Target{AppID: "test", InstallationID: "install", OCIChart: &OCIChartMeta{PackageDigest: current},
		Deployment: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "apps"}}}
	for _, tc := range []struct {
		name, digest string
		want         int
	}{
		{"valid", old, 2}, {"same", current, 1}, {"missing", "", 0}, {"invalid", "sha256:abc", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := driver.NewMemory()
			db.SetNamespace("apps")
			cfg := &action.Configuration{Releases: storage.Init(db)}
			for i, digest := range []string{old, tc.digest} {
				binding := map[string]any{"installationId": "install", "stationId": "station", "organizationId": "org"}
				if digest != "" {
					binding["packageDigest"] = digest
				}
				err := cfg.Releases.Create(&release.Release{Name: "test", Namespace: "apps", Version: i + 1, Manifest: "manifest",
					Info: &release.Info{Status: release.StatusSuperseded}, Config: map[string]any{"station": binding}})
				if err != nil {
					t.Fatal(err)
				}
			}
			got, err := previousUpgradeRevision(cfg, 3, target, "station", "org")
			if got != tc.want || (err != nil) != (tc.want == 0) {
				t.Fatalf("revision %d, error %v", got, err)
			}
		})
	}
}

type driftCheckKube struct {
	kube.Interface
	resources kube.ResourceList
}

func (k driftCheckKube) Build(io.Reader, bool) (kube.ResourceList, error) { return k.resources, nil }

func driftCheckInfo(expectedImage, liveImage string, externalAnnotation bool) (*action.Configuration, *release.Release) {
	annotations := `"meta.helm.sh/release-name":"app","meta.helm.sh/release-namespace":"vf"`
	if externalAnnotation {
		annotations += `,"external.example/owner":"other"`
	}
	live := `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"app","namespace":"vf","annotations":{` + annotations + `},"labels":{"app.kubernetes.io/managed-by":"Helm"}},"spec":{"template":{"spec":{"containers":[{"name":"app","image":"` + liveImage + `"}]}}}}`
	client := &restfake.RESTClient{GroupVersion: schema.GroupVersion{Group: "apps", Version: "v1"}, VersionedAPIPath: "/apis", NegotiatedSerializer: scheme.Codecs.WithoutConversion(), Resp: &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(live))}}
	info := &resource.Info{Client: client, Mapping: &meta.RESTMapping{Resource: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, GroupVersionKind: schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}, Scope: meta.RESTScopeNamespace}, Namespace: "vf", Name: "app", Object: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "vf"}, Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: expectedImage}}}}}}}
	return &action.Configuration{KubeClient: driftCheckKube{resources: kube.ResourceList{info}}}, &release.Release{Name: "app", Namespace: "vf", Manifest: "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: app\n  namespace: vf\n"}
}

func TestSameChartResourceDriftIsNotReportedAsNoop(t *testing.T) {
	for _, test := range []struct {
		name, expected, live string
		extra                bool
		drift                bool
	}{
		{"unchanged", "example/app:v1", "example/app:v1", false, false},
		{"image drift", "example/app:v1", "example/app:v2", false, true},
		{"external annotation", "example/app:v1", "example/app:v1", true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, rel := driftCheckInfo(test.expected, test.live, test.extra)
			present, err := releaseResourcesPresent(cfg, rel)
			if test.drift {
				if err == nil || !strings.Contains(err.Error(), "controlled field drift") || present {
					t.Fatalf("drift should fail closed: present=%v err=%v", present, err)
				}
			} else if err != nil || !present {
				t.Fatalf("unchanged resource should be accepted: present=%v err=%v", present, err)
			}
		})
	}
}

func TestSameChartMissingResourceNeedsRecovery(t *testing.T) {
	cfg, rel := driftCheckInfo("example/app:v1", "example/app:v1", false)
	resources := cfg.KubeClient.(driftCheckKube).resources
	resources[0].Client = &restfake.RESTClient{Err: apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "deployments"}, "app")}
	present, err := releaseResourcesPresent(cfg, rel)
	if err != nil || present {
		t.Fatalf("missing resource must enter recovery: present=%v err=%v", present, err)
	}
}

func TestReconcileOnlyExactVerifiedImageDrift(t *testing.T) {
	for _, tc := range []struct {
		name, live, target string
		valid              bool
	}{
		{"already at target", "example/app:v0.2.16", "example/app:v0.2.16", true},
		{"unregistered newer image", "example/app:v0.2.17", "example/app:v0.2.16", false},
		{"cannot downgrade live image", "example/app:v0.2.16", "example/app:v0.2.15", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, rel := driftCheckInfo("example/app:v0.2.15", tc.live, false)
			target := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "vf"}, Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: tc.target}}}}}}
			present, err := releaseResourcesPresentWithTarget(cfg, rel, target)
			if tc.valid && (!present || err != nil) || !tc.valid && (present || err == nil) {
				t.Fatalf("present=%v err=%v", present, err)
			}
		})
	}
}

func TestReconcilePreservesNonImageFieldChecks(t *testing.T) {
	cfg, rel := driftCheckInfo("example/app:v0.2.15", "example/app:v0.2.16", false)
	want := cfg.KubeClient.(driftCheckKube).resources[0].Object.(*appsv1.Deployment)
	want.Spec.Template.Spec.ServiceAccountName = "original-service-account"
	target := want.DeepCopy()
	target.Spec.Template.Spec.Containers[0].Image = "example/app:v0.2.16"
	if present, err := releaseResourcesPresentWithTarget(cfg, rel, target); err == nil || present {
		t.Fatal("non-image service account drift was accepted")
	}
}

func TestReconcileAcceptsOnlyOldOrVerifiedVersionLabel(t *testing.T) {
	for _, version := range []string{"0.2.15", "0.2.16", "0.2.17"} {
		t.Run(version, func(t *testing.T) {
			cfg, rel := driftCheckInfo("example/app:v0.2.15", "example/app:v0.2.16", false)
			info := cfg.KubeClient.(driftCheckKube).resources[0]
			want := info.Object.(*appsv1.Deployment)
			want.Labels = map[string]string{"app.kubernetes.io/version": "0.2.15"}
			client := info.Client.(*restfake.RESTClient)
			var live appsv1.Deployment
			if err := json.NewDecoder(client.Resp.Body).Decode(&live); err != nil {
				t.Fatal(err)
			}
			live.Labels["app.kubernetes.io/version"] = version
			raw, _ := json.Marshal(live)
			client.Resp.Body = io.NopCloser(strings.NewReader(string(raw)))
			target := want.DeepCopy()
			target.Labels["app.kubernetes.io/version"] = "0.2.16"
			target.Spec.Template.Spec.Containers[0].Image = "example/app:v0.2.16"
			present, err := releaseResourcesPresentWithTarget(cfg, rel, target)
			if version == "0.2.17" {
				if err == nil || present {
					t.Fatal("unknown version label was accepted")
				}
			} else if err != nil || !present {
				t.Fatalf("valid version label rejected: %v", err)
			}
		})
	}
}

func TestReconcileUsesRenderedLabelsInsteadOfHistoricalTemplate(t *testing.T) {
	cfg, rel := driftCheckInfo("example/app:v0.2.15", "example/app:v0.2.16", false)
	info := cfg.KubeClient.(driftCheckKube).resources[0]
	want := info.Object.(*appsv1.Deployment)
	want.Labels = map[string]string{"app.kubernetes.io/version": "0.2.15"}
	client := info.Client.(*restfake.RESTClient)
	var live appsv1.Deployment
	if err := json.NewDecoder(client.Resp.Body).Decode(&live); err != nil {
		t.Fatal(err)
	}
	live.Labels["app.kubernetes.io/version"] = "0.2.16"
	raw, _ := json.Marshal(live)
	client.Resp.Body = io.NopCloser(strings.NewReader(string(raw)))
	// This is what OCI Resolve can carry from the historical base template.
	historical := want.DeepCopy()
	historical.Labels["app.kubernetes.io/version"] = "0.2.0"
	historical.Spec.Template.Spec.Containers[0].Image = "example/app:v0.2.16"
	rendered := historical.DeepCopy()
	rendered.APIVersion, rendered.Kind = "apps/v1", "Deployment"
	rendered.Labels["app.kubernetes.io/version"] = "0.2.16"
	raw, _ = json.Marshal(rendered)
	target, err := renderedChartDeployment(string(raw), historical.Name, historical.Namespace)
	if err != nil {
		t.Fatal(err)
	}
	if present, err := releaseResourcesPresentWithTarget(cfg, rel, target); err != nil || !present {
		t.Fatalf("verified render could not reconcile stale template: %v", err)
	}
	if historical.Labels["app.kubernetes.io/version"] != "0.2.0" {
		t.Fatal("historical template was mutated")
	}
}

func TestUpgradeUsesActualContainerVersionFloor(t *testing.T) {
	for _, tc := range []struct {
		name, live, target string
		valid              bool
	}{
		{"same pinned image", "example/app:server-v0.2.16", "example/app:server-v0.2.16", true},
		{"forward numeric", "example/app:server-v0.2.9", "example/app:server-v0.2.16", true},
		{"forward minor", "example/app:server-v0.2.99", "example/app:server-v0.3.0", true},
		{"live newer than registration", "example/app:server-v0.2.17", "example/app:server-v0.2.16", false},
		{"unknown mutable tag", "example/app:latest", "example/app:server-v0.2.16", false},
		{"repository changed", "example/old:server-v0.2.15", "example/app:server-v0.2.16", false},
		{"component changed", "example/app:other-v0.2.15", "example/app:server-v0.2.16", false},
		{"same opaque image", "example/app:pinned", "example/app:pinned", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: tc.live}}}}}}
			target := live.DeepCopy()
			target.Spec.Template.Spec.Containers[0].Image = tc.target
			if upgradeImagesAllowed(live, target) != tc.valid {
				t.Fatal("incorrect actual version comparison")
			}
			live.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "prepare", Image: "example/prepare:v1.0.2"}}
			target.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "prepare", Image: "example/prepare:v1.0.1"}}
			if upgradeImagesAllowed(live, target) {
				t.Fatal("init container downgrade was accepted")
			}
		})
	}
}

func TestProtectedUpgradeRejectsDowngradeAndContainerGroupSwap(t *testing.T) {
	live := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "vf", UID: types.UID("bound-uid"), Annotations: map[string]string{
		ownerKey: "station", orgKey: "org", appKey: "app", hashKey: strings.Repeat("a", 64), installationKey: "installation",
	}}, Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
		Containers: []corev1.Container{{Name: "app", Image: "example/app:v0.2.17"}}, InitContainers: []corev1.Container{{Name: "setup", Image: "example/setup:v0.1.0"}},
	}}}}
	target := Target{AppID: "app", InstallationID: "installation", ExpectedUID: "bound-uid", OCIChart: &OCIChartMeta{}, Deployment: live.DeepCopy()}
	target.Deployment.Spec.Template.Spec.Containers[0].Image = "example/app:v0.2.16"
	if appCenterWorkloadMatches(target, live, "upgrade", "operation", "station", "org") {
		t.Fatal("protected upgrade accepted a stale registered version below live image")
	}
	target.Deployment = live.DeepCopy()
	if !appCenterWorkloadMatches(target, live, "upgrade", "operation", "station", "org") {
		t.Fatal("same-image metadata reconciliation was rejected")
	}
	target.Deployment.Spec.Template.Spec.Containers, target.Deployment.Spec.Template.Spec.InitContainers = target.Deployment.Spec.Template.Spec.InitContainers, target.Deployment.Spec.Template.Spec.Containers
	if appCenterWorkloadMatches(target, live, "upgrade", "operation", "station", "org") {
		t.Fatal("regular/init container identity swap was accepted")
	}

	// Converging a subordinate container (e.g. photocraft engine) into the primary
	// OCI Chart Deployment is allowed when existing containers upgrade monotonically
	// and newly added containers carry valid semantic image versions.
	merged := live.DeepCopy()
	merged.Spec.Template.Spec.Containers = []corev1.Container{
		{Name: "app", Image: "example/app:v0.2.18"},
		{Name: "engine", Image: "example/app:engine-v0.1.18"},
	}
	target.Deployment = merged
	if !appCenterWorkloadMatches(target, live, "upgrade", "operation", "station", "org") {
		t.Fatal("OCI Chart upgrade adding a versioned sidecar container was rejected")
	}
	if upgradeImagesAllowed(live, merged) {
		t.Fatal("strict bounded-repair comparison unexpectedly accepted added container")
	}
	unpinnedMerged := merged.DeepCopy()
	unpinnedMerged.Spec.Template.Spec.Containers[1].Image = "example/app:latest"
	target.Deployment = unpinnedMerged
	if appCenterWorkloadMatches(target, live, "upgrade", "operation", "station", "org") {
		t.Fatal("OCI Chart upgrade accepted an unversioned added container")
	}
}

func TestConfigMapAndPVCDriftBoundaries(t *testing.T) {
	rel := &release.Release{Name: "app", Namespace: "vf"}
	owned := metav1.ObjectMeta{Name: "settings", Namespace: "vf", Annotations: map[string]string{"meta.helm.sh/release-name": "app", "meta.helm.sh/release-namespace": "vf"}, Labels: map[string]string{"app.kubernetes.io/managed-by": "Helm"}}
	want := &corev1.ConfigMap{ObjectMeta: owned, Data: map[string]string{"mode": "original"}}
	live := want.DeepCopy()
	live.Data["mode"] = "changed"
	if same, err := releaseResourceMatches(want, live, rel, "ConfigMap"); err != nil || same {
		t.Fatalf("ConfigMap drift accepted: same=%v err=%v", same, err)
	}
	live.Data["mode"] = "original"
	live.Annotations["external.example/owner"] = "other"
	if same, err := releaseResourceMatches(want, live, rel, "ConfigMap"); err != nil || !same {
		t.Fatalf("external annotation rejected: same=%v err=%v", same, err)
	}
	live.Annotations["meta.helm.sh/release-name"] = "foreign"
	if same, err := releaseResourceMatches(want, live, rel, "ConfigMap"); err == nil || same {
		t.Fatalf("foreign ownership accepted: same=%v err=%v", same, err)
	}
	pvcMeta := owned.DeepCopy()
	pvcMeta.Annotations["helm.sh/resource-policy"] = "keep"
	pvcWant := &corev1.PersistentVolumeClaim{ObjectMeta: *pvcMeta}
	pvcLive := pvcWant.DeepCopy()
	pvcLive.Spec.Resources.Requests = corev1.ResourceList{}
	if same, err := releaseResourceMatches(pvcWant, pvcLive, rel, "PersistentVolumeClaim"); err != nil || !same {
		t.Fatalf("PVC data must be preserved: same=%v err=%v", same, err)
	}
	delete(pvcLive.Annotations, "helm.sh/resource-policy")
	if same, err := releaseResourceMatches(pvcWant, pvcLive, rel, "PersistentVolumeClaim"); err != nil || same {
		t.Fatalf("PVC without keep accepted: same=%v err=%v", same, err)
	}
}

func TestSamePackageDifferentValuesAreNotNoop(t *testing.T) {
	rel := &release.Release{Config: map[string]interface{}{
		"appVersion": "1.0.0",
		"station":    map[string]interface{}{"packageDigest": "sha256:abc", "templateHash": "old"},
	}}
	if !sameReleaseTarget(rel, "sha256:abc", rel.Config) {
		t.Fatal("identical target should be a no-op candidate")
	}
	newValues := map[string]interface{}{
		"appVersion": "1.0.1",
		"station":    map[string]interface{}{"packageDigest": "sha256:abc", "templateHash": "new"},
	}
	if sameReleaseTarget(rel, "sha256:abc", newValues) {
		t.Fatal("same package with different target values was accepted as no-op")
	}
}

func TestUpgradePreservesVerifiedSiteValuesWithoutOldVersion(t *testing.T) {
	old := &chart.Chart{Values: map[string]interface{}{
		"services": map[string]interface{}{"endpoint": "default"},
		"storage":  map[string]interface{}{"create": false},
	}}
	next := &chart.Chart{Values: map[string]interface{}{
		"services": map[string]interface{}{"endpoint": "default"},
		"storage":  map[string]interface{}{"create": false},
	}}
	current := &release.Release{Chart: old, Config: map[string]interface{}{
		"appVersion": "0.17.62", "image": map[string]interface{}{"tag": "old"},
		"station":  map[string]interface{}{"templateHash": "old"},
		"services": map[string]interface{}{"endpoint": "site"},
		"storage":  map[string]interface{}{"create": true},
	}}
	target := map[string]interface{}{
		"appVersion": "0.17.63", "station": map[string]interface{}{"templateHash": "new"},
	}
	if err := preserveUpgradeSiteValues(current, next, target); err != nil {
		t.Fatal(err)
	}
	if target["appVersion"] != "0.17.63" || target["station"].(map[string]interface{})["templateHash"] != "new" {
		t.Fatal("old release version or identity replaced the verified target")
	}
	if _, exists := target["image"]; exists {
		t.Fatal("old image override must not pin the new Chart to an old image")
	}
	if target["services"].(map[string]interface{})["endpoint"] != "site" || target["storage"].(map[string]interface{})["create"] != true {
		t.Fatal("site configuration was not retained")
	}
	target["services"].(map[string]interface{})["endpoint"] = "changed"
	if current.Config["services"].(map[string]interface{})["endpoint"] != "site" {
		t.Fatal("target mutation changed the stored release")
	}
	next.Values["storage"] = map[string]interface{}{"create": true, "class": "new-default"}
	if err := preserveUpgradeSiteValues(current, next, map[string]interface{}{}); err == nil || !strings.Contains(err.Error(), "storage changed") {
		t.Fatalf("changed Chart default should stop upgrade: %v", err)
	}
}

func TestUpgradeDropsSiteOverrideThatBecameTargetDefault(t *testing.T) {
	// Speech 0.2.10 was installed before the CosyVoice3 field was packaged.
	// An emergency override added the field, and the fixed Chart now declares
	// exactly that configuration. It must be adopted without changing it.
	old := &chart.Chart{Values: map[string]interface{}{
		"gpuTask": map[string]interface{}{"deployment": "speech-indextts2", "idleSeconds": "600"},
	}}
	defaults := map[string]interface{}{"deployment": "speech-indextts2", "idleSeconds": "600", "cosyvoice3Deployment": "speech-cosyvoice3"}
	next := &chart.Chart{Values: map[string]interface{}{"gpuTask": defaults}}
	current := &release.Release{Chart: old, Config: map[string]interface{}{
		"gpuTask": map[string]interface{}{"deployment": "speech-indextts2", "idleSeconds": "600", "cosyvoice3Deployment": "speech-cosyvoice3"},
	}}
	target := map[string]interface{}{"appVersion": "0.2.16"}
	if err := preserveUpgradeSiteValues(current, next, target); err != nil {
		t.Fatal(err)
	}
	if _, exists := target["gpuTask"]; exists {
		t.Fatal("redundant override should use the verified Chart default")
	}
	if target["appVersion"] != "0.2.16" || len(defaults) != 3 {
		t.Fatal("verified target or default was modified")
	}
	// A real site customization still cannot cross changed defaults silently.
	current.Config["gpuTask"].(map[string]interface{})["idleSeconds"] = "1200"
	if err := preserveUpgradeSiteValues(current, next, map[string]interface{}{}); err == nil {
		t.Fatal("conflicting customization was accepted")
	}
}

func TestUpgradeOverrideRenderProof(t *testing.T) {
	pkg := buildTestChartTGZ(t, "app", "0.1.0", "1.0.0", "v1.0.0", map[string]string{
		"configmap.yaml": `apiVersion: v1
kind: ConfigMap
metadata:
  name: app-metadata
data:
  endpoint: {{ get (.Values.services | default dict) "endpoint" | default "unchanged" | quote }}
`,
	})
	target := Target{AppID: "app", Version: "1.0.0", InstallationID: "installation", OCIChart: &OCIChartMeta{ChartVersion: "0.1.0", Package: pkg, PackageDigest: "sha256:" + strings.Repeat("a", 64)}, Deployment: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "app-manager", Namespace: "vf"}, Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app-manager", Image: "registry.verdantflarehub.com/verdantflare/app-manager:v1.0.0"}}}}}}}
	current := &release.Release{Chart: &chart.Chart{Values: map[string]interface{}{"services": map[string]interface{}{"old": "default"}}}, Config: map[string]interface{}{"services": map[string]interface{}{"endpoint": "unchanged"}}}
	next := &chart.Chart{Values: map[string]interface{}{"services": map[string]interface{}{"new": "default"}}}
	for _, changed := range []bool{false, true} {
		if changed {
			current.Config["services"].(map[string]interface{})["endpoint"] = "customized"
		}
		vals := chartValues(target, "station", "org")
		err := preserveUpgradeSiteValuesWithRender(current, next, vals, func(v map[string]interface{}) (string, error) { return renderChart(target, v, "operation") })
		if changed && err == nil || !changed && err != nil {
			t.Fatalf("changed=%v err=%v", changed, err)
		}
		if _, exists := vals["services"]; exists {
			t.Fatal("conflicting override was retained without proof")
		}
	}
	// A failed security render is not equivalence, even when both sides fail.
	if err := preserveUpgradeSiteValuesWithRender(current, next, chartValues(target, "station", "org"), func(map[string]interface{}) (string, error) { return "", fmt.Errorf("unsafe resource") }); err == nil {
		t.Fatal("failed render accepted")
	}
}

func TestNetworkPolicyEmptyRulesAndExtraPermissions(t *testing.T) {
	base := map[string]interface{}{"podSelector": map[string]interface{}{"matchLabels": map[string]interface{}{"app": "worker"}}, "policyTypes": []interface{}{"Ingress", "Egress"}, "ingress": []interface{}{map[string]interface{}{"from": []interface{}{map[string]interface{}{"podSelector": map[string]interface{}{"matchLabels": map[string]interface{}{"app": "manager"}}}}}}, "egress": []interface{}{}}
	clone := func() map[string]interface{} {
		b, _ := json.Marshal(base)
		var out map[string]interface{}
		_ = json.Unmarshal(b, &out)
		return out
	}
	for _, tc := range []struct {
		name  string
		edit  func(map[string]interface{})
		valid bool
	}{
		{"API omitted empty egress", func(m map[string]interface{}) { delete(m, "egress") }, true},
		{"API null egress", func(m map[string]interface{}) { m["egress"] = nil }, true},
		{"egress opened", func(m map[string]interface{}) { m["egress"] = []interface{}{map[string]interface{}{}} }, false},
		{"direction removed", func(m map[string]interface{}) { m["policyTypes"] = []interface{}{"Ingress"} }, false},
		{"selector changed", func(m map[string]interface{}) { m["podSelector"] = map[string]interface{}{} }, false},
		{"extra ingress", func(m map[string]interface{}) {
			m["ingress"] = append(m["ingress"].([]interface{}), map[string]interface{}{})
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := clone()
			tc.edit(live)
			if networkPolicySpecsEqual(base, live) != tc.valid {
				t.Fatal("incorrect policy comparison")
			}
		})
	}
	// Implicit default policy types cannot authorize empty-list normalization.
	a, b := clone(), clone()
	delete(a, "policyTypes")
	delete(b, "policyTypes")
	delete(b, "egress")
	if networkPolicySpecsEqual(a, b) {
		t.Fatal("implicit direction was normalized")
	}
}

func TestUpgradeRetainsStrictRuntimeGPUGrantPolicy(t *testing.T) {
	previous := &chart.Chart{Values: map[string]interface{}{"runtime": map[string]interface{}{"minFreeVramMib": "28672"}}}
	next := &chart.Chart{Values: map[string]interface{}{"runtime": map[string]interface{}{"minFreeVramMib": "28672"}}}
	current := &release.Release{Chart: previous, Config: map[string]interface{}{"runtime": map[string]interface{}{"minFreeVramMib": "28672", "gpuGrantPolicy": "require"}}}
	values := map[string]interface{}{}
	if err := preserveUpgradeSiteValues(current, next, values); err != nil {
		t.Fatal(err)
	}
	if values["runtime"].(map[string]interface{})["gpuGrantPolicy"] != "require" {
		t.Fatal("strict GPU grant policy was silently dropped")
	}
	next.Values["runtime"].(map[string]interface{})["minFreeVramMib"] = "1024"
	if err := preserveUpgradeSiteValues(current, next, map[string]interface{}{}); err == nil {
		t.Fatal("changed runtime resource defaults accepted without proof")
	}
}

func TestUpgradePreservesChannelAnalysisSiteValues(t *testing.T) {
	// Google 0.1.30 lost its World analysis listener when the Station takeover
	// upgrade kept only storage-style keys. The site-created certificate and
	// token must survive an upgrade whose Chart default is unchanged.
	defaults := map[string]interface{}{
		"enabled": false, "existingSecretName": "google-analysis-access", "tokenKey": "token",
		"tls": map[string]interface{}{"enabled": false, "existingSecretName": ""},
	}
	old := &chart.Chart{Values: map[string]interface{}{"analysis": defaults}}
	next := &chart.Chart{Values: map[string]interface{}{"analysis": defaults}}
	current := &release.Release{Chart: old, Config: map[string]interface{}{
		"analysis": map[string]interface{}{"enabled": true,
			"tls": map[string]interface{}{"enabled": true, "existingSecretName": "google-analysis-tls"}},
	}}
	target := map[string]interface{}{"appVersion": "0.1.33"}
	if err := preserveUpgradeSiteValues(current, next, target); err != nil {
		t.Fatal(err)
	}
	analysis, _ := target["analysis"].(map[string]interface{})
	if analysis["enabled"] != true || analysis["tls"].(map[string]interface{})["existingSecretName"] != "google-analysis-tls" {
		t.Fatalf("analysis site values were dropped: %#v", target["analysis"])
	}
	// Without an earlier override nothing is invented.
	empty := map[string]interface{}{}
	if err := preserveUpgradeSiteValues(&release.Release{Chart: old, Config: map[string]interface{}{}}, next, empty); err != nil {
		t.Fatal(err)
	}
	if _, exists := empty["analysis"]; exists {
		t.Fatal("analysis must not be added without a site override")
	}
	// A changed Chart default still requires explicit migration.
	changed := &chart.Chart{Values: map[string]interface{}{"analysis": map[string]interface{}{"enabled": true}}}
	if err := preserveUpgradeSiteValues(current, changed, map[string]interface{}{}); err == nil {
		t.Fatal("changed analysis default was accepted silently")
	}
}
