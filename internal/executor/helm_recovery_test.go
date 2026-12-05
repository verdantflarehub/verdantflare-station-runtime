package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/recoverybaseline"
	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/kube"
	"helm.sh/helm/v3/pkg/release"
	appsv1 "k8s.io/api/apps/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/cli-runtime/pkg/resource"
	"k8s.io/client-go/kubernetes/scheme"
	restfake "k8s.io/client-go/rest/fake"
)

type recoveryFixtureKube struct {
	kube.Interface
	live map[string]runtime.Object
}

func (k *recoveryFixtureKube) Build(reader io.Reader, _ bool) (kube.ResourceList, error) {
	var result kube.ResourceList
	decoder := utilyaml.NewYAMLOrJSONDecoder(reader, 4096)
	for {
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		if len(bytes.TrimSpace(raw)) == 0 || string(raw) == "null" {
			continue
		}
		obj, gvk, err := scheme.Codecs.UniversalDeserializer().Decode(raw, nil, nil)
		if err != nil {
			return nil, err
		}
		accessor, _ := meta.Accessor(obj)
		plural := map[string]string{"Deployment": "deployments", "ConfigMap": "configmaps", "NetworkPolicy": "networkpolicies", "Service": "services", "PersistentVolumeClaim": "persistentvolumeclaims"}[gvk.Kind]
		key := gvk.Kind + "/" + accessor.GetNamespace() + "/" + accessor.GetName()
		client := &restfake.RESTClient{GroupVersion: gvk.GroupVersion(), VersionedAPIPath: "/apis", NegotiatedSerializer: scheme.Codecs.WithoutConversion(), Client: restfake.CreateHTTPClient(func(*http.Request) (*http.Response, error) {
			live := k.live[key]
			if live == nil {
				return &http.Response{StatusCode: 404, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))}, nil
			}
			body, _ := json.Marshal(live)
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(bytes.NewReader(body))}, nil
		})}
		result = append(result, &resource.Info{Object: obj, Client: client, Name: accessor.GetName(), Namespace: accessor.GetNamespace(), Mapping: &meta.RESTMapping{Resource: schema.GroupVersionResource{Group: gvk.Group, Version: gvk.Version, Resource: plural}, GroupVersionKind: *gvk, Scope: meta.RESTScopeNamespace}})
	}
	return result, nil
}

type recoveryFixture struct {
	cfg      *action.Configuration
	current  *release.Release
	target   Target
	baseline recoverybaseline.Baseline
	path     string
	kube     *recoveryFixtureKube
}

func newRecoveryFixture(t *testing.T) *recoveryFixture {
	t.Helper()
	pkg := buildTestChartTGZ(t, "app", "0.1.1", "1.0.1", "v1.0.1")
	oldPkg := buildTestChartTGZ(t, "app", "0.1.0", "1.0.0", "v1.0.0")
	app := Target{AppID: "app", Version: "1.0.1", InstallationID: "installation", ExpectedUID: "workload-uid", OCIChart: &OCIChartMeta{ChartVersion: "0.1.1", Package: pkg, PackageDigest: recoverybaseline.BytesHash(pkg)}, Deployment: &appsv1.Deployment{}}
	app.Deployment.Name = "app-manager"
	app.Deployment.Namespace = "vf"
	app.Hash = hashBytes(pkg)
	old := app
	old.Version = "1.0.0"
	old.OCIChart = &OCIChartMeta{ChartVersion: "0.1.0", Package: oldPkg, PackageDigest: recoverybaseline.BytesHash(oldPkg)}
	old.Deployment = app.Deployment.DeepCopy()
	oldChart, err := loader.LoadArchive(bytes.NewReader(oldPkg))
	if err != nil {
		t.Fatal(err)
	}
	// The fixed target and historical template have exactly their verified images.
	for _, pair := range []struct {
		target  *Target
		version string
	}{{&old, "v1.0.0"}, {&app, "v1.0.1"}} {
		pair.target.Deployment.Spec.Template.Spec.Containers = []corev1.Container{{Name: "app-manager", Image: "registry.verdantflarehub.com/verdantflare/app-manager:" + pair.version}}
	}
	vals := chartValues(old, "station", "org")
	vals["station"].(map[string]interface{})["templateHash"] = ""
	manifest, err := renderChart(old, vals, "original-operation")
	if err != nil {
		t.Fatal(err)
	}
	current := &release.Release{Name: "app", Namespace: "vf", Version: 4, Chart: oldChart, Config: vals, Manifest: manifest, Info: &release.Info{Status: release.StatusDeployed}}
	k := &recoveryFixtureKube{live: map[string]runtime.Object{}}
	resources, err := k.Build(strings.NewReader(manifest), false)
	if err != nil {
		t.Fatal(err)
	}
	b := recoverybaseline.Baseline{ID: "repair-app", StationID: "station", OrganizationID: "org", AppID: "app", InstallationID: "installation", WorkloadUID: "workload-uid", Namespace: "vf", WorkloadName: "app-manager", HelmRevision: 4, ManifestDigest: recoverybaseline.BytesHash([]byte(manifest)), ConfigDigest: recoverybaseline.Hash(vals), TargetVersion: "1.0.1", TargetPackageDigest: app.OCIChart.PackageDigest, CreatedAt: time.Now().UTC().Add(-time.Minute), ExpiresAt: time.Now().UTC().Add(time.Hour), Resources: map[string]recoverybaseline.Resource{}}
	for _, info := range resources {
		live := info.Object.DeepCopyObject()
		a, _ := meta.Accessor(live)
		uid := "resource-uid"
		if info.Name == "app-manager" {
			uid = b.WorkloadUID
			live.(*appsv1.Deployment).Spec.Template.Spec.Containers[0].Image = app.Deployment.Spec.Template.Spec.Containers[0].Image
		}
		a.SetUID(types.UID(uid))
		a.SetResourceVersion("10")
		annotations := a.GetAnnotations()
		annotations["meta.helm.sh/release-name"] = "app"
		annotations["meta.helm.sh/release-namespace"] = "vf"
		a.SetAnnotations(annotations)
		labels := a.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels["app.kubernetes.io/managed-by"] = "Helm"
		a.SetLabels(labels)
		key := recoveryResourceKey(info)
		k.live[key] = live
		digest, err := recoveryResourceDigest(live)
		if err != nil {
			t.Fatal(err)
		}
		b.Resources[key] = recoverybaseline.Resource{UID: uid, Digest: digest}
	}
	f := &recoveryFixture{cfg: &action.Configuration{KubeClient: k}, current: current, target: app, baseline: b, path: filepath.Join(t.TempDir(), "baselines.json"), kube: k}
	f.write(t)
	t.Setenv(recoverybaseline.Env, f.path)
	return f
}
func (f *recoveryFixture) write(t *testing.T) {
	t.Helper()
	raw, err := json.Marshal(map[string]interface{}{"schemaVersion": 1, "baselines": []recoverybaseline.Baseline{f.baseline}})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(f.path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	all, err := recoverybaseline.Load(f.path)
	if err != nil {
		t.Fatal(err)
	}
	f.target.RecoveryBaselineID = all[0].ID
	f.target.RecoveryBaselineDigest = all[0].Digest
}
func hashBytes(raw []byte) [32]byte { return sha256.Sum256(raw) }
func TestBoundRecoverySnapshotAndFullResourceCheck(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*recoveryFixture)
	}{
		{"baseline", func(*recoveryFixture) {}},
		{"wrong organization", func(f *recoveryFixture) { f.baseline.OrganizationID = "foreign"; f.write(t) }},
		{"wrong installation", func(f *recoveryFixture) { f.baseline.InstallationID = "other"; f.write(t) }},
		{"expired", func(f *recoveryFixture) {
			f.baseline.CreatedAt = time.Now().Add(-time.Hour)
			f.baseline.ExpiresAt = time.Now().Add(-time.Minute)
			f.write(t)
		}},
		{"UID rebuilt", func(f *recoveryFixture) {
			a, _ := meta.Accessor(f.kube.live["Deployment/vf/app-manager"])
			a.SetUID("replacement")
		}},
		{"live configuration changed", func(f *recoveryFixture) {
			f.kube.live["Deployment/vf/app-manager"].(*appsv1.Deployment).Spec.Template.Spec.ServiceAccountName = "privileged"
		}},
		{"Helm rollback revision", func(f *recoveryFixture) { f.current.Version += 2 }},
		{"Helm config changed", func(f *recoveryFixture) { f.current.Config["unknown"] = true }},
		{"Helm manifest changed", func(f *recoveryFixture) { f.current.Manifest += "\n" }},
		{"target package changed", func(f *recoveryFixture) { f.target.OCIChart.PackageDigest = "sha256:" + strings.Repeat("a", 64) }},
		{"baseline swapped under guard", func(f *recoveryFixture) {
			old := f.target.RecoveryBaselineDigest
			f.baseline.HelmRevision++
			f.write(t)
			f.target.RecoveryBaselineDigest = old
		}},
		{"baseline deleted", func(f *recoveryFixture) { os.Remove(f.path) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRecoveryFixture(t)
			tc.edit(f)
			complete, _, rvs, err := (&HelmLifecycle{}).recoveryProof(context.Background(), f.cfg, f.current, f.target, "new-operation", "station", "org")
			if tc.name == "baseline" {
				if err != nil || complete || len(rvs) != 2 {
					t.Fatalf("bound repair rejected: %v", err)
				}
			} else if err == nil {
				t.Fatal("changed evidence accepted")
			}
		})
	}
}
func TestRecoverySuccessSurvivesEvidenceRemovalOnlyForOwnOperation(t *testing.T) {
	f := newRecoveryFixture(t)
	commitRecoveryFixture(t, f, "new-operation")
	os.Remove(f.path)
	if !recoveryAlreadyCompleted(f.cfg, f.current, f.target, "new-operation", "station", "org") {
		t.Fatal("completed own operation could not resume")
	}
	if recoveryAlreadyCompleted(f.cfg, f.current, f.target, "other-operation", "station", "org") {
		t.Fatal("another operation inherited recovery")
	}
	a, _ := meta.Accessor(f.kube.live["Deployment/vf/app-manager"])
	a.SetUID("replacement")
	if recoveryAlreadyCompleted(f.cfg, f.current, f.target, "new-operation", "station", "org") {
		t.Fatal("rebuilt UID accepted as same operation")
	}
}

type recoveryRoundTripFunc func(*http.Request) (*http.Response, error)

func (f recoveryRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestRecoveryActualPatchCarriesResourceVersion(t *testing.T) {
	expected := "10"
	transport := recoveryPatchTransport{versions: map[string]string{"/apis/apps/v1/namespaces/vf/deployments/app": "10"}, inner: recoveryRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		var raw map[string]interface{}
		json.NewDecoder(r.Body).Decode(&raw)
		if raw["metadata"].(map[string]interface{})["resourceVersion"] != expected {
			t.Fatal("wire patch omitted precondition")
		}
		return &http.Response{StatusCode: 409, Body: io.NopCloser(strings.NewReader("concurrent change"))}, nil
	})}
	request, _ := http.NewRequest("PATCH", "https://example.invalid/apis/apps/v1/namespaces/vf/deployments/app", strings.NewReader(`{"metadata":{"annotations":{"updated":"true"}}}`))
	request.Header.Set("Content-Type", "application/strategic-merge-patch+json")
	response, err := transport.RoundTrip(request)
	if err != nil || response.StatusCode != 409 {
		t.Fatal("concurrent change must be returned without retry", response, err)
	}
}

func TestRecoveryHelperCannotRecreateResourceDeletedAfterProof(t *testing.T) {
	writes := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			writes++
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(404)
		io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)
	}))
	defer server.Close()
	config := &rest.Config{Host: server.URL, APIPath: "/apis", ContentConfig: rest.ContentConfig{GroupVersion: &schema.GroupVersion{Group: "apps", Version: "v1"}, NegotiatedSerializer: scheme.Codecs.WithoutConversion()}, WrapTransport: func(inner http.RoundTripper) http.RoundTripper {
		return recoveryPatchTransport{inner: inner, versions: map[string]string{"/apis/apps/v1/namespaces/vf/deployments/app": "10"}}
	}}
	client, err := rest.RESTClientFor(config)
	if err != nil {
		t.Fatal(err)
	}
	object := &appsv1.Deployment{}
	object.Name = "app"
	object.Namespace = "vf"
	object.ResourceVersion = "10"
	helper := resource.NewHelper(client, &meta.RESTMapping{Resource: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, GroupVersionKind: schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}, Scope: meta.RESTScopeNamespace})
	if _, err := helper.Get("vf", "app"); err == nil {
		t.Fatal("missing resource was not observed")
	}
	// This is the exact Helper.Create(modify=true) branch used by Helm Update
	// after a concurrent deletion; the helper clears RV before sending POST.
	if _, err := helper.Create("vf", true, object); err == nil || writes != 0 {
		t.Fatal("missing resource was recreated", writes, err)
	}
}

func TestRecoveryRejectsTargetPolicyAndSelectorExpansion(t *testing.T) {
	old := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "guard", Namespace: "vf"}, Spec: networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "worker"}}, PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress}}}
	live := old.DeepCopy()
	target := old.DeepCopy()
	target.Spec.Egress = []networkingv1.NetworkPolicyEgressRule{{}}
	if same, err := recoveryTargetUnchanged(old, target, live, "NetworkPolicy", "1.0.1", false); err != nil || same {
		t.Fatal("target opens egress", same, err)
	}
	target = old.DeepCopy()
	target.Spec.PodSelector.MatchLabels["app"] = "another"
	if same, err := recoveryTargetUnchanged(old, target, live, "NetworkPolicy", "1.0.1", false); err != nil || same {
		t.Fatal("target changes selector", same, err)
	}
}
func commitRecoveryFixture(t *testing.T, f *recoveryFixture, operation string) {
	t.Helper()
	_, vals, _, err := (&HelmLifecycle{}).recoveryProof(context.Background(), f.cfg, f.current, f.target, operation, "station", "org")
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := renderChart(f.target, vals, operation)
	if err != nil {
		t.Fatal(err)
	}
	f.current.Config = vals
	f.current.Manifest = manifest
	f.current.Version++
	resources, err := f.kube.Build(strings.NewReader(manifest), false)
	if err != nil {
		t.Fatal(err)
	}
	for _, info := range resources {
		a, _ := meta.Accessor(info.Object)
		previous, _ := meta.Accessor(f.kube.live[recoveryResourceKey(info)])
		a.SetUID(previous.GetUID())
		a.SetResourceVersion("11")
		annotations := a.GetAnnotations()
		annotations["meta.helm.sh/release-name"] = "app"
		annotations["meta.helm.sh/release-namespace"] = "vf"
		a.SetAnnotations(annotations)
		labels := a.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels["app.kubernetes.io/managed-by"] = "Helm"
		a.SetLabels(labels)
		f.kube.live[recoveryResourceKey(info)] = info.Object
	}
	main := f.kube.live["Deployment/vf/app-manager"].(*appsv1.Deployment)
	one := int32(1)
	main.Spec.Replicas = &one
}

func TestBoundRepairPreservesOldNetworkSettingButRejectsNewUnsupportedResources(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		t.Run(fmt.Sprint(explicit), func(t *testing.T) {
			f := newRecoveryFixture(t)
			pkg := buildTestChartTGZ(t, "app", "0.1.1", "1.0.1", "v1.0.1", map[string]string{"extra-policy.yaml": `{{- if dig "ciliumHostTurn" true (.Values.networkPolicy | default dict) }}
apiVersion: cilium.io/v2
kind: CiliumNetworkPolicy
metadata:
  name: new-egress
{{- end }}
`})
			f.target.OCIChart.Package = pkg
			f.target.OCIChart.PackageDigest = recoverybaseline.BytesHash(pkg)
			f.target.Hash = hashBytes(pkg)
			f.baseline.TargetPackageDigest = f.target.OCIChart.PackageDigest
			if explicit {
				f.current.Config["networkPolicy"] = map[string]interface{}{"ciliumHostTurn": false, "enabled": true}
			}
			f.baseline.ConfigDigest = recoverybaseline.Hash(f.current.Config)
			f.write(t)
			_, _, _, err := (&HelmLifecycle{}).recoveryProof(context.Background(), f.cfg, f.current, f.target, "new-operation", "station", "org")
			if explicit && err != nil {
				t.Fatal("original site policy not preserved", err)
			}
			if !explicit && err == nil {
				t.Fatal("unsupported new policy was silently allowed")
			}
		})
	}
}
func TestBoundSiteValuesExcludeReleaseIdentityAndImages(t *testing.T) {
	current := &release.Release{Config: map[string]interface{}{"appVersion": "old", "namespace": "foreign", "image": map[string]interface{}{"tag": "old"}, "station": map[string]interface{}{"templateHash": "old"}, "storage": map[string]interface{}{"create": true, "size": "20Gi"}, "runtime": map[string]interface{}{"gpuGrantPolicy": "require"}}}
	values := map[string]interface{}{"appVersion": "new", "namespace": "vf", "station": map[string]interface{}{"templateHash": "fixed"}}
	if err := preserveBoundRecoverySiteValues(current, values); err != nil {
		t.Fatal(err)
	}
	if values["appVersion"] != "new" || values["namespace"] != "vf" || values["station"].(map[string]interface{})["templateHash"] != "fixed" || values["image"] != nil {
		t.Fatal("old release replaced fixed identity or image")
	}
	values["storage"].(map[string]interface{})["size"] = "changed"
	if current.Config["storage"].(map[string]interface{})["size"] != "20Gi" {
		t.Fatal("site values were not privately copied")
	}
}
