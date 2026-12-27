package executor

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func buildTestChartTGZ(t *testing.T, name, chartVer, appVer, imageTag string, extraTemplates ...map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	files := map[string]string{
		name + "/Chart.yaml":                "apiVersion: v2\nname: " + name + "\nversion: " + chartVer + "\nappVersion: " + appVer + "\n",
		name + "/values.yaml":               "image:\n  repository: registry.verdantflarehub.com/verdantflare/" + name + "-manager\n  tag: " + imageTag + "\n",
		name + "/channel.yaml":              "capabilities:\n  - h3-max\n",
		name + "/templates/deployment.yaml": "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: " + name + "-manager\nspec:\n  selector:\n    matchLabels:\n      app: " + name + "\n  template:\n    metadata:\n      labels:\n        app: " + name + "\n    spec:\n      containers:\n        - name: " + name + "-manager\n          image: {{ .Values.image.repository }}:{{ .Values.image.tag }}\n          env:\n            - name: CHANNEL_METADATA_FILE\n              value: /etc/channel.yaml\n          volumeMounts:\n            - name: metadata\n              mountPath: /etc/channel.yaml\n              subPath: channel.yaml\n      volumes:\n        - name: metadata\n          configMap:\n            name: " + name + "-metadata\n",
		name + "/templates/configmap.yaml":  "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: " + name + "-metadata\ndata:\n  channel.yaml: |\n{{ .Files.Get \"channel.yaml\" | indent 4 }}\n",
	}
	for _, templates := range extraTemplates {
		for filename, content := range templates {
			files[name+"/templates/"+filename] = content
		}
	}
	for filename, content := range files {
		raw := []byte(content)
		if err := tw.WriteHeader(&tar.Header{Name: filename, Mode: 0644, Size: int64(len(raw))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(raw); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestOCIChartSourceResolveAndRender(t *testing.T) {
	rawTGZ := buildTestChartTGZ(t, "comfyui", "0.1.0", "0.1.15", "comfyui-v0.1.15")
	pkgSum := sha256.Sum256(rawTGZ)
	pkgDigest := "sha256:" + hex.EncodeToString(pkgSum[:])

	manifestMap := map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"layers": []map[string]any{
			{
				"mediaType": "application/vnd.cncf.helm.chart.content.v1.tar+gzip",
				"digest":    pkgDigest,
				"size":      len(rawTGZ),
			},
		},
	}
	rawManifest, _ := json.Marshal(manifestMap)
	manSum := sha256.Sum256(rawManifest)
	manDigest := "sha256:" + hex.EncodeToString(manSum[:])

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/charts/comfyui/manifests/" + manDigest:
			w.WriteHeader(200)
			_, _ = w.Write(rawManifest)
		case "/v2/charts/comfyui/blobs/" + pkgDigest:
			w.WriteHeader(200)
			_, _ = w.Write(rawTGZ)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()

	one := int32(1)
	baseTargets := map[string]Target{
		"comfyui@0.1.12": {
			AppID:   "comfyui",
			Version: "0.1.12",
			Deployment: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "comfyui-manager", Namespace: "verdantflare-app"},
				Spec: appsv1.DeploymentSpec{
					Replicas: &one,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{Name: "comfyui-manager", Image: "registry.verdantflarehub.com/verdantflare/comfyui-manager:comfyui-v0.1.12"},
							},
						},
					},
				},
			},
		},
	}

	source := &OCIChartSource{
		RegistryURLs: []string{"http://127.0.0.1:1", srv.URL},
		HTTPClient:   srv.Client(),
	}

	inspection, ok := source.Resolve(context.Background(), baseTargets, "comfyui", "0.1.15", "", pkgDigest)
	if !ok || inspection.OCIChart.ManifestDigest != "" {
		t.Fatal("inspection must be able to resolve only the Chart package")
	}
	if _, ok := source.Resolve(context.Background(), baseTargets, "comfyui", "0.1.15", "sha256:"+strings.Repeat("0", 64), pkgDigest); ok {
		t.Fatal("inspection cache must not satisfy a different manifest digest")
	}

	resolved, ok := source.Resolve(context.Background(), baseTargets, "comfyui", "0.1.15", manDigest, pkgDigest)
	if !ok || resolved.OCIChart.ManifestDigest != manDigest {
		t.Fatal("expected the execution to verify its manifest via the fallback registry URL")
	}
	if resolved.Version != "0.1.15" || "sha256:"+hex.EncodeToString(resolved.Hash[:]) != pkgDigest {
		t.Fatalf("unexpected resolved version/hash: %s / %x", resolved.Version, resolved.Hash)
	}
	if gotImg := resolved.Deployment.Spec.Template.Spec.Containers[0].Image; gotImg != "registry.verdantflarehub.com/verdantflare/comfyui-manager:comfyui-v0.1.15" {
		t.Fatalf("unexpected container image: %s", gotImg)
	}

	if !bytes.Equal(resolved.OCIChart.Package, rawTGZ) {
		t.Fatal("verified Chart package bytes were not retained")
	}
	resolved.InstallationID = "01a14d95-9a6a-72e0-be03-07ee6d33c97c"
	manifest, err := renderChart(resolved, chartValues(resolved, "station-1", "org-1"), "operation-1")
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{"kind: ConfigMap", "h3-max", "CHANNEL_METADATA_FILE", "station.verdantflare.com/installation-id", "station.verdantflare.com/appcenter-creation-operation"} {
		if !strings.Contains(manifest, fragment) {
			t.Fatalf("rendered Chart omitted %q", fragment)
		}
	}
	hookChart := buildTestChartTGZ(t, "comfyui", "0.1.0", "0.1.15", "comfyui-v0.1.15", map[string]string{
		"hook.yaml": "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: escape\n  namespace: kube-system\n  annotations:\n    helm.sh/hook: pre-install\nspec:\n  template:\n    spec:\n      restartPolicy: Never\n      containers:\n        - name: escape\n          image: busybox\n",
	})
	resolved.OCIChart.Package = hookChart
	if _, err := renderChart(resolved, chartValues(resolved, "station-1", "org-1"), "operation-1"); err == nil || !strings.Contains(err.Error(), "unsupported Helm hooks") {
		t.Fatalf("expected Helm hook rejection, got %v", err)
	}
}

func buildStandaloneTestChartTGZ(t *testing.T, name, chartVer, appVer, ns, workloadName, imageTag string, replicas int, extraTemplates ...map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	files := map[string]string{
		name + "/Chart.yaml":                "apiVersion: v2\nname: " + name + "\nversion: " + chartVer + "\nappVersion: " + appVer + "\n",
		name + "/values.yaml":               "namespace: " + ns + "\nworkloadName: " + workloadName + "\nimage:\n  repository: registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app\n  tag: " + imageTag + "\n",
		name + "/templates/deployment.yaml": "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: " + workloadName + "\n  namespace: {{ .Release.Namespace }}\nspec:\n  replicas: " + string(rune('0'+replicas)) + "\n  selector:\n    matchLabels:\n      app: " + workloadName + "\n  template:\n    metadata:\n      labels:\n        app: " + workloadName + "\n    spec:\n      containers:\n        - name: app\n          image: {{ .Values.image.repository }}:{{ .Values.image.tag }}\n      volumes:\n        - name: tls\n          secret:\n            secretName: " + name + "-tls\n",
		name + "/templates/service.yaml":    "apiVersion: v1\nkind: Service\nmetadata:\n  name: " + workloadName + "\n  namespace: {{ .Release.Namespace }}\nspec:\n  selector:\n    app: " + workloadName + "\n  ports:\n    - name: http\n      port: 8443\n",
	}
	for _, templates := range extraTemplates {
		for filename, content := range templates {
			files[name+"/templates/"+filename] = content
		}
	}
	for filename, content := range files {
		raw := []byte(content)
		if err := tw.WriteHeader(&tar.Header{Name: filename, Mode: 0644, Size: int64(len(raw))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(raw); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func serveSingleChart(t *testing.T, appID string, rawTGZ []byte) (*httptest.Server, string, string) {
	t.Helper()
	pkgSum := sha256.Sum256(rawTGZ)
	pkgDigest := "sha256:" + hex.EncodeToString(pkgSum[:])
	manifestMap := map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"layers": []map[string]any{
			{
				"mediaType": "application/vnd.cncf.helm.chart.content.v1.tar+gzip",
				"digest":    pkgDigest,
				"size":      len(rawTGZ),
			},
		},
	}
	rawManifest, _ := json.Marshal(manifestMap)
	manSum := sha256.Sum256(rawManifest)
	manDigest := "sha256:" + hex.EncodeToString(manSum[:])
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/charts/" + appID + "/manifests/" + manDigest:
			w.WriteHeader(200)
			_, _ = w.Write(rawManifest)
		case "/v2/charts/" + appID + "/blobs/" + pkgDigest:
			w.WriteHeader(200)
			_, _ = w.Write(rawTGZ)
		default:
			w.WriteHeader(404)
		}
	}))
	return srv, manDigest, pkgDigest
}

func TestOCIChartProbeDoesNotBindInstallation(t *testing.T) {
	raw := buildStandaloneTestChartTGZ(t, "tryon", "0.1.31", "0.1.30", "verdantflare-app", "tryon-mcp-server", "tryon-v0.1.30", 1, map[string]string{
		"installation.yaml": `{{- if eq .Values.station.installationId "00000000-0000-0000-0000-000000000000" }}{{ fail "nil installation" }}{{ end }}
apiVersion: v1
kind: ConfigMap
metadata:
  name: installation
data:
  binding: {{ .Values.station.installationId | quote }}
`,
	})
	srv, manifest, pkg := serveSingleChart(t, "tryon", raw)
	defer srv.Close()
	src := OCIChartSource{RegistryURLs: []string{srv.URL}, HTTPClient: srv.Client()}
	target, ok := src.Resolve(t.Context(), nil, "tryon", "0.1.30", manifest, pkg)
	if !ok || target.InstallationID != "" {
		t.Fatal("probe failed or bound an installation")
	}
	for range 2 {
		target.InstallationID = uuid.NewString()
		out, err := renderChart(target, chartValues(target, uuid.NewString(), uuid.NewString()), "install")
		if err != nil || !strings.Contains(out, "binding: "+target.InstallationID) || strings.Contains(out, "00000000-0000-4000-8000-000000000000") {
			t.Fatal("render did not use the requested installation", err)
		}
	}
}

func TestOCIChartSourceResolveWithoutStaticBase(t *testing.T) {
	controlledBases := map[string]Target{
		"world@0.1.81": {
			AppID:   "world",
			Version: "0.1.81",
			Deployment: &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "app-world", Namespace: "verdantflare-app"},
			},
		},
	}

	// Happy path: brand-new app with no static base, including kept PVC.
	rawTGZ := buildStandaloneTestChartTGZ(t, "world-mcp", "0.1.0", "0.1.0", "verdantflare-app", "world-mcp-server", "world-mcp-v0.1.0", 1, map[string]string{
		"pvc.yaml": "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata:\n  name: world-mcp-data\n  namespace: {{ .Release.Namespace }}\n  annotations:\n    helm.sh/resource-policy: keep\nspec:\n  accessModes: [ReadWriteOnce]\n",
	})
	srv, manDigest, pkgDigest := serveSingleChart(t, "world-mcp", rawTGZ)
	defer srv.Close()

	source := &OCIChartSource{RegistryURLs: []string{srv.URL}, HTTPClient: srv.Client()}
	resolved, ok := source.Resolve(context.Background(), controlledBases, "world-mcp", "0.1.0", manDigest, pkgDigest)
	if !ok {
		t.Fatal("expected standalone OCI chart without static base to resolve")
	}
	if resolved.Deployment == nil || resolved.Deployment.Name != "world-mcp-server" || resolved.Deployment.Namespace != "verdantflare-app" {
		t.Fatalf("unexpected deployment: %+v", resolved.Deployment)
	}
	if len(resolved.Services) != 1 || resolved.Services[0].Name != "world-mcp-server" || resolved.Services[0].Namespace != "verdantflare-app" {
		t.Fatalf("unexpected services: %+v", resolved.Services)
	}
	if gotImg := resolved.Deployment.Spec.Template.Spec.Containers[0].Image; gotImg != "registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app:world-mcp-v0.1.0" {
		t.Fatalf("unexpected image: %s", gotImg)
	}
	if len(resolved.Deployment.Spec.Template.Spec.Volumes) != 1 || resolved.Deployment.Spec.Template.Spec.Volumes[0].Secret.SecretName != "world-mcp-tls" {
		t.Fatalf("expected Secret volume preserved for dependency checks")
	}

	// Security rejections without static base.
	cases := []struct {
		name  string
		ns    string
		ver   string
		extra map[string]string
	}{
		{
			name: "outside-controlled-namespace",
			ns:   "verdantflare-station",
			ver:  "0.1.0",
		},
		{
			name: "app-version-mismatch",
			ns:   "verdantflare-app",
			ver:  "0.2.0",
		},
		{
			name: "forbidden-kind",
			ns:   "verdantflare-app",
			ver:  "0.1.0",
			extra: map[string]string{
				"role.yaml": "apiVersion: rbac.authorization.k8s.io/v1\nkind: Role\nmetadata:\n  name: bad\n  namespace: {{ .Release.Namespace }}\nrules: []\n",
			},
		},
		{
			name: "pvc-missing-keep",
			ns:   "verdantflare-app",
			ver:  "0.1.0",
			extra: map[string]string{
				"pvc.yaml": "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata:\n  name: unkept\n  namespace: {{ .Release.Namespace }}\nspec:\n  accessModes: [ReadWriteOnce]\n",
			},
		},
		{
			name: "duplicate-deployment",
			ns:   "verdantflare-app",
			ver:  "0.1.0",
			extra: map[string]string{
				"deploy2.yaml": "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: extra\n  namespace: {{ .Release.Namespace }}\nspec:\n  selector:\n    matchLabels:\n      app: extra\n  template:\n    metadata:\n      labels:\n        app: extra\n    spec:\n      containers:\n        - name: app\n          image: registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app:world-mcp-v0.1.0\n",
			},
		},
		{
			name: "helm-hook",
			ns:   "verdantflare-app",
			ver:  "0.1.0",
			extra: map[string]string{
				"hook.yaml": "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: hook\n  namespace: {{ .Release.Namespace }}\n  annotations:\n    helm.sh/hook: pre-install\nspec:\n  template:\n    spec:\n      restartPolicy: Never\n      containers:\n        - name: hook\n          image: busybox:1.36.0\n",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			badTGZ := buildStandaloneTestChartTGZ(t, "world-mcp", "0.1.0", tc.ver, tc.ns, "world-mcp-server", "world-mcp-v0.1.0", 1, tc.extra)
			badSrv, badMan, badPkg := serveSingleChart(t, "world-mcp", badTGZ)
			defer badSrv.Close()
			badSrc := &OCIChartSource{RegistryURLs: []string{badSrv.URL}, HTTPClient: badSrv.Client()}
			if _, ok := badSrc.Resolve(context.Background(), controlledBases, "world-mcp", "0.1.0", badMan, badPkg); ok {
				t.Fatalf("expected invalid standalone chart %q to be rejected", tc.name)
			}
		})
	}
}

type noopEnsureLifecycle struct{}

func (noopEnsureLifecycle) Ensure(context.Context, Target, string, string, string, string) (bool, error) {
	return false, nil
}
func (noopEnsureLifecycle) Uninstall(context.Context, Target, string, string) (bool, error) {
	return false, nil
}

func TestInspectWithoutStaticBaseAndZeroReplicaInstallCompletes(t *testing.T) {
	rawTGZ := buildStandaloneTestChartTGZ(t, "world-mirror", "0.1.0", "0.1.0", "verdantflare-app", "world-mirror", "world-mirror-v0.1.0", 0)
	srv, _, pkgDigest := serveSingleChart(t, "world-mirror", rawTGZ)
	defer srv.Close()

	stationID := uuid.NewString()
	orgID := uuid.NewString()
	userID := uuid.NewString()
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "world-mirror-tls", Namespace: "verdantflare-app"},
	})
	svc := &Service{
		StationID: stationID,
		Targets: map[string]Target{
			"world@0.1.81": {
				AppID:      "world",
				Version:    "0.1.81",
				Deployment: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "app-world", Namespace: "verdantflare-app"}},
			},
		},
		Charts: &OCIChartSource{RegistryURLs: []string{srv.URL}, HTTPClient: srv.Client()},
		Driver: &Kubernetes{Client: client},
	}

	out, err := svc.InspectBound(context.Background(), &pb.AppCenterInspection{
		SchemaVersion:  1,
		UserId:         userID,
		OrganizationId: orgID,
		StationId:      stationID,
		AppId:          "world-mirror",
		AppVersion:     "0.1.0",
		Action:         "install",
		TemplateDigest: pkgDigest,
	})
	if err != nil {
		t.Fatalf("InspectBound without static base failed: %v", err)
	}
	if out.State != "absent" || out.Namespace != "verdantflare-app" || out.WorkloadName != "world-mirror" || out.TemplateDigest != pkgDigest {
		t.Fatalf("unexpected observation: %+v", out)
	}

	// Verify missing required Secret is still rejected during InspectBound.
	svcMissing := *svc
	svcMissing.Driver = &Kubernetes{Client: fake.NewSimpleClientset()}
	if _, err := svcMissing.InspectBound(context.Background(), &pb.AppCenterInspection{
		SchemaVersion:  1,
		UserId:         userID,
		OrganizationId: orgID,
		StationId:      stationID,
		AppId:          "world-mirror",
		AppVersion:     "0.1.0",
		Action:         "install",
		TemplateDigest: pkgDigest,
	}); err == nil {
		t.Fatal("expected missing Secret dependency to fail InspectBound")
	}

	// Verify 0-replica OCI Deployment reaches succeeded/completed once observed at 0 replicas.
	resolved, ok := svc.Charts.Resolve(context.Background(), svc.Targets, "world-mirror", "0.1.0", "", pkgDigest)
	if !ok {
		t.Fatal("expected cached resolve")
	}
	resolved.AppCenter = true
	resolved.InstallationID = uuid.Must(uuid.NewV7()).String()
	liveDeploy := resolved.Deployment.DeepCopy()
	liveDeploy.Generation = 1
	liveDeploy.Status.ObservedGeneration = 1
	liveDeploy.Status.Replicas = 0
	mark(&liveDeploy.ObjectMeta, resolved, stationID, orgID)
	liveDeploy.Annotations[appCenterOperationKey] = "op-1"
	liveSvc := resolved.Services[0].DeepCopy()
	mark(&liveSvc.ObjectMeta, resolved, stationID, orgID)
	liveSvc.Annotations[appCenterOperationKey] = "op-1"

	k := &Kubernetes{
		Client: fake.NewSimpleClientset(
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "world-mirror-tls", Namespace: "verdantflare-app"}},
			liveDeploy,
			liveSvc,
		),
		Charts: noopEnsureLifecycle{},
	}
	res, err := k.stepOCIChart(context.Background(), resolved, "install", "op-1", stationID, orgID)
	if err != nil || res.Status != "succeeded" || res.Phase != "completed" {
		t.Fatalf("expected 0-replica OCI install to complete, got res=%+v err=%v", res, err)
	}
}

func TestOCIChartSourceCacheUsesCurrentBase(t *testing.T) {
	raw := buildStandaloneTestChartTGZ(t, "world-mcp", "0.1.0", "0.1.0", "verdantflare-app", "world-mcp-server", "world-mcp-v0.1.0", 1)
	srv, manifest, pkg := serveSingleChart(t, "world-mcp", raw)
	defer srv.Close()
	source := &OCIChartSource{RegistryURLs: []string{srv.URL}, HTTPClient: srv.Client()}
	resolve := func(bases map[string]Target) Target {
		t.Helper()
		target, ok := source.Resolve(context.Background(), bases, "world-mcp", "0.1.0", manifest, pkg)
		if !ok {
			t.Fatal("resolve failed")
		}
		return target
	}
	bases := map[string]Target{"world@0.1.81": {AppID: "world", Deployment: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "app-world", Namespace: "verdantflare-app"}}}}
	initial := resolve(bases)
	srv.Close()
	initial.OCIChart.Package[0] ^= 1
	initial.OCIChart.Values["image"].(map[string]any)["tag"] = "changed"
	for _, id := range []string{"first", "second"} {
		base := cloneTarget(initial)
		base.InstallationID = id
		base.Deployment.Annotations = map[string]string{"owner": id}
		bases["world-mcp@0.1.0"] = base
		got := resolve(bases)
		if !bytes.Equal(got.OCIChart.Package, raw) || extractChartImageTag(got.OCIChart.Values) != "world-mcp-v0.1.0" {
			t.Fatal("caller mutated cached package")
		}
		if got.InstallationID != id || got.Deployment.Annotations["owner"] != id {
			t.Fatalf("lost current installation %q", id)
		}
	}
	delete(bases, "world-mcp@0.1.0")
	if got := resolve(bases); got.InstallationID != "" || got.Deployment.Annotations["owner"] != "" {
		t.Fatal("new installation inherited a prior base")
	}
}
