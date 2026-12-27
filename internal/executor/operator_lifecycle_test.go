package executor

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/kube"
	"helm.sh/helm/v3/pkg/release"
	"helm.sh/helm/v3/pkg/storage"
	"helm.sh/helm/v3/pkg/storage/driver"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/cli-runtime/pkg/resource"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	restfake "k8s.io/client-go/rest/fake"
)

type operatorHelmKube struct {
	kube.Interface
	client *fake.Clientset
	sas    map[string]*corev1.ServiceAccount
}

func (k *operatorHelmKube) IsReachable() error { return nil }

func (k *operatorHelmKube) Build(reader io.Reader, _ bool) (kube.ResourceList, error) {
	var list kube.ResourceList
	decoder := utilyaml.NewYAMLOrJSONDecoder(reader, 4096)
	plurals := map[string]string{
		"Deployment":            "deployments",
		"Service":               "services",
		"ServiceAccount":        "serviceaccounts",
		"ConfigMap":             "configmaps",
		"NetworkPolicy":         "networkpolicies",
		"PersistentVolumeClaim": "persistentvolumeclaims",
	}
	for {
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		if len(strings.TrimSpace(string(raw))) == 0 || string(raw) == "null" {
			continue
		}
		obj, gvk, err := scheme.Codecs.UniversalDeserializer().Decode(raw, nil, nil)
		if err != nil {
			return nil, err
		}
		acc, _ := meta.Accessor(obj)
		ns, name := acc.GetNamespace(), acc.GetName()
		kind := gvk.Kind
		rc := &restfake.RESTClient{
			GroupVersion:         gvk.GroupVersion(),
			VersionedAPIPath:     "/apis",
			NegotiatedSerializer: scheme.Codecs.WithoutConversion(),
			Client: restfake.CreateHTTPClient(func(*http.Request) (*http.Response, error) {
				var live runtime.Object
				switch kind {
				case "Deployment":
					if d, e := k.client.AppsV1().Deployments(ns).Get(context.Background(), name, metav1.GetOptions{}); e == nil {
						cp := d.DeepCopy()
						cp.APIVersion, cp.Kind = "apps/v1", "Deployment"
						live = cp
					}
				case "Service":
					if s, e := k.client.CoreV1().Services(ns).Get(context.Background(), name, metav1.GetOptions{}); e == nil {
						cp := s.DeepCopy()
						cp.APIVersion, cp.Kind = "v1", "Service"
						live = cp
					}
				case "ServiceAccount":
					if sa := k.sas[ns+"/"+name]; sa != nil {
						cp := sa.DeepCopy()
						cp.APIVersion, cp.Kind = "v1", "ServiceAccount"
						live = cp
					}
				}
				if live == nil {
					return &http.Response{
						StatusCode: 404,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)),
					}, nil
				}
				body, _ := json.Marshal(live)
				return &http.Response{
					StatusCode: 200,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(string(body))),
				}, nil
			}),
		}
		list = append(list, &resource.Info{
			Object:    obj,
			Client:    rc,
			Name:      name,
			Namespace: ns,
			Mapping: &meta.RESTMapping{
				Resource:         schema.GroupVersionResource{Group: gvk.Group, Version: gvk.Version, Resource: plurals[kind]},
				GroupVersionKind: *gvk,
				Scope:            meta.RESTScopeNamespace,
			},
		})
	}
	return list, nil
}

func (k *operatorHelmKube) Update(_, target kube.ResourceList, _ bool) (*kube.Result, error) {
	for _, info := range target {
		if err := k.applyObject(info.Object); err != nil {
			return nil, err
		}
	}
	return &kube.Result{}, nil
}

func (k *operatorHelmKube) applyObject(obj runtime.Object) error {
	ctx := context.Background()
	switch typed := obj.(type) {
	case *appsv1.Deployment:
		cp := typed.DeepCopy()
		existing, err := k.client.AppsV1().Deployments(cp.Namespace).Get(ctx, cp.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			if cp.UID == "" {
				cp.UID = types.UID(uuid.NewString())
			}
			_, err = k.client.AppsV1().Deployments(cp.Namespace).Create(ctx, cp, metav1.CreateOptions{})
			return err
		}
		if err != nil {
			return err
		}
		cp.UID = existing.UID
		cp.Status = existing.Status
		_, err = k.client.AppsV1().Deployments(cp.Namespace).Update(ctx, cp, metav1.UpdateOptions{})
		return err
	case *corev1.Service:
		cp := typed.DeepCopy()
		existing, err := k.client.CoreV1().Services(cp.Namespace).Get(ctx, cp.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			_, err = k.client.CoreV1().Services(cp.Namespace).Create(ctx, cp, metav1.CreateOptions{})
			return err
		}
		if err != nil {
			return err
		}
		cp.UID = existing.UID
		_, err = k.client.CoreV1().Services(cp.Namespace).Update(ctx, cp, metav1.UpdateOptions{})
		return err
	case *corev1.ServiceAccount:
		cp := typed.DeepCopy()
		k.sas[cp.Namespace+"/"+cp.Name] = cp
	}
	return nil
}

type operatorChartFixture struct {
	client         *fake.Clientset
	helmKube       *operatorHelmKube
	cfg            *action.Configuration
	mem            *driver.Memory
	stationID      string
	orgID          string
	userID         string
	installationID string
	controlUID     string
	appID          string
	namespace      string
	releases       map[string]struct {
		raw       []byte
		pkgDigest string
		manDigest string
	}
	srv          *httptest.Server
	rolledBackTo int
}

type operatorTestLifecycle struct {
	fix           *operatorChartFixture
	holdWorkloads map[string]bool
}

func (l *operatorTestLifecycle) InstalledOCIBase(_ context.Context, target Target, station, org string) (Target, error) {
	rel, err := l.fix.cfg.Releases.Last(target.AppID)
	if err != nil {
		return Target{}, err
	}
	return installedOCIBaseProof(l.fix.cfg, rel, target, station, org)
}

func (l *operatorTestLifecycle) Ensure(ctx context.Context, t Target, actionName, operation, station, org string) (bool, error) {
	vals := chartValues(t, station, org)
	ch, err := loader.LoadArchive(strings.NewReader(string(t.OCIChart.Package)))
	if err != nil {
		return false, err
	}
	current, err := l.fix.cfg.Releases.Last(t.AppID)
	if err != nil {
		return false, err
	}
	if current.Manifest != "" {
		present, pErr := releaseResourcesPresent(l.fix.cfg, current)
		if pErr != nil {
			return false, pErr
		}
		if sameReleaseTarget(current, t.OCIChart.PackageDigest, vals) && present {
			return false, nil
		}
	}
	manifest, err := renderChart(t, vals, operation)
	if err != nil {
		return false, err
	}
	nextRev := current.Version + 1
	current.Info.Status = release.StatusSuperseded
	_ = l.fix.cfg.Releases.Update(current)
	nextRel := &release.Release{
		Name:      t.AppID,
		Namespace: t.Deployment.Namespace,
		Version:   nextRev,
		Chart:     ch,
		Config:    vals,
		Manifest:  manifest,
		Info:      &release.Info{Status: release.StatusDeployed},
	}
	if err := l.fix.cfg.Releases.Create(nextRel); err != nil {
		return false, err
	}
	l.fix.applyManifestToFakeCluster(manifest, int64(nextRev))
	return true, nil
}

type failedRollbackLifecycle struct{ *operatorTestLifecycle }

func (failedRollbackLifecycle) RollbackUpgrade(context.Context, Target, string, string) error {
	return fmt.Errorf("internal release history detail")
}

func (l *operatorTestLifecycle) RollbackUpgrade(_ context.Context, t Target, station, org string) error {
	current, err := l.fix.cfg.Releases.Last(t.AppID)
	if err != nil {
		return err
	}
	if current.Version <= 1 || !releaseBoundToInstallation(current, t, station, org) || releasePackageDigest(current) != t.OCIChart.PackageDigest {
		return nil
	}
	prev, err := l.fix.cfg.Releases.Get(t.AppID, current.Version-1)
	if err != nil {
		return err
	}
	rb := action.NewRollback(l.fix.cfg)
	rb.Version = prev.Version
	rb.DisableHooks = true
	rb.Wait = false
	if err := rb.Run(t.AppID); err != nil {
		return err
	}
	l.fix.rolledBackTo = prev.Version
	// Fake clientset Update in operatorHelmKube preserves Status conditions; clear ProgressDeadlineExceeded as real ReplicaSet rollback does.
	if d, e := l.fix.client.AppsV1().Deployments(t.Deployment.Namespace).Get(context.Background(), t.Deployment.Name, metav1.GetOptions{}); e == nil {
		d.Status.Conditions = nil
		d.Status.ObservedGeneration = d.Generation
		d.Status.Replicas = 1
		d.Status.UpdatedReplicas = 1
		d.Status.ReadyReplicas = 1
		d.Status.AvailableReplicas = 1
		_, _ = l.fix.client.AppsV1().Deployments(t.Deployment.Namespace).UpdateStatus(context.Background(), d, metav1.UpdateOptions{})
	}
	return nil
}

func (l *operatorTestLifecycle) Uninstall(ctx context.Context, t Target, station, org string) (bool, error) {
	current, err := l.fix.cfg.Releases.Last(t.AppID)
	if err != nil {
		return false, nil
	}
	if current.Info != nil && current.Info.Status == release.StatusUninstalled {
		return false, nil
	}
	if !releaseBoundToInstallation(current, t, station, org) || !uninstallPackageAllowed(current, t) {
		return false, fmt.Errorf("Helm release differs from the bound installation")
	}
	if err := checkPVCRetention(current.Manifest); err != nil {
		return false, err
	}
	current.Info.Status = release.StatusUninstalled
	_ = l.fix.cfg.Releases.Update(current)
	resources, err := l.fix.helmKube.Build(strings.NewReader(current.Manifest), false)
	if err != nil {
		return false, err
	}
	for _, info := range resources {
		if l.holdWorkloads[info.Name] {
			continue
		}
		switch info.Mapping.GroupVersionKind.Kind {
		case "Deployment":
			_ = l.fix.client.AppsV1().Deployments(info.Namespace).Delete(ctx, info.Name, metav1.DeleteOptions{})
		case "Service":
			_ = l.fix.client.CoreV1().Services(info.Namespace).Delete(ctx, info.Name, metav1.DeleteOptions{})
		}
	}
	return true, nil
}

type subWorkloadSpec struct {
	name     string
	replicas int
}

func operatorDeploymentWithReplicas(saName, name, role, namespace, version string, replicas int) string {
	return fmt.Sprintf(`apiVersion: apps/v1
kind: Deployment
metadata:
  name: %s
  namespace: %s
  labels:
    app.kubernetes.io/name: %s
    verdantflare.ai/appcenter-service: %q
  annotations:
    verdantflare.ai/appcenter-service: %q
spec:
  replicas: %d
  selector:
    matchLabels:
      app.kubernetes.io/name: %s
  template:
    metadata:
      labels:
        app.kubernetes.io/name: %s
    spec:
      serviceAccountName: %s
      automountServiceAccountToken: false
      containers:
        - name: main
          image: registry.example.com/apps/%s:v%s
          ports:
            - name: http
              containerPort: 8080
`, name, namespace, name, role, role, replicas, name, name, saName, name, version)
}

func operatorServiceYAML(name, namespace string) string {
	return fmt.Sprintf(`apiVersion: v1
kind: Service
metadata:
  name: %s
  namespace: %s
spec:
  selector:
    app.kubernetes.io/name: %s
  ports:
    - name: http
      port: 8080
      targetPort: 8080
`, name, namespace, name)
}

func buildMultiDeploymentChartTGZ(t *testing.T, appID, version, namespace, controlName string, subs []subWorkloadSpec) []byte {
	t.Helper()
	files := map[string]string{
		appID + "/Chart.yaml":        fmt.Sprintf("apiVersion: v2\nname: %s\nversion: %s\nappVersion: %s\n", appID, version, version),
		appID + "/values.yaml":       fmt.Sprintf("appId: %s\nappVersion: %q\nnamespace: %s\n", appID, version, namespace),
		appID + "/templates/sa.yaml": fmt.Sprintf("apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: %s\n  namespace: %s\nautomountServiceAccountToken: false\n", appID, namespace),
		appID + "/templates/control.yaml": operatorDeploymentWithReplicas(appID, controlName, "true", namespace, version, 1) +
			"---\n" + operatorServiceYAML(controlName, namespace),
	}
	for i, sub := range subs {
		files[fmt.Sprintf("%s/templates/sub-%02d-%s.yaml", appID, i, sub.name)] =
			operatorDeploymentWithReplicas(appID, sub.name, "false", namespace, version, sub.replicas) +
				"---\n" + operatorServiceYAML(sub.name, namespace)
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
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

func newOperatorChartFixture(t *testing.T, appID, controlName string, subs []subWorkloadSpec, versions ...string) *operatorChartFixture {
	t.Helper()
	if len(versions) == 0 {
		versions = []string{"0.1.0"}
	}
	ns := "verdantflare-app"
	fix := &operatorChartFixture{
		client:         fake.NewSimpleClientset(),
		stationID:      uuid.NewString(),
		orgID:          uuid.NewString(),
		userID:         uuid.NewString(),
		installationID: uuid.Must(uuid.NewV7()).String(),
		controlUID:     uuid.NewString(),
		appID:          appID,
		namespace:      ns,
		releases: map[string]struct {
			raw       []byte
			pkgDigest string
			manDigest string
		}{},
	}
	for _, ver := range versions {
		raw := buildMultiDeploymentChartTGZ(t, appID, ver, ns, controlName, subs)
		sum := hashBytes(raw)
		pkgDigest := "sha256:" + hex.EncodeToString(sum[:])
		manifestJSON := fmt.Sprintf(`{"schemaVersion":2,"config":{"mediaType":"application/vnd.cncf.helm.config.v1+json","digest":%q,"size":2},"layers":[{"mediaType":"application/vnd.cncf.helm.chart.content.v1.tar+gzip","digest":%q,"size":%d}]}`,
			"sha256:"+strings.Repeat("1", 64), pkgDigest, len(raw))
		manSum := hashBytes([]byte(manifestJSON))
		manDigest := "sha256:" + hex.EncodeToString(manSum[:])
		fix.releases[ver] = struct {
			raw       []byte
			pkgDigest string
			manDigest string
		}{raw: raw, pkgDigest: pkgDigest, manDigest: manDigest}
	}
	fix.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, entry := range fix.releases {
			if strings.HasSuffix(r.URL.Path, "/manifests/"+entry.manDigest) || strings.HasSuffix(r.URL.Path, "/manifests/"+entry.pkgDigest) {
				manifestJSON := fmt.Sprintf(`{"schemaVersion":2,"config":{"mediaType":"application/vnd.cncf.helm.config.v1+json","digest":%q,"size":2},"layers":[{"mediaType":"application/vnd.cncf.helm.chart.content.v1.tar+gzip","digest":%q,"size":%d}]}`,
					"sha256:"+strings.Repeat("1", 64), entry.pkgDigest, len(entry.raw))
				w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
				_, _ = w.Write([]byte(manifestJSON))
				return
			}
			if strings.HasSuffix(r.URL.Path, "/blobs/"+entry.pkgDigest) {
				_, _ = w.Write(entry.raw)
				return
			}
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(fix.srv.Close)

	initVer := versions[0]
	initEntry := fix.releases[initVer]
	metaObj, err := parseChartArchive(initEntry.raw, appID, initEntry.manDigest, initEntry.pkgDigest)
	if err != nil {
		t.Fatal(err)
	}
	metaObj.Values["namespace"] = ns
	hashRaw, _ := hex.DecodeString(strings.TrimPrefix(initEntry.pkgDigest, "sha256:"))
	target, err := buildTargetFromOCIChart(metaObj, nil, appID, initVer, hashRaw)
	if err != nil {
		t.Fatal(err)
	}
	target.InstallationID = fix.installationID
	vals := chartValues(target, fix.stationID, fix.orgID)
	manifest, err := renderChart(target, vals, uuid.Must(uuid.NewV7()).String())
	if err != nil {
		t.Fatal(err)
	}
	ch, err := loader.LoadArchive(strings.NewReader(string(initEntry.raw)))
	if err != nil {
		t.Fatal(err)
	}

	fix.helmKube = &operatorHelmKube{client: fix.client, sas: map[string]*corev1.ServiceAccount{}}
	fix.mem = driver.NewMemory()
	fix.mem.SetNamespace(ns)
	store := storage.Init(fix.mem)
	fix.cfg = &action.Configuration{Releases: store, KubeClient: fix.helmKube, Log: func(string, ...interface{}) {}}
	if err := store.Create(&release.Release{
		Name:      appID,
		Namespace: ns,
		Version:   1,
		Chart:     ch,
		Config:    vals,
		Manifest:  manifest,
		Info:      &release.Info{Status: release.StatusDeployed},
	}); err != nil {
		t.Fatal(err)
	}
	fix.applyManifestToFakeCluster(manifest, 1)
	return fix
}

func (f *operatorChartFixture) applyManifestToFakeCluster(manifest string, generation int64) {
	resources, err := f.helmKube.Build(strings.NewReader(manifest), false)
	if err != nil {
		panic(err)
	}
	// Add subordinate Deployments BEFORE primary Deployment when created fresh so fake client List() returns subordinates first!
	var ordered []*resource.Info
	var primaries []*resource.Info
	for _, info := range resources {
		if info.Mapping.GroupVersionKind.Kind == "Deployment" && strings.HasSuffix(info.Name, "-control") {
			primaries = append(primaries, info)
		} else {
			ordered = append(ordered, info)
		}
	}
	ordered = append(ordered, primaries...)
	for _, info := range ordered {
		obj := info.Object.DeepCopyObject()
		acc, _ := meta.Accessor(obj)
		anns := acc.GetAnnotations()
		if anns == nil {
			anns = map[string]string{}
		}
		anns["meta.helm.sh/release-name"] = f.appID
		anns["meta.helm.sh/release-namespace"] = f.namespace
		acc.SetAnnotations(anns)
		lbls := acc.GetLabels()
		if lbls == nil {
			lbls = map[string]string{}
		}
		lbls["app.kubernetes.io/managed-by"] = "Helm"
		acc.SetLabels(lbls)
		acc.SetResourceVersion(fmt.Sprintf("%d", 10+generation))

		if d, ok := obj.(*appsv1.Deployment); ok {
			uid := types.UID(uuid.NewString())
			if strings.HasSuffix(d.Name, "-control") {
				uid = types.UID(f.controlUID)
			}
			d.UID = uid
			d.Generation = generation
			replicas := int32(1)
			if d.Spec.Replicas != nil {
				replicas = *d.Spec.Replicas
			}
			d.Status = appsv1.DeploymentStatus{
				ObservedGeneration: generation,
				Replicas:           replicas,
				UpdatedReplicas:    replicas,
				ReadyReplicas:      replicas,
				AvailableReplicas:  replicas,
			}
		}
		if err := f.helmKube.applyObject(obj); err != nil {
			panic(err)
		}
		if d, ok := obj.(*appsv1.Deployment); ok {
			live, _ := f.client.AppsV1().Deployments(d.Namespace).Get(context.Background(), d.Name, metav1.GetOptions{})
			live.Generation = generation
			live.Status = d.Status
			_, _ = f.client.AppsV1().Deployments(d.Namespace).UpdateStatus(context.Background(), live, metav1.UpdateOptions{})
		}
	}
}

func (f *operatorChartFixture) newService(lifecycle ChartLifecycle) (*Service, *Kubernetes) {
	k := &Kubernetes{Client: f.client, Charts: lifecycle}
	svc := &Service{
		StationID: f.stationID,
		// Only an unrelated registered target exists in static registry.json; the operator app itself is unregistered.
		Targets: map[string]Target{
			"world@0.1.81": {
				AppID:      "world",
				Version:    "0.1.81",
				Deployment: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "app-world", Namespace: f.namespace}},
			},
		},
		Charts: &OCIChartSource{RegistryURLs: []string{f.srv.URL}, HTTPClient: f.srv.Client()},
		Driver: k,
	}
	return svc, k
}

func (f *operatorChartFixture) settleDeployment(t *testing.T, name string) {
	t.Helper()
	d, err := f.client.AppsV1().Deployments(f.namespace).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	desired := int32(1)
	if d.Spec.Replicas != nil {
		desired = *d.Spec.Replicas
	}
	d.Generation++
	d.Status = appsv1.DeploymentStatus{
		ObservedGeneration: d.Generation,
		Replicas:           desired,
		UpdatedReplicas:    desired,
		ReadyReplicas:      desired,
		AvailableReplicas:  desired,
	}
	if _, err := f.client.AppsV1().Deployments(f.namespace).UpdateStatus(context.Background(), d, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestTwoDeploymentOperatorFullLifecycle(t *testing.T) {
	ctx := context.Background()
	// Subordinate "speech-cosyvoice3" sorts alphabetically BEFORE primary "speech-cosyvoice3-control" (exact 5090 B1 reproducer).
	fix := newOperatorChartFixture(t, "speech-cosyvoice3", "speech-cosyvoice3-control",
		[]subWorkloadSpec{{name: "speech-cosyvoice3", replicas: 0}},
		"0.1.1", "0.1.2", "0.1.3",
	)
	lc := &operatorTestLifecycle{fix: fix, holdWorkloads: map[string]bool{}}
	svc, driver := fix.newService(lc)
	v1 := fix.releases["0.1.1"]

	inspect := func(actionName, ver, tplDigest string) (*pb.AppCenterObservation, error) {
		return svc.InspectBound(ctx, &pb.AppCenterInspection{
			SchemaVersion:  1,
			UserId:         fix.userID,
			OrganizationId: fix.orgID,
			StationId:      fix.stationID,
			AppId:          fix.appID,
			AppVersion:     ver,
			Action:         actionName,
			InstallationId: fix.installationID,
			TemplateDigest: tplDigest,
		})
	}
	boundTarget := func(actionName, ver, tplDigest, uid string) Target {
		in := &pb.AppRequest{
			AppId:          fix.appID,
			AppVersion:     ver,
			InstallationId: fix.installationID,
			StationId:      fix.stationID,
			OrganizationId: fix.orgID,
			Action:         actionName,
		}
		guard := &pb.AppCenterGuard{SchemaVersion: 1, WorkloadUid: uid, TemplateDigest: tplDigest}
		bases, err := svc.protectedBases(ctx, in, guard)
		if err != nil {
			t.Fatalf("protectedBases(%s) failed: %v", actionName, err)
		}
		resolved, ok := svc.Charts.Resolve(ctx, bases, fix.appID, ver, "", tplDigest)
		if !ok {
			t.Fatalf("OCI Resolve(%s) failed", actionName)
		}
		bt, err := bindAppCenterTarget(resolved, in, guard)
		if err != nil {
			t.Fatalf("bindAppCenterTarget(%s) failed: %v", actionName, err)
		}
		return bt
	}

	// 1. InspectBound(stop) when subordinate GPU Deployment is cold (0 replicas) AND after warming to 1 replica via :5056 lease.
	obs, err := inspect("stop", "0.1.1", v1.pkgDigest)
	if err != nil || obs.State != "running" || obs.WorkloadName != "speech-cosyvoice3-control" || obs.WorkloadUid != fix.controlUID {
		t.Fatalf("InspectBound(stop, cold) failed: obs=%+v err=%v", obs, err)
	}

	// Simulate operator-engine ScaleInference warming subordinate GPU engine to 1 replica, plus an active owned GPU Job.
	subDeploy, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, "speech-cosyvoice3", metav1.GetOptions{})
	one := int32(1)
	subDeploy.Spec.Replicas = &one
	if _, err := fix.client.AppsV1().Deployments(fix.namespace).Update(ctx, subDeploy, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	fix.settleDeployment(t, "speech-cosyvoice3")

	obs, err = inspect("stop", "0.1.1", v1.pkgDigest)
	if err != nil || obs.State != "running" || obs.WorkloadUid != fix.controlUID {
		t.Fatalf("InspectBound(stop, warmed subordinate) failed: obs=%+v err=%v", obs, err)
	}

	// Unauthorized manual scale (2 replicas) on subordinate must still be rejected as drift.
	two := int32(2)
	subDeploy, _ = fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, "speech-cosyvoice3", metav1.GetOptions{})
	subDeploy.Spec.Replicas = &two
	_, _ = fix.client.AppsV1().Deployments(fix.namespace).Update(ctx, subDeploy, metav1.UpdateOptions{})
	if _, err := inspect("stop", "0.1.1", v1.pkgDigest); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected arbitrary 2-replica scale on subordinate to fail closed, got %v", err)
	}
	subDeploy.Spec.Replicas = &one
	_, _ = fix.client.AppsV1().Deployments(fix.namespace).Update(ctx, subDeploy, metav1.UpdateOptions{})
	fix.settleDeployment(t, "speech-cosyvoice3")

	// Add an active in-flight Job owned by this installation (D2: Stop waits for active Job settlement without force-killing it).
	activeJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "speech-cosyvoice3-task1",
			Namespace:   fix.namespace,
			Labels:      map[string]string{appKey: fix.appID},
			Annotations: map[string]string{installationKey: fix.installationID},
		},
		Status: batchv1.JobStatus{Active: 1},
	}
	if _, err := fix.client.BatchV1().Jobs(fix.namespace).Create(ctx, activeJob, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// 2. Stop: D2 keeps both workloads serving the active Job, then scales BOTH
	// primary control plane AND warmed subordinate GPU Deployment to 0.
	stopOp := uuid.Must(uuid.NewV7()).String()
	stopTarget := boundTarget("stop", "0.1.1", v1.pkgDigest, obs.WorkloadUid)
	rawBinding, encErr := encodeAppCenterTarget(stopTarget)
	if encErr != nil || len(rawBinding) == 0 {
		t.Fatalf("encodeAppCenterTarget failed: %v", encErr)
	}
	decodedTarget, decErr := decodeAppCenterTarget(rawBinding, fix.appID, "0.1.1", stopTarget.Hash[:])
	if decErr != nil || len(decodedTarget.SubordinateDeployments) != 1 || *decodedTarget.SubordinateDeployments[0].Spec.Replicas != 0 {
		t.Fatalf("decodeAppCenterTarget lost subordinate replica expectation: %+v err=%v", decodedTarget.SubordinateDeployments, decErr)
	}

	res, err := driver.Step(ctx, stopTarget, "stop", stopOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "running" || res.Phase != "stopping" {
		t.Fatalf("expected stop poll 1 running/stopping, got %+v err=%v", res, err)
	}
	// While the D2 in-flight Job is active, Stop keeps its workloads.
	for _, name := range []string{"speech-cosyvoice3-control", "speech-cosyvoice3"} {
		d, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, name, metav1.GetOptions{})
		if d.Spec.Replicas != nil && *d.Spec.Replicas == 0 {
			t.Fatalf("Stop scaled %s to 0 while a D2 Job was still active", name)
		}
	}
	activeJob.Status.Active = 0
	activeJob.Status.Succeeded = 1
	_, _ = fix.client.BatchV1().Jobs(fix.namespace).UpdateStatus(ctx, activeJob, metav1.UpdateOptions{})

	res, err = driver.Step(ctx, stopTarget, "stop", stopOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "running" || res.Phase != "stopping" {
		t.Fatalf("expected stop poll 2 running/stopping, got %+v err=%v", res, err)
	}
	for _, name := range []string{"speech-cosyvoice3-control", "speech-cosyvoice3"} {
		d, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, name, metav1.GetOptions{})
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 0 {
			t.Fatalf("Stop did not scale %s to 0 (got %v)", name, d.Spec.Replicas)
		}
	}
	fix.settleDeployment(t, "speech-cosyvoice3-control")
	fix.settleDeployment(t, "speech-cosyvoice3")

	res, err = driver.Step(ctx, stopTarget, "stop", stopOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("Stop did not complete after workload + Job settlement: %+v err=%v", res, err)
	}

	// 3. Start: must restore primary control plane to 1 replica while keeping on-demand GPU subordinate strictly at 0 replicas!
	// Also verify Start is rejected if subordinate is still terminating (Status.Replicas == 1).
	subDeploy, _ = fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, "speech-cosyvoice3", metav1.GetOptions{})
	subDeploy.Status.Replicas = 1
	_, _ = fix.client.AppsV1().Deployments(fix.namespace).UpdateStatus(ctx, subDeploy, metav1.UpdateOptions{})
	if _, err := inspect("start", "0.1.1", v1.pkgDigest); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Start accepted while subordinate GPU pod was still terminating: %v", err)
	}
	fix.settleDeployment(t, "speech-cosyvoice3")

	obs, err = inspect("start", "0.1.1", v1.pkgDigest)
	if err != nil || obs.State != "stopped" || obs.WorkloadUid != fix.controlUID {
		t.Fatalf("InspectBound(start) failed: obs=%+v err=%v", obs, err)
	}
	startOp := uuid.Must(uuid.NewV7()).String()
	startTarget := boundTarget("start", "0.1.1", v1.pkgDigest, obs.WorkloadUid)
	res, err = driver.Step(ctx, startTarget, "start", startOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "running" || res.Phase != "starting" {
		t.Fatalf("Start poll 1 failed: %+v err=%v", res, err)
	}
	subAfterStart, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, "speech-cosyvoice3", metav1.GetOptions{})
	if subAfterStart.Spec.Replicas == nil || *subAfterStart.Spec.Replicas != 0 {
		t.Fatalf("CRITICAL: Start wrongly woke 0-replica GPU subordinate Deployment to %v replicas!", subAfterStart.Spec.Replicas)
	}
	fix.settleDeployment(t, "speech-cosyvoice3-control")
	res, err = driver.Step(ctx, startTarget, "start", startOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("Start poll 2 did not complete: %+v err=%v", res, err)
	}
	subAfterStart, _ = fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, "speech-cosyvoice3", metav1.GetOptions{})
	if subAfterStart.Spec.Replicas == nil || *subAfterStart.Spec.Replicas != 0 || subAfterStart.Status.Replicas != 0 {
		t.Fatalf("Subordinate GPU Deployment did not stay at 0 replicas after Start completion: %+v", subAfterStart.Status)
	}

	// 4. Restart: cleanly restarts primary control plane without waking subordinate GPU Deployment or triggering multi-Deployment conflict.
	obs, err = inspect("restart", "0.1.1", v1.pkgDigest)
	if err != nil || obs.State != "running" {
		t.Fatalf("InspectBound(restart) failed: %+v err=%v", obs, err)
	}
	restartOp := uuid.Must(uuid.NewV7()).String()
	restartTarget := boundTarget("restart", "0.1.1", v1.pkgDigest, obs.WorkloadUid)
	res, err = driver.Step(ctx, restartTarget, "restart", restartOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "running" {
		t.Fatalf("Restart poll 1 failed: %+v err=%v", res, err)
	}
	fix.settleDeployment(t, "speech-cosyvoice3-control")
	res, err = driver.Step(ctx, restartTarget, "restart", restartOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("Restart poll 2 did not complete: %+v err=%v", res, err)
	}
	subAfterRestart, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, "speech-cosyvoice3", metav1.GetOptions{})
	if *subAfterRestart.Spec.Replicas != 0 {
		t.Fatalf("Restart woke 0-replica GPU subordinate: %d", *subAfterRestart.Spec.Replicas)
	}

	// 5. Upgrade: faulty canary 0.1.2 fails rollout (ProgressDeadlineExceeded) -> rolls back to 0.1.1; then healthy upgrade to 0.1.3 succeeds.
	v2 := fix.releases["0.1.2"]
	obs, err = inspect("upgrade", "0.1.2", v2.pkgDigest)
	if err != nil || obs.State != "running" || obs.WorkloadUid != fix.controlUID {
		t.Fatalf("InspectBound(upgrade -> 0.1.2) failed after restart marker: obs=%+v err=%v", obs, err)
	}
	upgFailOp := uuid.Must(uuid.NewV7()).String()
	upgFailTarget := boundTarget("upgrade", "0.1.2", v2.pkgDigest, obs.WorkloadUid)
	res, err = driver.Step(ctx, upgFailTarget, "upgrade", upgFailOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "running" {
		t.Fatalf("Upgrade 0.1.2 poll 1 failed: %+v err=%v", res, err)
	}
	// Inject ProgressDeadlineExceeded on canary 0.1.2 control plane.
	ctrlDeploy, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, "speech-cosyvoice3-control", metav1.GetOptions{})
	ctrlDeploy.Status.AvailableReplicas = 0
	ctrlDeploy.Status.ReadyReplicas = 0
	ctrlDeploy.Status.Conditions = []appsv1.DeploymentCondition{{
		Type:   appsv1.DeploymentProgressing,
		Status: corev1.ConditionFalse,
		Reason: "ProgressDeadlineExceeded",
	}}
	_, _ = fix.client.AppsV1().Deployments(fix.namespace).UpdateStatus(ctx, ctrlDeploy, metav1.UpdateOptions{})
	// Verify degraded/startup-timeout Deployment (AvailableReplicas=0, Spec.Replicas=1) still admits restart/upgrade/delete in InspectBound!
	if degradedObs, dErr := inspect("restart", "0.1.2", v2.pkgDigest); dErr != nil || degradedObs.State != "running" {
		t.Fatalf("Degraded canary Deployment rejected InspectBound(restart): obs=%+v err=%v", degradedObs, dErr)
	}

	driver.Charts = failedRollbackLifecycle{lc}
	res, err = driver.Step(ctx, upgFailTarget, "upgrade", upgFailOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "failed" || res.Code != "SERVICE_UNAVAILABLE" ||
		res.Message != "Chart workload rollout and automatic rollback failed" || fix.rolledBackTo != 0 {
		t.Fatalf("expected sanitized rollback failure, got %+v err=%v", res, err)
	}
	driver.Charts = lc
	res, err = driver.Step(ctx, upgFailTarget, "upgrade", upgFailOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "failed" || res.Code != "SERVICE_UNAVAILABLE" || fix.rolledBackTo != 1 {
		t.Fatalf("Expected failed canary upgrade to roll back to rev 1, got res=%+v err=%v rolledBackTo=%d", res, err, fix.rolledBackTo)
	}
	// Verify 0.1.1 is cleanly restored in Helm & K8s and immediately usable for healthy upgrade -> 0.1.3!
	v3 := fix.releases["0.1.3"]
	obs, err = inspect("upgrade", "0.1.3", v3.pkgDigest)
	if err != nil || obs.State != "running" {
		t.Fatalf("InspectBound(upgrade -> 0.1.3) after rollback failed: %+v err=%v", obs, err)
	}
	upgOkOp := uuid.Must(uuid.NewV7()).String()
	upgOkTarget := boundTarget("upgrade", "0.1.3", v3.pkgDigest, obs.WorkloadUid)
	res, err = driver.Step(ctx, upgOkTarget, "upgrade", upgOkOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "running" {
		t.Fatalf("Upgrade 0.1.3 poll 1 failed: %+v err=%v", res, err)
	}
	res, err = driver.Step(ctx, upgOkTarget, "upgrade", upgOkOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("Upgrade 0.1.3 poll 2 did not succeed: %+v err=%v", res, err)
	}

	// 6. Remove (delete): must wait until BOTH primary and subordinate Deployments are gone before reporting succeeded (protecting purgeData=false/true).
	obs, err = inspect("delete", "0.1.3", v3.pkgDigest)
	if err != nil || obs.State != "running" {
		t.Fatalf("InspectBound(delete) failed: %+v err=%v", obs, err)
	}
	delOp := uuid.Must(uuid.NewV7()).String()
	delTarget := boundTarget("delete", "0.1.3", v3.pkgDigest, obs.WorkloadUid)
	// Hold subordinate Deployment with DeletionTimestamp != nil on first post-uninstall poll to prove stepOCIChartDelete waits for subordinate termination!
	lc.holdWorkloads["speech-cosyvoice3"] = true
	res, err = driver.Step(ctx, delTarget, "delete", delOp, fix.stationID, fix.orgID)
	if err != nil || res.Status != "running" || res.Phase != "stopping" {
		t.Fatalf("Delete poll 1 failed: %+v err=%v", res, err)
	}
	terminatingSub, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, "speech-cosyvoice3", metav1.GetOptions{})
	now := metav1.NewTime(time.Now())
	terminatingSub.DeletionTimestamp = &now
	_, _ = fix.client.AppsV1().Deployments(fix.namespace).Update(ctx, terminatingSub, metav1.UpdateOptions{})
	// Remember stored target_binding resolves without needing live primary Deployment once uninstall begins.
	res, err = driver.stepOCIChartDelete(ctx, delTarget, fix.stationID, fix.orgID)
	if err != nil || res.Status != "running" || res.Phase != "stopping" {
		t.Fatalf("Delete completed while subordinate workload was still terminating: %+v err=%v", res, err)
	}
	_ = fix.client.AppsV1().Deployments(fix.namespace).Delete(ctx, "speech-cosyvoice3", metav1.DeleteOptions{})
	_ = fix.client.CoreV1().Services(fix.namespace).Delete(ctx, "speech-cosyvoice3", metav1.DeleteOptions{})
	res, err = driver.stepOCIChartDelete(ctx, delTarget, fix.stationID, fix.orgID)
	if err != nil || res.Status != "succeeded" {
		t.Fatalf("Delete did not complete once all workloads & services were removed: %+v err=%v", res, err)
	}
}

func TestSixDeploymentEngineClusterFullLifecycle(t *testing.T) {
	ctx := context.Background()
	engines := []subWorkloadSpec{
		{name: "video-depth-anything", replicas: 0},
		{name: "video-frame-interpolation", replicas: 0},
		{name: "video-minimax-h3-fasth3", replicas: 0},
		{name: "video-minimax-h3-regenerate-2k", replicas: 0},
		{name: "video-minimax-h3-singularity", replicas: 0},
	}
	fix := newOperatorChartFixture(t, "video-engine-cluster", "video-engine-cluster-control", engines, "0.1.0")
	lc := &operatorTestLifecycle{fix: fix, holdWorkloads: map[string]bool{}}
	svc, driver := fix.newService(lc)
	v1 := fix.releases["0.1.0"]

	inspect := func(actionName string) *pb.AppCenterObservation {
		obs, err := svc.InspectBound(ctx, &pb.AppCenterInspection{
			SchemaVersion:  1,
			UserId:         fix.userID,
			OrganizationId: fix.orgID,
			StationId:      fix.stationID,
			AppId:          fix.appID,
			AppVersion:     "0.1.0",
			Action:         actionName,
			InstallationId: fix.installationID,
			TemplateDigest: v1.pkgDigest,
		})
		if err != nil {
			t.Fatalf("6-Deployment InspectBound(%s) failed: %v", actionName, err)
		}
		return obs
	}
	boundTarget := func(actionName, uid string) Target {
		in := &pb.AppRequest{
			AppId:          fix.appID,
			AppVersion:     "0.1.0",
			InstallationId: fix.installationID,
			StationId:      fix.stationID,
			OrganizationId: fix.orgID,
			Action:         actionName,
		}
		guard := &pb.AppCenterGuard{SchemaVersion: 1, WorkloadUid: uid, TemplateDigest: v1.pkgDigest}
		bases, err := svc.protectedBases(ctx, in, guard)
		if err != nil {
			t.Fatalf("6-Deployment protectedBases(%s) failed: %v", actionName, err)
		}
		resolved, ok := svc.Charts.Resolve(ctx, bases, fix.appID, "0.1.0", "", v1.pkgDigest)
		if !ok || len(resolved.SubordinateDeployments) != 5 {
			t.Fatalf("expected 5 subordinate engine Deployments, got %d", len(resolved.SubordinateDeployments))
		}
		bt, err := bindAppCenterTarget(resolved, in, guard)
		if err != nil {
			t.Fatal(err)
		}
		return bt
	}

	// Warm 3 of the 5 GPU engines to 1 replica before Stop.
	one := int32(1)
	for _, warmed := range []string{"video-depth-anything", "video-minimax-h3-fasth3", "video-minimax-h3-regenerate-2k"} {
		d, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, warmed, metav1.GetOptions{})
		d.Spec.Replicas = &one
		_, _ = fix.client.AppsV1().Deployments(fix.namespace).Update(ctx, d, metav1.UpdateOptions{})
		fix.settleDeployment(t, warmed)
	}

	// Stop -> scales control + all 3 warmed engines to 0 (all 6 Deployments at 0).
	obs := inspect("stop")
	stopTarget := boundTarget("stop", obs.WorkloadUid)
	stopOp := uuid.Must(uuid.NewV7()).String()
	if res, err := driver.Step(ctx, stopTarget, "stop", stopOp, fix.stationID, fix.orgID); err != nil || res.Status != "running" {
		t.Fatalf("cluster stop poll 1 failed: %+v err=%v", res, err)
	}
	allNames := []string{"video-engine-cluster-control", "video-depth-anything", "video-frame-interpolation", "video-minimax-h3-fasth3", "video-minimax-h3-regenerate-2k", "video-minimax-h3-singularity"}
	for _, name := range allNames {
		d, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, name, metav1.GetOptions{})
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 0 {
			t.Fatalf("cluster Stop left %s at %v replicas", name, d.Spec.Replicas)
		}
		fix.settleDeployment(t, name)
	}
	if res, err := driver.Step(ctx, stopTarget, "stop", stopOp, fix.stationID, fix.orgID); err != nil || res.Status != "succeeded" {
		t.Fatalf("cluster stop poll 2 failed: %+v err=%v", res, err)
	}

	// Start -> restores ONLY video-engine-cluster-control to 1; ALL 5 GPU engines remain at 0!
	obs = inspect("start")
	startTarget := boundTarget("start", obs.WorkloadUid)
	startOp := uuid.Must(uuid.NewV7()).String()
	if res, err := driver.Step(ctx, startTarget, "start", startOp, fix.stationID, fix.orgID); err != nil || res.Status != "running" {
		t.Fatalf("cluster start poll 1 failed: %+v err=%v", res, err)
	}
	fix.settleDeployment(t, "video-engine-cluster-control")
	if res, err := driver.Step(ctx, startTarget, "start", startOp, fix.stationID, fix.orgID); err != nil || res.Status != "succeeded" {
		t.Fatalf("cluster start poll 2 failed: %+v err=%v", res, err)
	}
	for _, eng := range engines {
		d, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, eng.name, metav1.GetOptions{})
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 0 || d.Status.Replicas != 0 {
			t.Fatalf("cluster Start wrongly woke GPU engine %s to %v", eng.name, d.Spec.Replicas)
		}
	}

	// Restart -> cleanly restarts control plane without waking any of the 5 GPU engines.
	obs = inspect("restart")
	restartTarget := boundTarget("restart", obs.WorkloadUid)
	restartOp := uuid.Must(uuid.NewV7()).String()
	if res, err := driver.Step(ctx, restartTarget, "restart", restartOp, fix.stationID, fix.orgID); err != nil || res.Status != "running" {
		t.Fatalf("cluster restart poll 1 failed: %+v err=%v", res, err)
	}
	fix.settleDeployment(t, "video-engine-cluster-control")
	if res, err := driver.Step(ctx, restartTarget, "restart", restartOp, fix.stationID, fix.orgID); err != nil || res.Status != "succeeded" {
		t.Fatalf("cluster restart poll 2 failed: %+v err=%v", res, err)
	}

	// Remove (delete) -> deletes all 6 Deployments & 6 Services cleanly.
	obs = inspect("delete")
	delTarget := boundTarget("delete", obs.WorkloadUid)
	delOp := uuid.Must(uuid.NewV7()).String()
	if res, err := driver.Step(ctx, delTarget, "delete", delOp, fix.stationID, fix.orgID); err != nil || res.Status != "running" {
		t.Fatalf("cluster delete poll 1 failed: %+v err=%v", res, err)
	}
	if res, err := driver.stepOCIChartDelete(ctx, delTarget, fix.stationID, fix.orgID); err != nil || res.Status != "succeeded" {
		t.Fatalf("cluster delete poll 2 failed: %+v err=%v", res, err)
	}
	for _, name := range allNames {
		if _, err := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected Deployment %s deleted, got err=%v", name, err)
		}
	}
}

func TestResidentSubordinateOperatorStopAndStartRestoresChartReplicas(t *testing.T) {
	ctx := context.Background()
	// music-rvc: resident CPU subordinate (replicas: 1 in Chart) + light control plane (replicas: 1).
	fix := newOperatorChartFixture(t, "music-rvc", "music-rvc-control",
		[]subWorkloadSpec{{name: "music-rvc", replicas: 1}},
		"0.2.6",
	)
	lc := &operatorTestLifecycle{fix: fix, holdWorkloads: map[string]bool{}}
	svc, driver := fix.newService(lc)
	v1 := fix.releases["0.2.6"]

	boundTarget := func(actionName string) Target {
		obs, err := svc.InspectBound(ctx, &pb.AppCenterInspection{
			SchemaVersion:  1,
			UserId:         fix.userID,
			OrganizationId: fix.orgID,
			StationId:      fix.stationID,
			AppId:          fix.appID,
			AppVersion:     "0.2.6",
			Action:         actionName,
			InstallationId: fix.installationID,
			TemplateDigest: v1.pkgDigest,
		})
		if err != nil {
			t.Fatalf("music-rvc InspectBound(%s) failed: %v", actionName, err)
		}
		in := &pb.AppRequest{AppId: fix.appID, AppVersion: "0.2.6", InstallationId: fix.installationID, StationId: fix.stationID, OrganizationId: fix.orgID, Action: actionName}
		guard := &pb.AppCenterGuard{SchemaVersion: 1, WorkloadUid: obs.WorkloadUid, TemplateDigest: v1.pkgDigest}
		bases, err := svc.protectedBases(ctx, in, guard)
		if err != nil {
			t.Fatal(err)
		}
		resolved, ok := svc.Charts.Resolve(ctx, bases, fix.appID, "0.2.6", "", v1.pkgDigest)
		if !ok {
			t.Fatal("resolve failed")
		}
		bt, err := bindAppCenterTarget(resolved, in, guard)
		if err != nil {
			t.Fatal(err)
		}
		return bt
	}

	stopTarget := boundTarget("stop")
	stopOp := uuid.Must(uuid.NewV7()).String()
	if res, err := driver.Step(ctx, stopTarget, "stop", stopOp, fix.stationID, fix.orgID); err != nil || res.Status != "running" {
		t.Fatalf("stop poll 1 failed: %+v err=%v", res, err)
	}
	fix.settleDeployment(t, "music-rvc-control")
	fix.settleDeployment(t, "music-rvc")
	if res, err := driver.Step(ctx, stopTarget, "stop", stopOp, fix.stationID, fix.orgID); err != nil || res.Status != "succeeded" {
		t.Fatalf("stop poll 2 failed: %+v err=%v", res, err)
	}

	startTarget := boundTarget("start")
	startOp := uuid.Must(uuid.NewV7()).String()
	if res, err := driver.Step(ctx, startTarget, "start", startOp, fix.stationID, fix.orgID); err != nil || res.Status != "running" {
		t.Fatalf("start poll 1 failed: %+v err=%v", res, err)
	}
	for _, name := range []string{"music-rvc-control", "music-rvc"} {
		d, _ := fix.client.AppsV1().Deployments(fix.namespace).Get(ctx, name, metav1.GetOptions{})
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 1 {
			t.Fatalf("expected %s restored to 1 replica, got %v", name, d.Spec.Replicas)
		}
	}
	// Settle only control first: Start must wait until resident subordinate is ALSO ready!
	fix.settleDeployment(t, "music-rvc-control")
	if res, err := driver.Step(ctx, startTarget, "start", startOp, fix.stationID, fix.orgID); err != nil || res.Status != "running" {
		t.Fatalf("expected Start to wait for resident subordinate readiness, got %+v err=%v", res, err)
	}
	fix.settleDeployment(t, "music-rvc")
	if res, err := driver.Step(ctx, startTarget, "start", startOp, fix.stationID, fix.orgID); err != nil || res.Status != "succeeded" {
		t.Fatalf("start poll 3 failed: %+v err=%v", res, err)
	}
}
