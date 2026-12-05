package executor

import (
	"context"
	"helm.sh/helm/v3/pkg/release"
	"helm.sh/helm/v3/pkg/storage"
	"helm.sh/helm/v3/pkg/storage/driver"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/recoverybaseline"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func adoptionFixture(t *testing.T) *recoveryFixture {
	t.Helper()
	f := newRecoveryFixture(t)
	f.target.AdoptExisting = true
	f.target.InstallationID = uuid.Must(uuid.NewV7()).String()
	f.target.OCIChart.ManifestDigest = recoverybaseline.BytesHash([]byte("adoption manifest"))
	f.baseline.InstallationID = f.target.InstallationID
	f.baseline.Adoption = &recoverybaseline.Adoption{ManifestDigest: f.target.OCIChart.ManifestDigest, Claims: map[string]recoverybaseline.Claim{}}
	// Assemble a same-image Chart revision with external volumes and an
	// originally deployed replica count that was later scaled to zero.
	f.target.OCIChart.Package = buildTestChartTGZ(t, "app", "0.1.1", "1.0.1", "v1.0.1", map[string]string{
		"deployment.yaml": `apiVersion: apps/v1
kind: Deployment
metadata:
  name: app-manager
spec:
  replicas: {{ .Values.replicas }}
  selector:
    matchLabels:
      app: app
  template:
    metadata:
      labels:
        app: app
    spec:
      containers:
        - name: app-manager
          image: {{ .Values.image.repository }}:{{ .Values.image.tag }}
          volumeMounts:
            - name: models
              mountPath: /models
            - name: projects
              mountPath: /projects
      volumes:
        - name: models
          persistentVolumeClaim:
            claimName: models
        - name: projects
          persistentVolumeClaim:
            claimName: projects
`,
	})
	f.target.Hash = hashBytes(f.target.OCIChart.Package)
	f.target.OCIChart.PackageDigest = recoverybaseline.BytesHash(f.target.OCIChart.Package)
	f.baseline.TargetPackageDigest = f.target.OCIChart.PackageDigest
	vals := chartValues(f.target, "station", "org")
	vals["replicas"] = 1
	old, err := renderChart(f.target, vals, "original")
	if err != nil {
		t.Fatal(err)
	}
	old = strings.Join(removeStationFields(strings.Split(old, "\n")), "\n")
	delete(vals, "station")
	f.current.Config, f.current.Manifest = vals, old
	f.baseline.ConfigDigest, f.baseline.ManifestDigest = recoverybaseline.Hash(vals), recoverybaseline.BytesHash([]byte(old))
	rows, err := f.kube.Build(strings.NewReader(old), false)
	if err != nil {
		t.Fatal(err)
	}
	for _, info := range rows {
		live := info.Object.DeepCopyObject()
		key := recoveryResourceKey(info)
		a, _ := meta.Accessor(live)
		a.SetUID(types.UID(f.baseline.Resources[key].UID))
		a.SetResourceVersion("10")
		a.SetLabels(map[string]string{"app.kubernetes.io/managed-by": "Helm"})
		a.SetAnnotations(map[string]string{"meta.helm.sh/release-name": "app", "meta.helm.sh/release-namespace": "vf"})
		if d, ok := live.(*appsv1.Deployment); ok {
			zero := int32(0)
			d.Spec.Replicas = &zero
			d.Annotations[appKey] = "app"
			f.target.Deployment = d.DeepCopy()
		}
		digest, err := recoveryResourceDigest(live)
		if err != nil {
			t.Fatal(err)
		}
		f.kube.live[key] = live
		f.baseline.Resources[key] = recoverybaseline.Resource{UID: string(a.GetUID()), Digest: digest}
	}
	for _, name := range []string{"models", "projects"} {
		uid := uuid.NewString()
		f.baseline.Adoption.Claims[name] = recoverybaseline.Claim{UID: uid, VolumeName: "pv-" + name}
		f.kube.live["PersistentVolumeClaim/vf/"+name] = &corev1.PersistentVolumeClaim{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "vf", UID: types.UID(uid)},
			Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-" + name},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		}
	}
	f.write(t)
	t.Setenv(recoverybaseline.AdoptionEnv, f.path)
	return f
}

func removeStationFields(lines []string) []string {
	var result []string
	for _, line := range lines {
		if strings.Contains(line, "station.verdantflare.com/") && !strings.Contains(line, appKey+":") {
			continue
		}
		result = append(result, line)
	}
	return result
}

func TestAdoptionPreservesReleaseAndExternalClaims(t *testing.T) {
	f := adoptionFixture(t)
	h := &HelmLifecycle{}
	done, values, versions, err := h.recoveryProof(context.Background(), f.cfg, f.current, f.target, "adopt-operation", "station", "org")
	if err != nil || done || len(versions) != len(f.baseline.Resources) || values["replicas"] != 0 {
		t.Fatalf("protected adoption proof failed: done=%v, versions=%v, err=%v", done, versions, err)
	}
	rendered, err := renderChart(f.target, values, "adopt-operation")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := f.kube.Build(strings.NewReader(rendered), false)
	if err != nil {
		t.Fatal(err)
	}
	for _, info := range rows {
		key := recoveryResourceKey(info)
		a, _ := meta.Accessor(info.Object)
		old, _ := meta.Accessor(f.kube.live[key])
		a.SetUID(old.GetUID())
		a.SetLabels(old.GetLabels())
		annotations := a.GetAnnotations()
		annotations["meta.helm.sh/release-name"] = f.target.AppID
		annotations["meta.helm.sh/release-namespace"] = f.target.Deployment.Namespace
		a.SetAnnotations(annotations)
		f.kube.live[key] = info.Object
	}
	f.current.Manifest, f.current.Config = rendered, values
	f.current.Version++
	done, _, _, err = h.recoveryProof(context.Background(), f.cfg, f.current, f.target, "adopt-operation", "station", "org")
	if err != nil || !done {
		t.Fatalf("same operation could not read back protected adoption: %v", err)
	}
	if _, _, _, err := h.recoveryProof(context.Background(), f.cfg, f.current, f.target, "other-operation", "station", "org"); err == nil {
		t.Fatal("another operation claimed the completed adoption")
	}
}

func TestAdoptionRejectsChangedOwnershipCapacityAndStorage(t *testing.T) {
	for name, change := range map[string]func(*recoveryFixture){
		"rebound PVC": func(f *recoveryFixture) {
			f.kube.live["PersistentVolumeClaim/vf/models"].(*corev1.PersistentVolumeClaim).Spec.VolumeName = "different-volume"
		},
		"workload running": func(f *recoveryFixture) {
			live := f.kube.live["Deployment/vf/app-manager"].(*appsv1.Deployment)
			one := int32(1)
			live.Spec.Replicas = &one
		},
		"foreign owner": func(f *recoveryFixture) {
			f.kube.live["Deployment/vf/app-manager"].(*appsv1.Deployment).Annotations[ownerKey] = "another-station"
		},
		"OCI manifest mismatch": func(f *recoveryFixture) {
			f.target.OCIChart.ManifestDigest = recoverybaseline.BytesHash([]byte("wrong manifest"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := adoptionFixture(t)
			change(f)
			if _, _, _, err := (&HelmLifecycle{}).recoveryProof(context.Background(), f.cfg, f.current, f.target, "adopt-operation", "station", "org"); err == nil {
				t.Fatal("changed adoption evidence accepted")
			}
		})
	}
}

func TestAdoptionResumesRecognizedPartialHelmFailure(t *testing.T) {
	f := adoptionFixture(t)
	h := &HelmLifecycle{}
	_, vals, _, err := h.recoveryProof(context.Background(), f.cfg, f.current, f.target, "adopt-operation", "station", "org")
	if err != nil {
		t.Fatal(err)
	}
	next := *f.current
	next.Version++
	next.Info = &release.Info{Status: release.StatusFailed}
	next.Config = vals
	next.Manifest, err = renderChart(f.target, vals, "adopt-operation")
	if err != nil {
		t.Fatal(err)
	}
	f.cfg.Releases = storage.Init(driver.NewMemory())
	if err := f.cfg.Releases.Create(f.current); err != nil {
		t.Fatal(err)
	}
	rows, err := f.kube.Build(strings.NewReader(next.Manifest), false)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.Mapping.GroupVersionKind.Kind == "ConfigMap" {
			original, _ := meta.Accessor(f.kube.live[recoveryResourceKey(row)])
			updated, _ := meta.Accessor(row.Object)
			all := original.GetAnnotations()
			for key, value := range updated.GetAnnotations() {
				all[key] = value
			}
			original.SetAnnotations(all)
		}
	}
	done, _, rvs, err := h.recoveryProof(context.Background(), f.cfg, &next, f.target, "adopt-operation", "station", "org")
	if err != nil || done || len(rvs) != len(f.baseline.Resources) {
		t.Fatalf("same-operation retry was not authorized: %v", err)
	}
	next.Info.Status = release.StatusPendingUpgrade
	if _, _, _, err := h.recoveryProof(context.Background(), f.cfg, &next, f.target, "adopt-operation", "station", "org"); err == nil {
		t.Fatal("tried to start a new Helm update while a pending revision still owns the release")
	}
	next.Info.Status = release.StatusFailed
	cfg := f.kube.live["ConfigMap/vf/app-metadata"].(*corev1.ConfigMap)
	cfg.Data["channel.yaml"] = "changed concurrently"
	if _, _, _, err := h.recoveryProof(context.Background(), f.cfg, &next, f.target, "adopt-operation", "station", "org"); err == nil {
		t.Fatal("accepted a partially adopted resource whose application data changed")
	}
}
