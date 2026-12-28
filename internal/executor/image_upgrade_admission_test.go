package executor

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
)

type imageUpgradeLifecycleProbe struct {
	binding  *imageUpgradeBinding
	finished int
	busy     bool
}

func (h *imageUpgradeLifecycleProbe) Ensure(_ context.Context, t Target, _, _, _, _ string) (bool, error) {
	h.binding = t.ImageUpgrade
	if h.busy {
		return false, errImageUpgradeDraining
	}
	return false, nil
}

func (*imageUpgradeLifecycleProbe) Uninstall(context.Context, Target, string, string) (bool, error) {
	return false, errors.New("unexpected uninstall")
}

func (h *imageUpgradeLifecycleProbe) FinishImageUpgrade(_ context.Context, t Target, _, _ string) error {
	if t.ImageUpgrade != h.binding {
		return errors.New("Runtime lost the original Image upgrade binding")
	}
	h.finished++
	return nil
}

func TestImageUpgradeStepWaitsAndReleasesOnlyAfterTargetReady(t *testing.T) {
	ctx := context.Background()
	operation := uuid.NewString()
	const ns = "station-app"
	labels := map[string]string{"app.kubernetes.io/name": "image-mcp-server"}
	target := Target{AppID: "image-mcp", Version: "0.2.83", ExpectedUID: "existing-workload", InstallationID: "image-installation", AppCenter: true,
		OCIChart: &OCIChartMeta{ChartName: "image-mcp", PackageDigest: "sha256:" + strings.Repeat("1", 64)},
		Deployment: &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "image-mcp-server", UID: "existing-workload", Generation: 3},
			Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "api", Image: "example/image:v0.2.83", Env: []corev1.EnvVar{{Name: "IMAGE_UPGRADE_ADMISSION_PROTOCOL", Value: "2"}, {Name: "IMAGE_UPGRADE_DRAIN_TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "image-upgrade-drain-auth"}, Key: "token"}}}}, VolumeMounts: []corev1.VolumeMount{{Name: "tasks", MountPath: "/data/projects"}}}},
				Volumes:    []corev1.Volume{{Name: "tasks", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "tasks"}}}},
			}}},
		}}
	deployed := target.Deployment.DeepCopy()
	deployed.Annotations = map[string]string{ownerKey: "station", orgKey: "org", appKey: target.AppID, installationKey: target.InstallationID, hashKey: hex.EncodeToString(target.Hash[:]), appCenterOperationKey: "original-installation-operation"}
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "image-mcp-server"}, Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, Selector: labels, Ports: []corev1.ServicePort{{Port: 8000, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt32(8000)}}}}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "tasks", UID: "original-claim"}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "existing-pv"}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound}}
	client := fake.NewSimpleClientset(deployed, service, claim)
	helm := &imageUpgradeLifecycleProbe{busy: true}
	k := &Kubernetes{Client: client, Charts: helm}
	step := func(want string, finishes int) {
		t.Helper()
		result, err := k.stepOCIChart(ctx, target, "upgrade", operation, "station", "org")
		if err != nil || result.Status != want || helm.finished != finishes || helm.binding.operation != operation || helm.binding.claimUID != "original-claim" {
			t.Fatalf("unexpected Image upgrade step: %+v error=%v finishes=%d", result, err, helm.finished)
		}
	}
	step("running", 0)
	helm.busy = false
	step("running", 0)
	deployed.Status = appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	if _, err := client.AppsV1().Deployments(ns).UpdateStatus(ctx, deployed, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	step("succeeded", 1)
}

func TestImageUpgradeAdmissionDecisions(t *testing.T) {
	operation := uuid.NewString()
	for _, tc := range []struct {
		name, action, phase string
		status              int
		queued, running     int
		want                error
	}{
		{"queued work", "drain", "draining", 200, 2, 0, errImageUpgradeDraining},
		{"running work", "drain", "draining", 200, 0, 1, errImageUpgradeDraining},
		{"atomic hold", "drain", "held", 200, 0, 0, nil},
		{"held but busy", "drain", "held", 200, 1, 0, errImageUpgradeAdmissionRetry},
		{"unsupported", "drain", "", 404, 0, 0, errOCIActivityUnavailable},
		{"response uncertain", "drain", "", 503, 0, 0, errImageUpgradeAdmissionRetry},
		{"expired", "drain", "expired", 200, 0, 0, errOCIInstallationBusy},
		{"late replay", "drain", "released", 200, 0, 0, errOCIInstallationBusy},
		{"released", "release", "open", 200, 0, 0, nil},
		{"unknown task store", "release", "conflict", 200, 0, 0, errOCIInstallationBusy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := strings.Repeat("i", 32)
			probe := channelActivityProbe{Getenv: func(key string) string {
				if key != imageUpgradeDrainTokenEnv {
					t.Fatalf("unexpected token key %s", key)
				}
				return token
			}, Do: func(r *http.Request) (*http.Response, error) {
				if r.URL.String() != "http://image-mcp-server.station-app.svc.cluster.local:8000/internal/upgrade-drain" || r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+token {
					t.Fatal("incorrect Image drain request")
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["schema_version"] != float64(2) || body["operation_id"] != operation || body["action"] != tc.action {
					t.Fatalf("incorrect request binding: %v", err)
				}
				data, _ := json.Marshal(map[string]any{"schema_version": 2, "operation_id": operation, "phase": tc.phase, "queued": tc.queued, "running": tc.running})
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(string(data)))}, nil
			}}
			if err := imageUpgradeAdmission(context.Background(), "station-app", operation, tc.action, probe); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestImageUpgradeRejectsTaskStoreOrServiceChange(t *testing.T) {
	const manifest = `apiVersion: apps/v1
kind: Deployment
metadata: {name: image-mcp-server, namespace: station-app}
spec:
  template:
    metadata:
      labels: {app.kubernetes.io/name: image-mcp-server}
    spec:
      containers:
        - name: api
          env:
            - {name: IMAGE_ARTIFACT_ROOT, value: /data/projects/image}
            - {name: IMAGE_UPGRADE_ADMISSION_PROTOCOL, value: "2"}
            - name: IMAGE_UPGRADE_DRAIN_TOKEN
              valueFrom:
                secretKeyRef: {name: image-upgrade-drain-auth, key: token}
          ports:
            - {name: http, containerPort: 8000}
          volumeMounts:
            - {name: image, mountPath: /data/projects}
      volumes:
        - name: image
          persistentVolumeClaim: {claimName: image-data}
---
apiVersion: v1
kind: Service
metadata: {name: image-mcp-server, namespace: station-app}
spec:
  type: ClusterIP
  selector: {app.kubernetes.io/name: image-mcp-server}
  ports:
    - {name: http, port: 8000, protocol: TCP, targetPort: http}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: image-data, namespace: station-app}
spec:
  accessModes: [ReadWriteOnce]
`
	deploy, err := renderedChartDeployment(manifest, "image-mcp-server", "station-app")
	if err != nil {
		t.Fatal(err)
	}
	store, err := imageTaskStore(deploy, true)
	if err != nil {
		t.Fatal(err)
	}
	target := Target{Deployment: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "image-mcp-server", Namespace: "station-app"}}, ImageUpgrade: &imageUpgradeBinding{store: store}}
	if err := checkImageUpgradeTaskStore(target, manifest, manifest); err != nil {
		t.Fatal(err)
	}
	for _, next := range []string{
		strings.Replace(manifest, "claimName: image-data", "claimName: other", 1),
		strings.ReplaceAll(manifest, "/data/projects/image", "/data/projects/empty"),
		strings.Replace(manifest, "mountPath: /data/projects}", "mountPath: /data/projects}\n            - {name: image, mountPath: /data/projects/image/tasks.db}", 1),
		strings.Replace(manifest, "ReadWriteOnce", "ReadOnlyMany", 1),
		strings.Replace(manifest, "targetPort: http", "targetPort: 8001", 1),
		strings.Replace(manifest, "image-upgrade-drain-auth", "another-secret", 1),
	} {
		if err := checkImageUpgradeTaskStore(target, manifest, next); err == nil {
			t.Fatal("unsafe binding change was accepted")
		}
	}
}

// The isolated verifier supplies the real Image HTTP handler, a fresh task
// store, and an endpoint that changes only the synthetic fixture task state.
func TestImageUpgradeAdmissionIsolatedHTTP(t *testing.T) {
	base := os.Getenv("VF_IMAGE_DRAIN_TEST_URL")
	if base == "" {
		t.Skip("isolated Image HTTP fixture is not configured")
	}
	endpoint, err := url.Parse(base)
	if err != nil || endpoint.Scheme != "http" || endpoint.Hostname() != "127.0.0.1" {
		t.Fatal("use an isolated loopback fixture")
	}
	client := &http.Client{Timeout: 3 * time.Second}
	call := func(endpointPath string, want int) {
		t.Helper()
		r, err := client.Post(base+endpointPath, "application/json", strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		if r.StatusCode != want {
			t.Fatalf("%s returned HTTP %d, want %d", endpointPath, r.StatusCode, want)
		}
	}
	call("/fixture/original", 201)
	probe := defaultChannelActivityProbe()
	loseNext := false
	probe.Do = func(r *http.Request) (*http.Response, error) {
		r.URL.Scheme, r.URL.Host = endpoint.Scheme, endpoint.Host
		r.Host = endpoint.Host
		resp, err := client.Do(r)
		if loseNext && err == nil {
			loseNext = false
			resp.Body.Close()
			return nil, io.ErrUnexpectedEOF
		}
		return resp, err
	}
	operation := uuid.NewString()
	request := func(action string, want error) {
		t.Helper()
		if err := imageUpgradeAdmission(context.Background(), "station-app", operation, action, probe); !errors.Is(err, want) {
			t.Fatalf("%s got %v, want %v", action, err, want)
		}
	}
	request("drain", errImageUpgradeDraining)
	call("/fixture/new", 409)
	call("/fixture/replay", 200)
	call("/fixture/complete", 204)
	loseNext = true
	request("drain", errImageUpgradeAdmissionRetry)
	call("/fixture/reopen-store", 204)
	request("drain", nil)
	call("/fixture/new", 409)
	request("release", nil)
	request("release", nil)
	request("drain", errOCIInstallationBusy)
	call("/fixture/new", 201)
}

func TestUnifiedUpgradeImageReleaseRecovery(t *testing.T) {
	for _, tc := range []struct {
		phase   string
		ok      bool
		actions string
	}{
		{"expired", true, "release drain"}, {"released", true, "release drain"}, {"held", true, "release drain release"}, {"conflict", false, "release drain"}, {"draining", false, "release drain"}, {"unknown", false, "release drain"},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			op := uuid.NewString()
			var actions []string
			probe := channelActivityProbe{Getenv: func(string) string { return strings.Repeat("i", 32) }, Do: func(r *http.Request) (*http.Response, error) {
				var q struct {
					Operation string `json:"operation_id"`
					Action    string `json:"action"`
				}
				if json.NewDecoder(r.Body).Decode(&q) != nil || q.Operation != op {
					t.Fatal("operation changed")
				}
				actions = append(actions, q.Action)
				phase := tc.phase
				if len(actions) == 1 {
					phase = "conflict"
				} else if len(actions) == 3 {
					phase = "open"
				}
				running := 0
				if phase == "draining" {
					running = 1
				}
				raw, _ := json.Marshal(map[string]any{"schema_version": 2, "operation_id": op, "phase": phase, "queued": 0, "running": running})
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(raw)))}, nil
			}}
			err := closeImageAdmission(context.Background(), "station-app", op, Target{update: &upgradePolicy{}}, probe)
			if (err == nil) != tc.ok || strings.Join(actions, " ") != tc.actions {
				t.Fatalf("actions %v error %v", actions, err)
			}
		})
	}
}
