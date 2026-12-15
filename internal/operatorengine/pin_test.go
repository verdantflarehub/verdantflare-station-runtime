package operatorengine

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const leasedGPU = "GPU-798fb508-830f-b538-6733-72ed6d210d40"

func TestPinGPUEnvTargetsOnlySingleGPUContainers(t *testing.T) {
	one := corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
	two := corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")}
	spec := corev1.PodSpec{Containers: []corev1.Container{
		{Name: "runtime", Resources: corev1.ResourceRequirements{Limits: one},
			Env: []corev1.EnvVar{{Name: "NVIDIA_DRIVER_CAPABILITIES", Value: "all"}, {Name: "NVIDIA_VISIBLE_DEVICES", Value: "GPU-other"}}},
		{Name: "sidecar"},
		{Name: "dual", Resources: corev1.ResourceRequirements{Limits: two}},
	}}
	if !pinGPUEnv(&spec, leasedGPU) {
		t.Fatal("expected the single-GPU container to change")
	}
	env := map[string]string{}
	for _, e := range spec.Containers[0].Env {
		env[e.Name] = e.Value
	}
	if env["NVIDIA_VISIBLE_DEVICES"] != leasedGPU || env["LEASED_GPU_UUID"] != leasedGPU || env["NVIDIA_DRIVER_CAPABILITIES"] != "all" {
		t.Fatalf("unexpected runtime env: %+v", env)
	}
	if len(spec.Containers[1].Env) != 0 || len(spec.Containers[2].Env) != 0 {
		t.Fatal("containers without exactly one GPU must not be pinned")
	}
	if pinGPUEnv(&spec, leasedGPU) {
		t.Fatal("pinning the same card twice must be a no-op")
	}
}

func TestParseAppSet(t *testing.T) {
	got := ParseAppSet(" world-stage-ue5, ,video-engine ")
	if len(got) != 2 || !got["world-stage-ue5"] || !got["video-engine"] {
		t.Fatalf("unexpected set: %+v", got)
	}
	if len(ParseAppSet("")) != 0 {
		t.Fatal("empty input must disable pinning")
	}
}

type pinningBackend struct {
	*stubBackend
	order  []string
	pinErr error
}

func (b *pinningBackend) PinInferenceGPU(_ context.Context, _ AppScope, leaseID string) error {
	b.order = append(b.order, "pin:"+leaseID)
	return b.pinErr
}

func (b *pinningBackend) ScaleInference(ctx context.Context, scope AppScope, n int32) error {
	b.order = append(b.order, "scale")
	return b.stubBackend.ScaleInference(ctx, scope, n)
}

func TestWarmPinsLeasedGPUBeforeScaling(t *testing.T) {
	newBackend := func(pinErr error) *pinningBackend {
		return &pinningBackend{pinErr: pinErr, stubBackend: &stubBackend{
			scopes:      map[string]AppScope{"world-stage-ue5": {AppID: "world-stage-ue5", Namespace: "verdantflare-app", InferenceDeployment: "world-stage-ue5"}},
			stopped:     map[string]bool{},
			validLeases: map[string]bool{"world-stage-ue5:lease-1": true},
		}}
	}
	warm := func(b *pinningBackend) *httptest.ResponseRecorder {
		h := &Handler{Auth: stubAuth{callers: map[string]Caller{
			"tok": {Namespace: "verdantflare-app", ServiceAccount: "world-stage-ue5", AppID: "world-stage-ue5"},
		}}, Backend: b}
		req := httptest.NewRequest(http.MethodPost, PathPrefix+"world-stage-ue5/warm", bytes.NewBufferString(`{"leaseId":"lease-1"}`))
		req.Header.Set("Authorization", "Bearer tok")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	ok := newBackend(nil)
	if w := warm(ok); w.Code != http.StatusOK {
		t.Fatalf("expected warm success, got %d %s", w.Code, w.Body.String())
	}
	if strings.Join(ok.order, ",") != "pin:lease-1,scale" {
		t.Fatalf("pin must run before scale, got %v", ok.order)
	}

	failing := newBackend(errors.New("api down"))
	w := warm(failing)
	if w.Code != http.StatusServiceUnavailable || failing.scaleCalls != 0 {
		t.Fatalf("a failed pin must not scale an unpinned pod: code=%d scale=%d", w.Code, failing.scaleCalls)
	}
}

func TestPinRegistrationScopedToWorkload(t *testing.T) {
	b := KubernetesBackend{PinLeasedGPUApps: ParseAppSet("world-stage-ue5,video-engine-cluster/video-frame-interpolation")}
	for _, tc := range []struct {
		app   string
		names []string
		want  bool
	}{
		{"world-stage-ue5", []string{"world", "other"}, true},
		{"video-engine-cluster", []string{"video-frame-interpolation"}, true},
		{"video-engine-cluster", []string{"other"}, false},
		{"video-engine-cluster", []string{"video-frame-interpolation", "other"}, false},
		{"video-engine-cluster", nil, false},
		{"other", []string{"video-frame-interpolation"}, false},
	} {
		if b.pinEnabled(AppScope{AppID: tc.app, InferenceDeployments: tc.names}) != tc.want {
			t.Errorf("unexpected registration for %s %v", tc.app, tc.names)
		}
	}
}
