package operatorengine

import (
	"context"
	"errors"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/scheduler"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktest "k8s.io/client-go/testing"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTokenReviewRequiresAudienceAndInstalledIdentity(t *testing.T) {
	ctx := context.Background()
	scope := AppScope{AppID: "image-sr", Namespace: "verdantflare-app", ServiceAccount: "image-sr", InstallationID: "install", ControlDeployment: "image-sr-control"}
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: scope.ControlDeployment, Namespace: scope.Namespace, Labels: map[string]string{"verdantflare.ai/appcenter-service": "true"}, Annotations: map[string]string{scopeLabel: scope.AppID, installationAnnotation: scope.InstallationID}}, Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{ServiceAccountName: scope.ServiceAccount}}}}
	client := fake.NewSimpleClientset(d)
	audience := TokenAudience
	installed := true
	down := false
	client.PrependReactor("create", "tokenreviews", func(a ktest.Action) (bool, runtime.Object, error) {
		r := a.(ktest.CreateAction).GetObject().(*authv1.TokenReview)
		if len(r.Spec.Audiences) != 1 || r.Spec.Audiences[0] != TokenAudience {
			t.Fatal("wrong audience request")
		}
		if down {
			return true, nil, errors.New("unreachable")
		}
		return true, &authv1.TokenReview{Status: authv1.TokenReviewStatus{Authenticated: true, Audiences: []string{audience}, User: authv1.UserInfo{Username: "system:serviceaccount:verdantflare-app:image-sr"}}}, nil
	})
	b := &KubernetesBackend{Client: client, Namespace: scope.Namespace, Scope: func(context.Context, string) (AppScope, bool, error) { return scope, true, nil }, Installation: func(context.Context, AppScope) (bool, error) { return installed, nil }}
	c, err := b.Authenticate(ctx, "token")
	if err != nil || c.AppID != scope.AppID {
		t.Fatal(c, err)
	}
	audience = "wrong"
	if _, err = b.Authenticate(ctx, "token"); err == nil {
		t.Fatal("wrong audience accepted")
	}
	audience = TokenAudience
	installed = false
	if _, err = b.Authenticate(ctx, "token"); err == nil {
		t.Fatal("uninstalled identity accepted")
	}
	installed = true
	down = true
	if _, err = b.Authenticate(ctx, "token"); err == nil {
		t.Fatal("TokenReview failure accepted")
	}
}
func TestJobsAreBoundToInstallationAndTemplate(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	b := &KubernetesBackend{Client: client}
	s := AppScope{AppID: "photocraft", Namespace: "verdantflare-app", InstallationID: "install"}
	tmpl, err := ParseJobTemplate([]byte(`{"name":"retouch","image":"registry.example.com/worker:1.0.0","maxConcurrency":1,"requiresGPU":true,"params":{}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.CreateJob(ctx, s, "photocraft-task", tmpl, map[string]string{"INPUT": "art_1"}); err != nil {
		t.Fatal(err)
	}
	j, err := client.BatchV1().Jobs(s.Namespace).Get(ctx, "photocraft-task", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p := j.Spec.Template.Spec
	gpu := p.Containers[0].Resources.Limits["nvidia.com/gpu"]
	if p.Containers[0].Image != tmpl.Manifest.Image || p.AutomountServiceAccountToken == nil || *p.AutomountServiceAccountToken || gpu.IsZero() {
		t.Fatal("unsafe/incomplete worker template")
	}
	if _, err = b.CreateJob(ctx, s, j.Name, tmpl, nil); !errors.Is(err, ErrAlreadyExists) {
		t.Fatal("idempotent create", err)
	}
	foreign := s
	foreign.InstallationID = "other"
	if err = b.DeleteJob(ctx, foreign, j.Name); !errors.Is(err, ErrOutOfScope) {
		t.Fatal("foreign job deletion", err)
	}
	if _, err = b.CreateJob(ctx, foreign, j.Name, tmpl, nil); !errors.Is(err, ErrOutOfScope) {
		t.Fatal("foreign job replay", err)
	}
	jobs, err := b.ListJobs(ctx, foreign, 100)
	if err != nil || len(jobs) != 0 {
		t.Fatal("foreign jobs leaked")
	}
	if err = b.DeleteJob(ctx, s, j.Name); err != nil {
		t.Fatal(err)
	}
}
func TestJobListDoesNotHideConcurrencyAtPageLimit(t *testing.T) {
	ctx := context.Background()
	s := AppScope{AppID: "photocraft", Namespace: "verdantflare-app", InstallationID: "install"}
	client := fake.NewSimpleClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "one", Namespace: s.Namespace, Labels: map[string]string{scopeLabel: s.AppID}, Annotations: map[string]string{installationAnnotation: s.InstallationID}}}, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "two", Namespace: s.Namespace, Labels: map[string]string{scopeLabel: s.AppID}, Annotations: map[string]string{installationAnnotation: s.InstallationID}}})
	b := &KubernetesBackend{Client: client}
	jobs, err := b.ListJobs(ctx, s, 1)
	if err != nil || len(jobs) != 2 {
		t.Fatal("truncated concurrency inventory")
	}
}

// The :5056 GPU scheduler reuses this TokenReview chain for operator callers.
func TestSchedulerAdmitsOperatorServiceAccountViaTokenReview(t *testing.T) {
	scope := AppScope{AppID: "image-sr", Namespace: "verdantflare-app", ServiceAccount: "image-sr", InstallationID: "install", ControlDeployment: "image-sr-control"}
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: scope.ControlDeployment, Namespace: scope.Namespace, Labels: map[string]string{"verdantflare.ai/appcenter-service": "true"}, Annotations: map[string]string{scopeLabel: scope.AppID, installationAnnotation: scope.InstallationID}}, Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{ServiceAccountName: scope.ServiceAccount}}}}
	client := fake.NewSimpleClientset(d)
	valid := "h.valid.s"
	client.PrependReactor("create", "tokenreviews", func(a ktest.Action) (bool, runtime.Object, error) {
		r := a.(ktest.CreateAction).GetObject().(*authv1.TokenReview)
		if r.Spec.Token != valid {
			return true, &authv1.TokenReview{}, nil
		}
		return true, &authv1.TokenReview{Status: authv1.TokenReviewStatus{Authenticated: true, Audiences: []string{TokenAudience}, User: authv1.UserInfo{Username: "system:serviceaccount:verdantflare-app:image-sr"}}}, nil
	})
	b := &KubernetesBackend{Client: client, Namespace: scope.Namespace, Scope: func(context.Context, string) (AppScope, bool, error) { return scope, true, nil }, Installation: func(context.Context, AppScope) (bool, error) { return true, nil }}
	svc := &scheduler.Service{ServiceAccountCallers: b, StopGate: stoppedGate{}}
	h := scheduler.Handler{Service: svc}
	call := func(token, holder string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/internal/v1/gpu-scheduler/leases/acquire", strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-GPU-Holder-App-Id", holder)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	if w := call("h.forged.s", "image-sr"); w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated SA token: %d %s", w.Code, w.Body.String())
	}
	if w := call(valid, "image-mcp"); w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "CALLER_IDENTITY_MISMATCH") {
		t.Fatalf("forged holder: %d %s", w.Code, w.Body.String())
	}
	if w := call(valid, "image-sr"); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "APP_STOPPED") {
		t.Fatalf("stopped acquire: %d %s", w.Code, w.Body.String())
	}
}

type stoppedGate struct{}

func (stoppedGate) CheckDesiredState(context.Context, string) (string, bool, error) {
	return "stopped", true, nil
}
