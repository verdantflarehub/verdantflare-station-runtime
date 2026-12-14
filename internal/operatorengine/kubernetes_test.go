package operatorengine

import (
	"context"
	"errors"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/scheduler"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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

func TestKubernetesBackendSingleWorkloadScaleStatusAndReclaim(t *testing.T) {
	ctx := context.Background()
	const (
		ns        = "verdantflare-app"
		stationID = "station-1"
		appID     = "video-engine-cluster"
		instID    = "inst-vec"
	)
	engines := []string{
		"video-engine-fasth3",
		"video-engine-rife",
		"video-engine-depth",
		"video-engine-regen2k",
		"video-engine-singularity",
	}
	makeDeploy := func(name string, control bool, replicas int32) *appsv1.Deployment {
		labelVal := "false"
		if control {
			labelVal = "true"
		}
		r := replicas
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: ns,
				UID:       types.UID("uid-" + name),
				Labels:    map[string]string{"verdantflare.ai/appcenter-service": labelVal},
				Annotations: map[string]string{
					scopeLabel:                            appID,
					installationAnnotation:                instID,
					"station.verdantflare.com/station-id": stationID,
				},
			},
			Spec: appsv1.DeploymentSpec{
				Replicas: &r,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
					Spec:       corev1.PodSpec{ServiceAccountName: appID},
				},
			},
		}
	}
	objs := []runtime.Object{makeDeploy("video-engine-control", true, 1)}
	for _, e := range engines {
		objs = append(objs, makeDeploy(e, false, 0))
	}
	client := fake.NewSimpleClientset(objs...)
	client.PrependReactor("get", "deployments", func(a ktest.Action) (bool, runtime.Object, error) {
		ga := a.(ktest.GetAction)
		if ga.GetSubresource() != "scale" {
			return false, nil, nil
		}
		obj, err := client.Tracker().Get(appsv1.SchemeGroupVersion.WithResource("deployments"), ga.GetNamespace(), ga.GetName())
		if err != nil {
			return true, nil, err
		}
		d := obj.(*appsv1.Deployment)
		var rep int32
		if d.Spec.Replicas != nil {
			rep = *d.Spec.Replicas
		}
		return true, &autoscalingv1.Scale{
			ObjectMeta: metav1.ObjectMeta{Name: d.Name, Namespace: d.Namespace, UID: d.UID},
			Spec:       autoscalingv1.ScaleSpec{Replicas: rep},
		}, nil
	})
	client.PrependReactor("update", "deployments", func(a ktest.Action) (bool, runtime.Object, error) {
		ua := a.(ktest.UpdateAction)
		if ua.GetSubresource() != "scale" {
			return false, nil, nil
		}
		sc := ua.GetObject().(*autoscalingv1.Scale)
		obj, err := client.Tracker().Get(appsv1.SchemeGroupVersion.WithResource("deployments"), ua.GetNamespace(), sc.Name)
		if err != nil {
			return true, nil, err
		}
		d := obj.(*appsv1.Deployment).DeepCopy()
		rep := sc.Spec.Replicas
		d.Spec.Replicas = &rep
		if err := client.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("deployments"), d, ua.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, sc, nil
	})

	scope := AppScope{
		AppID:                appID,
		Namespace:            ns,
		ServiceAccount:       appID,
		InstallationID:       instID,
		ControlDeployment:    "video-engine-control",
		InferenceDeployment:  engines[0],
		InferenceDeployments: engines,
	}
	b := &KubernetesBackend{
		Client:       client,
		StationID:    stationID,
		Namespace:    ns,
		Scope:        func(context.Context, string) (AppScope, bool, error) { return scope, true, nil },
		Installation: func(context.Context, AppScope) (bool, error) { return true, nil },
	}

	replicasOf := func(name string) int32 {
		d, err := client.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil || d.Spec.Replicas == nil {
			t.Fatalf("get deployment %s: %v", name, err)
		}
		return *d.Spec.Replicas
	}

	// Warm ONLY video-engine-rife via narrowed workload scope; Singularity & siblings stay at 0!
	rifeReq := httptest.NewRequest(http.MethodPost, PathPrefix+appID+"/warm?workload=video-engine-rife", nil)
	rifeScope, ok := resolveWorkloadScope(rifeReq, scope)
	if !ok {
		t.Fatal("expected video-engine-rife to resolve in scope")
	}
	if err := b.ScaleInference(ctx, rifeScope, 1); err != nil {
		t.Fatalf("ScaleInference(rife, 1): %v", err)
	}
	if got := replicasOf("video-engine-rife"); got != 1 {
		t.Fatalf("video-engine-rife replicas = %d, want 1", got)
	}
	for _, other := range []string{"video-engine-fasth3", "video-engine-depth", "video-engine-regen2k", "video-engine-singularity"} {
		if got := replicasOf(other); got != 0 {
			t.Fatalf("%s must stay at 0 replicas when warming rife, got %d", other, got)
		}
	}

	// Also warm fasth3 independently, then reclaim ONLY rife -> fasth3 stays at 1 while rife returns to 0!
	fh3Req := httptest.NewRequest(http.MethodPost, PathPrefix+appID+"/warm?workload=video-engine-fasth3", nil)
	fh3Scope, ok := resolveWorkloadScope(fh3Req, scope)
	if !ok {
		t.Fatal("expected video-engine-fasth3 to resolve in scope")
	}
	if err := b.ScaleInference(ctx, fh3Scope, 1); err != nil {
		t.Fatalf("ScaleInference(fasth3, 1): %v", err)
	}
	snapAll, err := b.GetStatus(ctx, scope)
	if err != nil || snapAll.DesiredReplicas != 2 {
		t.Fatalf("aggregate status DesiredReplicas = %d (err=%v), want 2", snapAll.DesiredReplicas, err)
	}
	snapRife, err := b.GetStatus(ctx, rifeScope)
	if err != nil || snapRife.Deployment != "video-engine-rife" || snapRife.DesiredReplicas != 1 {
		t.Fatalf("rife status = %+v (err=%v), want deployment=video-engine-rife desired=1", snapRife, err)
	}

	recRes, err := b.ReclaimAndScaleZero(ctx, rifeScope, "")
	if err != nil || !recRes.ScaledToZero || !recRes.WorkerSettled {
		t.Fatalf("ReclaimAndScaleZero(rife): res=%+v err=%v", recRes, err)
	}
	if got := replicasOf("video-engine-rife"); got != 0 {
		t.Fatalf("video-engine-rife replicas after reclaim = %d, want 0", got)
	}
	if got := replicasOf("video-engine-fasth3"); got != 1 {
		t.Fatalf("video-engine-fasth3 must remain 1 when reclaiming rife, got %d", got)
	}

	// Unfiltered reclaim scales remaining active inference deployments to 0.
	if _, err := b.ReclaimAndScaleZero(ctx, scope, ""); err != nil {
		t.Fatalf("unfiltered ReclaimAndScaleZero: %v", err)
	}
	if got := replicasOf("video-engine-fasth3"); got != 0 {
		t.Fatalf("video-engine-fasth3 replicas after unfiltered reclaim = %d, want 0", got)
	}
}

func TestCreateJobClampsTTLSecondsAfterFinishedMatrix(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	b := &KubernetesBackend{Client: client}
	s := AppScope{AppID: "photocraft", Namespace: "verdantflare-app", InstallationID: "install-ttl"}

	cases := []struct {
		name        string
		rawTemplate string
		wantTTL     int32
	}{
		{
			name:        "omitted_defaults_to_300",
			rawTemplate: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","params":{}}`,
			wantTTL:     300,
		},
		{
			name:        "zero_defaults_to_300",
			rawTemplate: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","ttlSecondsAfterFinished":0,"params":{}}`,
			wantTTL:     300,
		},
		{
			name:        "one_clamped_to_60",
			rawTemplate: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","ttlSecondsAfterFinished":1,"params":{}}`,
			wantTTL:     60,
		},
		{
			name:        "fifty_nine_clamped_to_60",
			rawTemplate: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","ttlSecondsAfterFinished":59,"params":{}}`,
			wantTTL:     60,
		},
		{
			name:        "sixty_kept_60",
			rawTemplate: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","ttlSecondsAfterFinished":60,"params":{}}`,
			wantTTL:     60,
		},
		{
			name:        "three_hundred_kept_300",
			rawTemplate: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","ttlSecondsAfterFinished":300,"params":{}}`,
			wantTTL:     300,
		},
		{
			name:        "thirty_six_hundred_kept_3600",
			rawTemplate: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","ttlSecondsAfterFinished":3600,"params":{}}`,
			wantTTL:     3600,
		},
		{
			name:        "thirty_six_hundred_one_clamped_to_3600",
			rawTemplate: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","ttlSecondsAfterFinished":3601,"params":{}}`,
			wantTTL:     3600,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmpl, err := ParseJobTemplate([]byte(tc.rawTemplate))
			if err != nil {
				t.Fatalf("ParseJobTemplate failed: %v", err)
			}
			jobName := "job-" + strings.ReplaceAll(tc.name, "_", "-")
			if _, err := b.CreateJob(ctx, s, jobName, tmpl, nil); err != nil {
				t.Fatalf("CreateJob(%s) failed: %v", jobName, err)
			}
			created, err := client.BatchV1().Jobs(s.Namespace).Get(ctx, jobName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("Get Job(%s) failed: %v", jobName, err)
			}
			if created.Spec.TTLSecondsAfterFinished == nil {
				t.Fatalf("Job(%s) Spec.TTLSecondsAfterFinished is nil, want %d", jobName, tc.wantTTL)
			}
			if got := *created.Spec.TTLSecondsAfterFinished; got != tc.wantTTL {
				t.Fatalf("Job(%s) Spec.TTLSecondsAfterFinished = %d, want %d", jobName, got, tc.wantTTL)
			}
		})
	}
}
