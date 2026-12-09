package operatorengine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type stubAuth struct {
	callers map[string]Caller
	err     error
}

func (a stubAuth) Authenticate(_ context.Context, token string) (Caller, error) {
	if a.err != nil {
		return Caller{}, a.err
	}
	c, ok := a.callers[token]
	if !ok {
		return Caller{}, ErrUnauthenticated
	}
	return c, nil
}

type stubBackend struct {
	scopes       map[string]AppScope
	stopped      map[string]bool
	validLeases  map[string]bool
	jobs         []JobSummary
	scaleCalls   int
	lastScopes   []AppScope
	lastEnv      map[string]string
	rawLogs      string
}

func (b *stubBackend) LookupScope(_ context.Context, appID string) (AppScope, bool, error) {
	s, ok := b.scopes[appID]
	return s, ok, nil
}
func (b *stubBackend) IsAppStopped(_ context.Context, appID string) (bool, error) {
	return b.stopped[appID], nil
}
func (b *stubBackend) HasValidLease(_ context.Context, appID, leaseID string) (bool, error) {
	return b.validLeases[appID+":"+leaseID], nil
}
func (b *stubBackend) GetStatus(_ context.Context, scope AppScope) (StatusSnapshot, error) {
	b.lastScopes = append(b.lastScopes, scope)
	return StatusSnapshot{AppID: scope.AppID, Deployment: scope.InferenceDeployment, DesiredReplicas: 0, ReadyReplicas: 0}, nil
}
func (b *stubBackend) ListEvents(_ context.Context, scope AppScope, _ int) ([]K8sEvent, error) {
	b.lastScopes = append(b.lastScopes, scope)
	return []K8sEvent{{Reason: "ScaledZero", Message: "idle", Type: "Normal"}}, nil
}
func (b *stubBackend) GetLogs(_ context.Context, scope AppScope, _ int) (string, error) {
	b.lastScopes = append(b.lastScopes, scope)
	return b.rawLogs, nil
}
func (b *stubBackend) ListJobs(_ context.Context, _ AppScope, _ int) ([]JobSummary, error) {
	return b.jobs, nil
}
func (b *stubBackend) ScaleInference(_ context.Context, scope AppScope, _ int32) error {
	b.scaleCalls++
	b.lastScopes = append(b.lastScopes, scope)
	return nil
}
func (b *stubBackend) ReclaimAndScaleZero(_ context.Context, scope AppScope, _ string) (ReclaimResult, error) {
	b.lastScopes = append(b.lastScopes, scope)
	return ReclaimResult{AppID: scope.AppID, WorkerSettled: true, ScaledToZero: true}, nil
}
func (b *stubBackend) CreateJob(_ context.Context, scope AppScope, jobName string, _ JobTemplate, env map[string]string) (JobSummary, error) {
	b.lastEnv = env
	j := JobSummary{Name: jobName, Status: "active", OwnerAppID: scope.AppID}
	b.jobs = append(b.jobs, j)
	return j, nil
}
func (b *stubBackend) DeleteJob(_ context.Context, _ AppScope, jobName string) error {
	next := b.jobs[:0]
	for _, j := range b.jobs {
		if j.Name != jobName {
			next = append(next, j)
		}
	}
	b.jobs = next
	return nil
}

func TestOperatorEngineAuthScopeReadWriteAndAdversarialVectors(t *testing.T) {
	backend := &stubBackend{
		scopes: map[string]AppScope{
			"image-sr": {
				AppID:               "image-sr",
				Namespace:           "verdantflare-app",
				InferenceDeployment: "image-sr-engine",
				JobTemplates: map[string]JobTemplate{
					"retouch": {
						Name:           "retouch",
						Digest:         "sha256:1111",
						MaxConcurrency: 1,
						RequiresGPU:    true,
						Params: map[string]ParamRule{
							"input_artifact": {Type: "artifact_id", Required: true, EnvName: "INPUT_ARTIFACT"},
							"prompt":         {Type: "string", Required: false, EnvName: "PROMPT"},
						},
					},
				},
			},
		},
		stopped:     map[string]bool{},
		validLeases: map[string]bool{"image-sr:lease-1": true},
		rawLogs:     "connecting to 10.42.0.5 Authorization: Bearer supersecret123 ?X-Amz-Signature=deadbeef",
	}
	h := &Handler{
		Auth: stubAuth{callers: map[string]Caller{
			"tok-sr": {Namespace: "verdantflare-app", ServiceAccount: "image-sr", AppID: "image-sr"},
		}},
		Backend: backend,
	}

	// 1. Unauthenticated / unreachable TokenReview -> 401 UNAUTHENTICATED.
	req := httptest.NewRequest(http.MethodGet, PathPrefix+"image-sr/status", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", w.Code)
	}

	hUnavail := &Handler{Auth: stubAuth{err: errors.New("tokenreview down")}, Backend: backend}
	req = httptest.NewRequest(http.MethodGet, PathPrefix+"image-sr/status", nil)
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	hUnavail.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected fail-closed 401 on TokenReview error, got %d", w.Code)
	}

	// 2. Cross-app access (path app_id != caller.AppID) -> 403 OUT_OF_SCOPE.
	req = httptest.NewRequest(http.MethodGet, PathPrefix+"other-app/status", nil)
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "OUT_OF_SCOPE") {
		t.Fatalf("expected 403 OUT_OF_SCOPE, got %d %s", w.Code, w.Body.String())
	}

	// 3. 0-replica status & logs read -> 0 scale calls, redacts Bearer & signed URL, keeps private IP (A05).
	req = httptest.NewRequest(http.MethodGet, PathPrefix+"image-sr/logs", nil)
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK || backend.scaleCalls != 0 {
		t.Fatalf("logs read failed or woke GPU: code=%d scaleCalls=%d", w.Code, backend.scaleCalls)
	}
	if strings.Contains(w.Body.String(), "supersecret123") || strings.Contains(w.Body.String(), "deadbeef") {
		t.Fatalf("sensitive secret leaked in logs: %s", w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "10.42.0.5") {
		t.Fatalf("A05: private IP should not be redacted: %s", w.Body.String())
	}

	// 4. Warm without lease -> 409 LEASE_REQUIRED; with valid lease -> 200.
	req = httptest.NewRequest(http.MethodPost, PathPrefix+"image-sr/warm", bytes.NewBufferString(`{"leaseId":"wrong"}`))
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "LEASE_REQUIRED") {
		t.Fatalf("expected 409 LEASE_REQUIRED, got %d %s", w.Code, w.Body.String())
	}
	req = httptest.NewRequest(http.MethodPost, PathPrefix+"image-sr/warm", bytes.NewBufferString(`{"leaseId":"lease-1"}`))
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK || backend.scaleCalls != 1 {
		t.Fatalf("expected warm success, got %d %s", w.Code, w.Body.String())
	}

	// 5. Job creation: unknown param (e.g. image override) & path traversal rejected; $( escaped; idempotent + concurrency enforced.
	badJob := `{"taskId":"t1","template":"retouch","templateDigest":"sha256:1111","leaseId":"lease-1","params":{"image":"evil:latest","input_artifact":"art_1"}}`
	req = httptest.NewRequest(http.MethodPost, PathPrefix+"image-sr/jobs", bytes.NewBufferString(badJob))
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "TEMPLATE_PARAM_REJECTED") {
		t.Fatalf("expected TEMPLATE_PARAM_REJECTED on unknown param, got %d %s", w.Code, w.Body.String())
	}

	traversalJob := `{"taskId":"t1","template":"retouch","templateDigest":"sha256:1111","leaseId":"lease-1","params":{"input_artifact":"../etc/passwd"}}`
	req = httptest.NewRequest(http.MethodPost, PathPrefix+"image-sr/jobs", bytes.NewBufferString(traversalJob))
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected path traversal rejection, got %d", w.Code)
	}

	goodJob := `{"taskId":"t1","template":"retouch","templateDigest":"sha256:1111","leaseId":"lease-1","params":{"input_artifact":"art_123","prompt":"hello $(SECRET)"}}`
	req = httptest.NewRequest(http.MethodPost, PathPrefix+"image-sr/jobs", bytes.NewBufferString(goodJob))
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusCreated || backend.lastEnv["PROMPT"] != "hello $$(SECRET)" {
		t.Fatalf("expected 201 and escaped env, got %d env=%v", w.Code, backend.lastEnv)
	}

	// Idempotent replay with same taskId -> 200 returning existing Job.
	req = httptest.NewRequest(http.MethodPost, PathPrefix+"image-sr/jobs", bytes.NewBufferString(goodJob))
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 idempotent replay, got %d", w.Code)
	}

	// Second task exceeds MaxConcurrency=1 -> 409 CONCURRENCY_EXCEEDED.
	secondJob := `{"taskId":"t2","template":"retouch","templateDigest":"sha256:1111","leaseId":"lease-1","params":{"input_artifact":"art_123"}}`
	req = httptest.NewRequest(http.MethodPost, PathPrefix+"image-sr/jobs", bytes.NewBufferString(secondJob))
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "CONCURRENCY_EXCEEDED") {
		t.Fatalf("expected 409 CONCURRENCY_EXCEEDED, got %d %s", w.Code, w.Body.String())
	}

	// 6. Stopped app blocks warm & createJob (APP_STOPPED), but allows reclaim (D2 cleanup).
	backend.stopped["image-sr"] = true
	req = httptest.NewRequest(http.MethodPost, PathPrefix+"image-sr/warm", bytes.NewBufferString(`{"leaseId":"lease-1"}`))
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "APP_STOPPED") {
		t.Fatalf("expected 409 APP_STOPPED on warm, got %d %s", w.Code, w.Body.String())
	}
	req = httptest.NewRequest(http.MethodPost, PathPrefix+"image-sr/reclaim", bytes.NewBufferString(`{"leaseId":"lease-1"}`))
	req.Header.Set("Authorization", "Bearer tok-sr")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	var rec ReclaimResult
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &rec) != nil || !rec.WorkerSettled || !rec.ScaledToZero {
		t.Fatalf("expected reclaim allowed during stop, got %d %s", w.Code, w.Body.String())
	}
}

func TestOperatorEngineWorkloadQueryTargetingAndScopeGuard(t *testing.T) {
	engines := []string{
		"video-engine-fasth3",
		"video-engine-rife",
		"video-engine-depth",
		"video-engine-regen2k",
		"video-engine-singularity",
	}
	backend := &stubBackend{
		scopes: map[string]AppScope{
			"video-engine-cluster": {
				AppID:                "video-engine-cluster",
				Namespace:            "verdantflare-app",
				ServiceAccount:       "video-engine-cluster",
				ControlDeployment:    "video-engine-control",
				InferenceDeployment:  engines[0],
				InferenceDeployments: engines,
			},
		},
		stopped:     map[string]bool{},
		validLeases: map[string]bool{"video-engine-cluster:lease-rife": true},
		rawLogs:     "rife engine ready",
	}
	h := &Handler{
		Auth: stubAuth{callers: map[string]Caller{
			"tok-vec": {Namespace: "verdantflare-app", ServiceAccount: "video-engine-cluster", AppID: "video-engine-cluster"},
		}},
		Backend: backend,
	}
	call := func(method, suffix, body string) *httptest.ResponseRecorder {
		var rdr *bytes.Buffer
		if body != "" {
			rdr = bytes.NewBufferString(body)
		} else {
			rdr = bytes.NewBuffer(nil)
		}
		req := httptest.NewRequest(method, PathPrefix+"video-engine-cluster/"+suffix, rdr)
		req.Header.Set("Authorization", "Bearer tok-vec")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	// 1. Out-of-scope workload names (control deployment, foreign engine, multi-param) -> 403 OUT_OF_SCOPE.
	for _, bad := range []struct{ method, suffix, body string }{
		{http.MethodGet, "status?workload=video-engine-control", ""},
		{http.MethodGet, "logs?workload=image-sr-engine", ""},
		{http.MethodGet, "events?workload=unknown-engine", ""},
		{http.MethodPost, "warm?workload=video-engine-control", `{"leaseId":"lease-rife"}`},
		{http.MethodPost, "warm?workload=foreign-engine", `{"leaseId":"lease-rife"}`},
		{http.MethodPost, "warm?workload=video-engine-rife&workload=video-engine-depth", `{"leaseId":"lease-rife"}`},
		{http.MethodPost, "reclaim?workload=foreign-engine", `{"leaseId":"lease-rife"}`},
	} {
		w := call(bad.method, bad.suffix, bad.body)
		if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "OUT_OF_SCOPE") {
			t.Fatalf("%s %s expected 403 OUT_OF_SCOPE, got %d %s", bad.method, bad.suffix, w.Code, w.Body.String())
		}
	}
	if backend.scaleCalls != 0 || len(backend.lastScopes) != 0 {
		t.Fatalf("out-of-scope workload calls must not invoke backend: scaleCalls=%d scopes=%d", backend.scaleCalls, len(backend.lastScopes))
	}

	// 2. Valid ?workload=video-engine-rife narrows scope to ONLY that single sub-engine across status/warm/reclaim/logs/events.
	for _, okCase := range []struct{ method, suffix, body string }{
		{http.MethodGet, "status?workload=video-engine-rife", ""},
		{http.MethodGet, "logs?workload=video-engine-rife", ""},
		{http.MethodGet, "events?workload=video-engine-rife", ""},
		{http.MethodPost, "warm?workload=video-engine-rife", `{"leaseId":"lease-rife"}`},
		{http.MethodPost, "reclaim?workload=video-engine-rife", `{"leaseId":"lease-rife"}`},
	} {
		backend.lastScopes = nil
		w := call(okCase.method, okCase.suffix, okCase.body)
		if w.Code != http.StatusOK {
			t.Fatalf("%s %s expected 200 OK, got %d %s", okCase.method, okCase.suffix, w.Code, w.Body.String())
		}
		if len(backend.lastScopes) != 1 || len(backend.lastScopes[0].InferenceDeployments) != 1 || backend.lastScopes[0].InferenceDeployments[0] != "video-engine-rife" || backend.lastScopes[0].InferenceDeployment != "video-engine-rife" {
			t.Fatalf("%s %s did not narrow scope to video-engine-rife: %+v", okCase.method, okCase.suffix, backend.lastScopes)
		}
	}

	// 3. Omitting ?workload preserves original behavior (all 5 InferenceDeployments).
	backend.lastScopes = nil
	if w := call(http.MethodPost, "warm", `{"leaseId":"lease-rife"}`); w.Code != http.StatusOK {
		t.Fatalf("unfiltered warm expected 200 OK, got %d %s", w.Code, w.Body.String())
	}
	if len(backend.lastScopes) != 1 || len(backend.lastScopes[0].InferenceDeployments) != 5 {
		t.Fatalf("unfiltered warm must preserve all 5 deployments, got %+v", backend.lastScopes)
	}
}
