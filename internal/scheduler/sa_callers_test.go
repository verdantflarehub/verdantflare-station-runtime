package scheduler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	saTokenImageSR = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJpbWFnZS1zciJ9.c2ln"
	saTokenExpired = "eyJhbGciOiJSUzI1NiJ9.eyJleHAiOjF9.c2ln"
	saTokenAdmin   = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhZG1pbiJ9.c2ln"
)

type fakeSAAuth struct {
	mu    sync.Mutex
	ids   map[string]string
	calls int
}

func (f *fakeSAAuth) AuthenticateServiceAccount(_ context.Context, token string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if id, ok := f.ids[token]; ok {
		return id, nil
	}
	return "", errors.New("UNAUTHENTICATED")
}

type mutableStopGate struct {
	mu      sync.Mutex
	desired string
}

func (g *mutableStopGate) set(v string) { g.mu.Lock(); g.desired = v; g.mu.Unlock() }
func (g *mutableStopGate) CheckDesiredState(context.Context, string) (string, bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.desired, g.desired != "", nil
}

func serveLease(h Handler, method, path, token, holder, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if holder != "" {
		req.Header.Set("X-GPU-Holder-App-Id", holder)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func expectCode(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if w.Code != status || (code != "" && !strings.Contains(w.Body.String(), `"`+code+`"`)) {
		t.Fatalf("expected %d %s, got %d %s", status, code, w.Code, w.Body.String())
	}
}

// Operator control planes authenticate to :5056 with projected SA tokens.
func TestServiceAccountCallerAuthenticationOnLeaseRoutes(t *testing.T) {
	auth := &fakeSAAuth{ids: map[string]string{saTokenImageSR: "image-sr", saTokenAdmin: "station-admin"}}
	gate := &mutableStopGate{desired: "stopped"}
	svc := &Service{
		Callers: CallerRegistry{
			sha256.Sum256([]byte("Bearer static-image-mcp-token")): {AppID: "image-mcp", Kind: CallerConsumer},
			sha256.Sum256([]byte("Bearer static-admin-token")):     {AppID: "station-admin", Kind: CallerAdmin},
		},
		ServiceAccountCallers: auth,
		StopGate:              gate,
	}
	h := Handler{Service: svc}
	const acquire = "/internal/v1/gpu-scheduler/leases/acquire"

	// 401: missing, invalid, expired or unbound token.
	expectCode(t, serveLease(h, http.MethodPost, acquire, "", "", `{}`), http.StatusUnauthorized, "UNAUTHENTICATED")
	expectCode(t, serveLease(h, http.MethodPost, acquire, saTokenExpired, "image-sr", `{}`), http.StatusUnauthorized, "UNAUTHENTICATED")
	expectCode(t, serveLease(h, http.MethodPost, acquire, "not-a-jwt", "", `{}`), http.StatusUnauthorized, "UNAUTHENTICATED")
	// An SA mapped to a privileged static identity is refused.
	expectCode(t, serveLease(h, http.MethodPost, acquire, saTokenAdmin, "", `{}`), http.StatusUnauthorized, "UNAUTHENTICATED")

	// 403: forged holder header or body on every lease route.
	expectCode(t, serveLease(h, http.MethodPost, acquire, saTokenImageSR, "image-mcp", `{}`), http.StatusForbidden, "CALLER_IDENTITY_MISMATCH")
	expectCode(t, serveLease(h, http.MethodPost, acquire, saTokenImageSR, "", `{"holder_app_id":"image-mcp"}`), http.StatusForbidden, "CALLER_IDENTITY_MISMATCH")
	for _, action := range []string{"heartbeat", "release", "downgrade"} {
		expectCode(t, serveLease(h, http.MethodPost, "/internal/v1/gpu-scheduler/leases/lease-x/"+action, saTokenImageSR, "video-mcp", `{}`), http.StatusForbidden, "CALLER_IDENTITY_MISMATCH")
	}
	// SA callers are confined to lease routes.
	expectCode(t, serveLease(h, http.MethodPost, "/internal/v1/gpu-guard/seal", saTokenImageSR, "", `{}`), http.StatusForbidden, "CALLER_IDENTITY_MISMATCH")

	// 409: stopped app may not acquire, with or without a matching holder header.
	expectCode(t, serveLease(h, http.MethodPost, acquire, saTokenImageSR, "image-sr", `{}`), http.StatusConflict, "APP_STOPPED")
	expectCode(t, serveLease(h, http.MethodPost, acquire, saTokenImageSR, "", `{"holder_app_id":"image-sr"}`), http.StatusConflict, "APP_STOPPED")

	// Heartbeat and release of an in-flight lease pass authentication and the
	// stop gate (the invalid lease id is rejected by the ledger, not by auth).
	for _, action := range []string{"heartbeat", "release"} {
		expectCode(t, serveLease(h, http.MethodPost, "/internal/v1/gpu-scheduler/leases/lease-x/"+action, saTokenImageSR, "image-sr", `{"idempotency_key":"k"}`), http.StatusBadRequest, "INVALID_REQUEST")
	}

	// Static tokens keep working beside SA tokens.
	expectCode(t, serveLease(h, http.MethodPost, acquire, "static-image-mcp-token", "image-sr", `{}`), http.StatusForbidden, "CALLER_IDENTITY_MISMATCH")
	expectCode(t, serveLease(h, http.MethodPost, acquire, "static-image-mcp-token", "image-mcp", `{}`), http.StatusConflict, "APP_STOPPED")

	// Positive TokenReviews are cached briefly; failures are never cached.
	before := auth.calls
	serveLease(h, http.MethodPost, acquire, saTokenImageSR, "image-sr", `{}`)
	if auth.calls != before {
		t.Fatalf("expected cached SA identity, TokenReview calls %d -> %d", before, auth.calls)
	}
	before = auth.calls
	serveLease(h, http.MethodPost, acquire, saTokenExpired, "", `{}`)
	serveLease(h, http.MethodPost, acquire, saTokenExpired, "", `{}`)
	if auth.calls != before+2 {
		t.Fatalf("failed TokenReview must not be cached: %d -> %d", before, auth.calls)
	}
	svc.Now = func() time.Time { return time.Now().Add(2 * saCacheTTL) }
	before = auth.calls
	serveLease(h, http.MethodPost, acquire, saTokenImageSR, "image-sr", `{}`)
	if auth.calls != before+1 {
		t.Fatal("expired cache entry must re-run TokenReview")
	}
}

// Full D2 lease path with a real ledger: an SA-authenticated operator holds an
// in-flight lease across stop, may heartbeat and release it, and cannot start
// a new one until desired_state returns to running.
func TestServiceAccountLeaseLifecycleAcrossStopDatabase(t *testing.T) {
	fix := setupSchedulerDB(t)
	ctx := context.Background()
	gate := &mutableStopGate{desired: "running"}
	fix.svc.StopGate = gate
	fix.svc.ServiceAccountCallers = &fakeSAAuth{ids: map[string]string{saTokenImageSR: "image-sr"}}
	h := Handler{Service: fix.svc}

	w := serveLease(h, http.MethodPost, "/internal/v1/gpu-scheduler/leases/acquire", saTokenImageSR, "image-sr",
		`{"idempotency_key":"sr-1","consumer_kind":"moss-image","attempt_id":"att-sr-1","candidate_gpu_uuids":["GPU-0000"]}`)
	if w.Code != http.StatusOK {
		t.Fatalf("SA acquire: %d %s", w.Code, w.Body.String())
	}
	var lease LeaseDecision
	if err := json.Unmarshal(w.Body.Bytes(), &lease); err != nil || lease.HolderAppID != "image-sr" || lease.State != "leased" {
		t.Fatalf("lease not bound to SA app: %+v err=%v", lease, err)
	}
	if n, err := fix.svc.ActiveLeaseCount(ctx, "image-sr"); err != nil || n != 1 {
		t.Fatalf("active lease count = %d err=%v", n, err)
	}

	gate.set("stopped")
	expectCode(t, serveLease(h, http.MethodPost, "/internal/v1/gpu-scheduler/leases/acquire", saTokenImageSR, "image-sr",
		`{"idempotency_key":"sr-2","consumer_kind":"moss-image","attempt_id":"att-sr-2"}`), http.StatusConflict, "APP_STOPPED")

	hb, _ := json.Marshal(HeartbeatRequest{IdempotencyKey: "hb-1", FencingToken: lease.FencingToken})
	w = serveLease(h, http.MethodPost, "/internal/v1/gpu-scheduler/leases/"+lease.LeaseID+"/heartbeat", saTokenImageSR, "image-sr", string(hb))
	if w.Code != http.StatusOK {
		t.Fatalf("in-flight heartbeat after stop: %d %s", w.Code, w.Body.String())
	}
	rel, _ := json.Marshal(ReleaseRequest{IdempotencyKey: "rel-1", FencingToken: lease.FencingToken, WorkerSettled: true})
	w = serveLease(h, http.MethodPost, "/internal/v1/gpu-scheduler/leases/"+lease.LeaseID+"/release", saTokenImageSR, "image-sr", string(rel))
	if w.Code != http.StatusOK {
		t.Fatalf("in-flight release after stop: %d %s", w.Code, w.Body.String())
	}
	if n, err := fix.svc.ActiveLeaseCount(ctx, "image-sr"); err != nil || n != 0 {
		t.Fatalf("lease not drained after release: %d err=%v", n, err)
	}
	// D-S7-10: immediately after explicit release, StopDrainLeaseCount holds stop
	// scaling for PostReleaseFinalizationGrace (5s) so the operator control plane
	// can commit status="succeeded" to PostgreSQL, then clears once 5s elapses.
	if n, err := fix.svc.StopDrainLeaseCount(ctx, "image-sr"); err != nil || n != 1 {
		t.Fatalf("expected StopDrainLeaseCount=1 during 5s post-release finalization grace, got %d err=%v", n, err)
	}
	if n, err := fix.svc.StopDrainLeaseCount(ctx, "world-dlss5"); err != nil || n != 0 {
		t.Fatalf("expected idle app StopDrainLeaseCount=0, got %d err=%v", n, err)
	}
	fix.advanceTime(PostReleaseFinalizationGrace + 100*time.Millisecond)
	if n, err := fix.svc.StopDrainLeaseCount(ctx, "image-sr"); err != nil || n != 0 {
		t.Fatalf("expected StopDrainLeaseCount=0 after 5s post-release grace, got %d err=%v", n, err)
	}
}
