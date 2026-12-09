package scheduler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type stubStopGate struct {
	desired string
	known   bool
	err     error
}

func (g stubStopGate) CheckDesiredState(context.Context, string) (string, bool, error) {
	return g.desired, g.known, g.err
}

func TestStopGateBlocksStoppedAndUnknownAndForgedHeader(t *testing.T) {
	reg := CallerRegistry{
		sha256.Sum256([]byte("Bearer tok-sr")): {AppID: "image-sr"},
	}

	// 1. Stopped app -> 409 APP_STOPPED.
	svcStopped := &Service{
		Callers:  reg,
		StopGate: stubStopGate{desired: "stopped", known: true},
	}
	h := Handler{Service: svcStopped}
	req := httptest.NewRequest(http.MethodPost, "/internal/v1/gpu-scheduler/leases/acquire", bytes.NewBufferString(`{}`))
	req.Header.Set("Authorization", "Bearer tok-sr")
	req.Header.Set("X-GPU-Holder-App-Id", "image-sr")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), `"APP_STOPPED"`) {
		t.Fatalf("expected 409 APP_STOPPED, got %d %s", w.Code, w.Body.String())
	}

	// 2. Unknown / unreachable desired state -> fail-closed 409 APP_STOPPED.
	svcUnknown := &Service{
		Callers:  reg,
		StopGate: stubStopGate{desired: "", known: false, err: errors.New("sync lost")},
	}
	if _, err := svcUnknown.Acquire(context.Background(), CallerIdentity{AppID: "image-sr"}, AcquireRequest{}); !errors.Is(err, ErrAppStopped) {
		t.Fatalf("expected ErrAppStopped on unknown state, got %v", err)
	}

	// 3. Forged X-GPU-Holder-App-Id header mismatching authenticated caller -> 403 CALLER_IDENTITY_MISMATCH.
	reqForged := httptest.NewRequest(http.MethodPost, "/internal/v1/gpu-scheduler/leases/acquire", bytes.NewBufferString(`{}`))
	reqForged.Header.Set("Authorization", "Bearer tok-sr")
	reqForged.Header.Set("X-GPU-Holder-App-Id", "other-app")
	wForged := httptest.NewRecorder()
	h.ServeHTTP(wForged, reqForged)
	if wForged.Code != http.StatusForbidden || !strings.Contains(wForged.Body.String(), `"CALLER_IDENTITY_MISMATCH"`) {
		t.Fatalf("expected 403 CALLER_IDENTITY_MISMATCH, got %d %s", wForged.Code, wForged.Body.String())
	}

	// 4. Running app passes stop gate.
	svcRunning := &Service{
		Callers:  reg,
		StopGate: stubStopGate{desired: "running", known: true},
	}
	if err := svcRunning.checkStopGate(context.Background(), "image-sr"); err != nil {
		t.Fatalf("expected running app to pass stop gate, got %v", err)
	}
}
