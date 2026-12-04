package scheduler

import (
	"context"
	"crypto/sha256"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGuardLifecycle(t *testing.T) {
	ctx := context.Background()
	req := GuardRequest{LeaseID: "00000000-0000-4000-8000-000000000001", Generation: 2, WorkerUID: "pod"}
	caller := CallerIdentity{Kind: CallerConsumer, AppID: "world"}
	lease := guardLease{owner: "world", generation: 2, state: "running", cards: []string{"gpu"}, target: VerifyTerminatedRequest{NodeUID: "node", PodUID: "pod", ContainerID: "container"}}
	verifier := &fakeVerifier{defRes: VerifyTerminatedResult{Verified: true, ContainerExited: true}}
	if _, err := lease.transition(ctx, caller, req, "reclaim", verifier); err != ErrLeaseInactive {
		t.Fatal(err)
	}
	seal, err := lease.transition(ctx, caller, req, "seal", verifier)
	if err != nil {
		t.Fatal(err)
	}
	lease.seal, lease.state = seal, "reclaiming"
	if got, err := lease.transition(ctx, caller, req, "seal", nil); err != nil || got != seal {
		t.Fatal(got, err)
	}
	verifier.defRes.GPUProcessCount = 1
	if _, err := lease.transition(ctx, caller, req, "reclaim", verifier); err != ErrReclaimQuarantined {
		t.Fatal(err)
	}
	verifier.defRes.GPUProcessCount = 0
	receipt, err := lease.transition(ctx, caller, req, "reclaim", verifier)
	if err != nil || receipt.ReceiptID == seal.ReceiptID {
		t.Fatal(receipt, err)
	}
	lease.reclaim, lease.state = receipt, "released"
	if got, err := lease.transition(ctx, caller, req, "reclaim", nil); err != nil || got != receipt {
		t.Fatal(got, err)
	}
	for _, action := range []string{"seal", "reclaim"} {
		for _, bad := range []GuardRequest{{Generation: 1, WorkerUID: "pod"}, {Generation: 2, WorkerUID: "other"}} {
			if _, err := lease.transition(ctx, caller, bad, action, nil); err != ErrVersionConflict {
				t.Fatal(action, bad, err)
			}
		}
	}
}

func TestGuardHTTPRoutes(t *testing.T) {
	handler := Handler{Service: &Service{Callers: CallerRegistry{sha256.Sum256([]byte("Bearer guard-token")): CallerIdentity{Kind: CallerConsumer, AppID: "world"}}}}
	for _, action := range []string{"seal", "reclaim"} {
		req := httptest.NewRequest("POST", "/internal/v1/gpu-guard/"+action, strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer guard-token")
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != 400 || !strings.Contains(res.Body.String(), "INVALID_REQUEST") {
			t.Fatal(action, res.Code, res.Body)
		}
	}
}
