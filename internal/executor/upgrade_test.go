package executor

import (
	"context"
	"fmt"
	"github.com/google/uuid"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestUnifiedUpgradeGuard(t *testing.T) {
	r := forceFixture()
	r.Guard.SchemaVersion = 7
	if validateAppCenterRequest(r) == nil {
		t.Fatal("mixed basis")
	}
	r.Guard.ForceBasisOperationId = ""
	if err := validateAppCenterRequest(r); err != nil {
		t.Fatal(err)
	}
	h := appCenterOperationHash(r)
	r.Guard.RequireIdle = true
	if h == appCenterOperationHash(r) {
		t.Fatal("idle not bound")
	}
	r.Guard.SchemaVersion = 2
	if validateAppCenterRequest(r) == nil {
		t.Fatal("legacy idle")
	}
}
func TestUnifiedUpgradeActivity(t *testing.T) {
	for _, tc := range []struct {
		active      int
		idle, apply bool
	}{{0, true, true}, {2, true, false}, {2, false, true}, {-1, false, true}, {-1, true, false}} {
		s := &handoverStub{ready: 1, replies: map[string]handoverReply{"hold": held(0, 0, 0), "release": openReply}}
		probe := s.env().probe
		post := probe.Do
		probe.Do = func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodGet {
				return post(r)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(fmt.Sprintf(`{"schema_version":1,"scope":"installation","active_count":%d,"submitted_count":4}`, tc.active)))}, nil
		}
		rel := forceRelease("0.5.21", forceChannelYAML)
		target := forceTarget()
		target.ForceUpgrade = false
		target.update = &upgradePolicy{idle: tc.idle}
		ctx := context.Background()
		a := upgradeActivity(ctx, rel, target, probe)
		if len(s.calls) != 0 || (tc.active < 0) != (a.ActiveCount == nil) || a.ActiveCount != nil && *a.ActiveCount != int64(tc.active) {
			t.Fatalf("preview %v %v", tc, a)
		}
		applied := false
		id := uuid.NewString()
		err := runUpdate(ctx, rel, target, id, probe, func() error { applied = true; return nil })
		forceHolds.Delete(id)
		if applied != tc.apply || (err == nil) != tc.apply || !applied && (s.actions() != "hold,release" || s.calls[1].operation != id) {
			t.Fatalf("%v %v %v", tc, err, s.calls)
		}
	}
}
