package leasemgmt

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/scheduler"
)

func TestSuggestBudgetIsCeilPeakTimes1_2(t *testing.T) {
	for peak, want := range map[int64]int64{21180: 25416, 24576: 29492, 1: 2, 10: 12} {
		if got := suggestBudget(peak); got != want {
			t.Fatalf("suggestBudget(%d)=%d want %d", peak, got, want)
		}
	}
}

func TestWindowsOverlap(t *testing.T) {
	at := func(h int) time.Time { return time.Date(2026, 12, 13, h, 0, 0, 0, time.UTC) }
	ptr := func(t time.Time) *time.Time { return &t }
	cases := []struct {
		aS   time.Time
		aE   *time.Time
		bS   time.Time
		bE   *time.Time
		want bool
	}{
		{at(10), ptr(at(12)), at(12), ptr(at(13)), false},
		{at(10), ptr(at(12)), at(11), ptr(at(13)), true},
		{at(10), nil, at(20), ptr(at(21)), true},
		{at(20), ptr(at(21)), at(10), nil, true},
		{at(10), ptr(at(11)), at(9), ptr(at(10)), false},
	}
	for i, c := range cases {
		if got := windowsOverlap(c.aS, c.aE, c.bS, c.bE); got != c.want {
			t.Fatalf("case %d: got %v want %v", i, got, c.want)
		}
	}
}

func TestChooseCard(t *testing.T) {
	cards := []scheduler.LockedCard{{GPUUUID: "GPU-1", GPUIndex: 1, HoldCapacityMiB: 29952}, {GPUUUID: "GPU-0", GPUIndex: 0, HoldCapacityMiB: 29952}}
	start := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	c, err := chooseCard(cards, nil, "", 8192, start, &end)
	if err != nil || c.GPUUUID != "GPU-0" {
		t.Fatalf("lowest index first: %+v %v", c, err)
	}
	open := []Hold{{GPUUUID: "GPU-0", StartAt: start.Add(-time.Hour)}}
	c, err = chooseCard(cards, open, "", 8192, start, &end)
	if err != nil || c.GPUUUID != "GPU-1" {
		t.Fatalf("skip card with overlapping open hold: %+v %v", c, err)
	}
	if _, err := chooseCard(cards, open, "GPU-0", 8192, start, &end); !errors.Is(err, ErrConflict) {
		t.Fatalf("preferred card overlap must conflict: %v", err)
	}
	if _, err := chooseCard(cards, open, "GPU-X", 8192, start, &end); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown preferred card must be invalid: %v", err)
	}
	both := append(open, Hold{GPUUUID: "GPU-1", StartAt: start})
	if _, err := chooseCard(cards, both, "", 8192, start, &end); !errors.Is(err, ErrConflict) {
		t.Fatalf("both cards taken must conflict: %v", err)
	}
}

// T4 S5: GPU 0 carried 1024 MiB of quarantined memory, so a 29492 MiB stage hold
// could never be admitted there; card choice must skip it rather than pick by index.
func TestChooseCardSkipsCardsThatCannotFitBudget(t *testing.T) {
	cards := []scheduler.LockedCard{
		{GPUUUID: "GPU-0", GPUIndex: 0, HoldCapacityMiB: 32607 - 607 - 1024 - 2048},
		{GPUUUID: "GPU-1", GPUIndex: 1, HoldCapacityMiB: 32607 - 607 - 2048},
	}
	start := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	c, err := chooseCard(cards, nil, "", 29492, start, &end)
	if err != nil || c.GPUUUID != "GPU-1" {
		t.Fatalf("budget 29492 must skip quarantined GPU-0: %+v %v", c, err)
	}
	if _, err := chooseCard(cards, nil, "GPU-0", 29492, start, &end); !errors.Is(err, ErrCapacity) {
		t.Fatalf("preferred card too small must be ErrCapacity: %v", err)
	}
	busy := []Hold{{GPUUUID: "GPU-1", StartAt: start}}
	if _, err := chooseCard(cards, busy, "", 29492, start, &end); !errors.Is(err, ErrCapacity) {
		t.Fatalf("only free card too small must be ErrCapacity: %v", err)
	}
	if c, err := chooseCard(cards, busy, "", 8192, start, &end); err != nil || c.GPUUUID != "GPU-0" {
		t.Fatalf("small budget still fits GPU-0: %+v %v", c, err)
	}
}

type stubSealer struct {
	pod string
	err error
}

func (s stubSealer) SealLease(context.Context, string) (string, error) { return s.pod, s.err }

type stubIdle struct {
	called []string
	err    error
}

func (s *stubIdle) ReleaseCardIdle(_ context.Context, leaseID string) error {
	s.called = append(s.called, leaseID)
	return s.err
}

func TestTerminateAndSettleCardIdleBestEffort(t *testing.T) {
	ctx := context.Background()
	pods := &fakePods{}
	idle := &stubIdle{}
	svc := &Service{Sealer: stubSealer{pod: "pod-unobserved-1"}, Pods: pods, Idle: idle}
	if err := svc.terminateAndSettleCardIdle(ctx, "lease-1"); err != nil {
		t.Fatalf("expected clean settle: %v", err)
	}
	if !pods.has("pod-unobserved-1") || len(idle.called) != 1 || idle.called[0] != "lease-1" {
		t.Fatalf("expected pod deleted and ReleaseCardIdle called once, pods=%v idle=%v", pods.deleted, idle.called)
	}

	// Failed card_idle proof (e.g. GPU still busy) must not fail TerminateLease.
	idleBusy := &stubIdle{err: scheduler.ErrWorkerNotSettled}
	svcBusy := &Service{Sealer: stubSealer{pod: "pod-unobserved-2"}, Pods: pods, Idle: idleBusy}
	if err := svcBusy.terminateAndSettleCardIdle(ctx, "lease-2"); err != nil {
		t.Fatalf("card_idle failure must be best-effort logged only, got %v", err)
	}
	if len(idleBusy.called) != 1 || idleBusy.called[0] != "lease-2" {
		t.Fatalf("expected ReleaseCardIdle attempted once, got %v", idleBusy.called)
	}

	// Seal failure aborts before calling ReleaseCardIdle.
	idleSkipped := &stubIdle{}
	svcSealFail := &Service{Sealer: stubSealer{err: errors.New("seal failed")}, Pods: pods, Idle: idleSkipped}
	if err := svcSealFail.terminateAndSettleCardIdle(ctx, "lease-3"); err == nil || len(idleSkipped.called) != 0 {
		t.Fatalf("expected seal failure without ReleaseCardIdle, err=%v idle=%v", err, idleSkipped.called)
	}
}
