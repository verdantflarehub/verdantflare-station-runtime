package scheduler

import "testing"

func TestHoldGate(t *testing.T) {
	holds := []openCardHold{
		{HoldID: "h-world", GPUUUID: "GPU-0000", HolderAppID: "world-stage-ue5", State: "active"},
	}
	other := newHoldGate(holds, "app-video")
	if b, blocked := other.block("GPU-0000"); !blocked || b.Reason != HoldBlockingReason || b.HoldID != "h-world" {
		t.Fatalf("foreign app must be blocked on held card: %+v %v", b, blocked)
	}
	if _, blocked := other.block("GPU-0001"); blocked {
		t.Fatal("foreign app must keep the other card")
	}
	holder := newHoldGate(holds, "world-stage-ue5")
	if _, blocked := holder.block("GPU-0000"); blocked {
		t.Fatal("holder must be admitted on its held card")
	}
	if b, blocked := holder.block("GPU-0001"); !blocked || b.Reason != HoldHolderPinnedReason {
		t.Fatalf("holder must be steered to its held card: %+v %v", b, blocked)
	}
	ending := newHoldGate([]openCardHold{{HoldID: "h-end", GPUUUID: "GPU-0000", HolderAppID: "world-stage-ue5", State: "ending"}}, "world-stage-ue5")
	if b, blocked := ending.block("GPU-0000"); !blocked || b.Reason != HoldBlockingReason {
		t.Fatalf("ending hold closes the card to its holder too: %+v %v", b, blocked)
	}
	if _, blocked := ending.block("GPU-0001"); blocked {
		t.Fatal("ending hold must not pin the holder anywhere")
	}
	if _, blocked := newHoldGate(nil, "app-video").block("GPU-0000"); blocked {
		t.Fatal("no holds, no blocks")
	}
}
