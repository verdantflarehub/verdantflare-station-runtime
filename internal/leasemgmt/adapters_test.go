package leasemgmt

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/telemetry"
)

type fakeProm struct {
	queries []string
	ranges  []time.Time
}

func (f *fakeProm) QueryScalar(_ context.Context, q string) (float64, bool, error) {
	f.queries = append(f.queries, q)
	if strings.Contains(q, "unknown_processes") {
		return 0, true, nil
	}
	return 1000, true, nil
}

func (f *fakeProm) QueryRange(_ context.Context, _ string, start, _ time.Time, _ time.Duration) ([]telemetry.Point, error) {
	f.ranges = append(f.ranges, start)
	return nil, nil
}

// A hold activated moments after the previous tenant left must not inherit its memory:
// the peak window starts one step after activation and is never widened into the past.
func TestCardPeakNeverLooksBeforeActivation(t *testing.T) {
	f := &fakeProm{}
	p := PromPeaks{Prom: f}
	pods := []string{"8675e30e-08e3-4f2b-96b4-47d245e210d1", "not-a-uid\"}) or vector(1e9"}
	act := time.Now().Add(-10 * time.Second)
	if _, ok, err := p.CardPeak(context.Background(), "GPU-1", pods, act, act.Add(10*time.Second)); ok || err != nil || len(f.queries) != 0 {
		t.Fatalf("short window: ok=%v err=%v queries=%v, want skipped", ok, err, f.queries)
	}
	if _, ok, _ := p.CardPeak(context.Background(), "GPU-1", pods, act, act.Add(75*time.Second)); !ok {
		t.Fatal("75s window should be measured")
	}
	last := f.queries[len(f.queries)-1]
	if !strings.Contains(last, "[60s:15s]") {
		t.Fatalf("peak query %q, want a 60s window (75s minus one step)", last)
	}
	// Only the holder's pods count (design 第 4 章); a malformed pod id is dropped.
	if !strings.Contains(last, `pod_uid=~"8675e30e-08e3-4f2b-96b4-47d245e210d1"`) || strings.Contains(last, "vector") {
		t.Fatalf("peak query %q must filter to the holder's pod only", last)
	}
	if _, err := p.CardSeries(context.Background(), "GPU-1", pods, act, act.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got := f.ranges[0]; !got.Equal(act.Add(peakStep)) {
		t.Fatalf("series start %v, want activation + one step", got)
	}
}
