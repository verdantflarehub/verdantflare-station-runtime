package leasemgmt

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/telemetry"
)

// KubePodKiller deletes pods by UID inside the configured namespaces.
type KubePodKiller struct {
	Client     kubernetes.Interface
	Namespaces []string
}

func (k KubePodKiller) DeletePodByUID(ctx context.Context, podUID string) error {
	podUID = strings.TrimSpace(podUID)
	if podUID == "" || k.Client == nil {
		return nil
	}
	for _, ns := range k.Namespaces {
		pods, err := k.Client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			return err
		}
		for _, p := range pods.Items {
			if string(p.UID) != podUID {
				continue
			}
			uid := types.UID(podUID)
			err := k.Client.CoreV1().Pods(ns).Delete(ctx, p.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
			if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
				return nil
			}
			return err
		}
	}
	return nil
}

// promQuerier is the subset of telemetry.PromClient used here.
type promQuerier interface {
	QueryScalar(ctx context.Context, promQL string) (float64, bool, error)
	QueryRange(ctx context.Context, promQL string, start, end time.Time, step time.Duration) ([]telemetry.Point, error)
}

// PromPeaks reads card VRAM from the collector's per-container metric and falls back to
// DCGM whole-card usage when the card has processes whose NVML memory is unavailable.
type PromPeaks struct {
	Prom promQuerier
}

func promLabel(v string) string {
	return strconv.Quote(v)
}

// peakStep matches the [window:15s] subquery resolution used for peaks.
const peakStep = 15 * time.Second

// containerSum sums the per-container VRAM of the given pods on the card. Pod UIDs
// are Kubernetes UUIDs; anything else is dropped so the regex cannot be widened.
func containerSum(gpu string, pods []string) string {
	safe := make([]string, 0, len(pods))
	for _, p := range pods {
		if podUIDPattern.MatchString(p) {
			safe = append(safe, p)
		}
	}
	if len(safe) == 0 {
		safe = append(safe, "none")
	}
	return fmt.Sprintf(`sum(station_gpu_container_vram_mib{gpu_uuid=%s,pod_uid=~%s})`, promLabel(gpu), promLabel(strings.Join(safe, "|")))
}

var podUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func dcgmUsed(gpu string) string {
	return fmt.Sprintf(`max(DCGM_FI_DEV_FB_USED{UUID=%s})`, promLabel(gpu))
}

func (p PromPeaks) unknownProcesses(ctx context.Context, gpu string, window time.Duration) bool {
	q := fmt.Sprintf(`max_over_time(sum(station_gpu_container_vram_unknown_processes{gpu_uuid=%s})[%ds:15s])`, promLabel(gpu), int64(window/time.Second))
	v, ok, err := p.Prom.QueryScalar(ctx, q)
	return err == nil && ok && v > 0
}

func (p PromPeaks) CardPeak(ctx context.Context, gpu string, pods []string, since, now time.Time) (int64, bool, error) {
	// Measure only the hold's own window. Each subquery step reads the latest sample
	// at or before it, so start one step after activation: earlier steps could still
	// see the previous tenant's memory draining from the card. A window shorter than
	// one step waits for the next refresh instead of being widened into the past.
	window := now.Sub(since.Add(peakStep))
	if window < peakStep {
		return 0, false, nil
	}
	if window > 7*24*time.Hour {
		window = 7 * 24 * time.Hour
	}
	base := containerSum(gpu, pods)
	if p.unknownProcesses(ctx, gpu, window) {
		base = dcgmUsed(gpu)
	}
	q := fmt.Sprintf(`max_over_time(%s[%ds:15s])`, base, int64(window/time.Second))
	if !now.IsZero() && time.Since(now) > time.Minute {
		q += fmt.Sprintf(" @ %d", now.Unix())
	}
	v, ok, err := p.Prom.QueryScalar(ctx, q)
	if err != nil || !ok || math.IsNaN(v) {
		return 0, false, err
	}
	return int64(math.Ceil(v)), true, nil
}

func (p PromPeaks) CardSeries(ctx context.Context, gpu string, pods []string, from, to time.Time) ([]UsagePoint, error) {
	// Same rule as CardPeak: the first point must not read the previous tenant's samples.
	from = from.Add(peakStep)
	if !to.After(from) {
		return nil, nil
	}
	base := containerSum(gpu, pods)
	if p.unknownProcesses(ctx, gpu, to.Sub(from)) {
		base = dcgmUsed(gpu)
	}
	pts, err := p.Prom.QueryRange(ctx, base, from, to, time.Minute)
	if err != nil {
		return nil, err
	}
	out := make([]UsagePoint, 0, len(pts))
	for _, pt := range pts {
		out = append(out, UsagePoint{At: pt.At, MiB: int64(math.Ceil(pt.Value))})
	}
	return out, nil
}
