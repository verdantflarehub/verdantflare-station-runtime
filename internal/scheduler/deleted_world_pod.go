package scheduler

import (
	"context"
	"maps"
	"time"

	"github.com/google/uuid"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Bound to the World worker namespace. Never infer deletion from an empty
// RestartObservation, a missing telemetry attribution, or a failed API call.
type podLister interface {
	List(context.Context, metav1.ListOptions) (*v1.PodList, error)
}

func (s *Service) deletedWorldPodIdle(ctx context.Context, l activeLeaseRow, cards map[string]cardLockState) (map[string]any, map[string]int64) {
	if s.WorldPods == nil || s.Verifier == nil || l.State != "reconciling" ||
		(!sameCanonicalAppID(l.HolderAppID, "world-capture") && !sameCanonicalAppID(l.HolderAppID, "world-mcp")) ||
		l.NodeUID == "" || len(l.GPUUUIDs) == 0 || len(l.GPUUUIDs) != l.CardCount {
		return nil, nil
	}
	uid, err := uuid.Parse(normPodUID(l.PodUID))
	if err != nil || uid == uuid.Nil || uid.String() != normPodUID(l.PodUID) {
		return nil, nil
	}
	pods, err := s.WorldPods.List(ctx, metav1.ListOptions{})
	if err != nil || pods == nil || pods.ResourceVersion == "" || pods.Continue != "" || (pods.RemainingItemCount != nil && *pods.RemainingItemCount != 0) {
		return nil, nil
	}
	for _, p := range pods.Items {
		if p.UID == "" || normPodUID(string(p.UID)) == uid.String() {
			return nil, nil
		}
	}
	free := make(map[string]int64)
	samples := make(map[string]any)
	for _, g := range l.GPUUUIDs {
		c := cards[g]
		if g == "" || free[g] != 0 || c.GPUUUID != g || c.NodeUID != l.NodeUID || !s.idlePendingCard(c, l.PodUID) {
			return nil, nil
		}
		v, err := s.Verifier.VerifyTerminated(ctx, VerifyTerminatedRequest{NodeUID: l.NodeUID, GPUUUID: g, Mode: "card_idle"})
		// The agent tolerates driver noise for manual releases. Automatic recovery
		// needs an explicit zero sample, including when the typed field is omitted.
		raw := v.RawProof
		ts, _ := raw["sampled_at"].(string)
		sampled, parseErr := time.Parse(time.RFC3339Nano, ts)
		if err != nil || !v.Verified || v.ErrorCode != "" || v.UnkillableDState || v.GPUProcessCount != 0 || v.CgroupWorkerCount != 0 ||
			len(v.SurvivingPIDs) != 0 || v.MeasuredUsedVRAMMiB != 0 || v.MeasuredFreeVRAMMiB <= 0 ||
			raw["mode"] != "card_idle" || raw["node_uid"] != l.NodeUID || raw["gpu_uuid"] != g ||
			raw["agent_boot_id"] != c.TelemetryBootID || !explicitZero(raw["measured_used_vram_mib"]) ||
			!explicitZero(raw["gpu_process_count"]) || parseErr != nil || !s.freshIdleSample(sampled) {
			return nil, nil
		}
		free[g] = v.MeasuredFreeVRAMMiB
		samples[g] = raw
	}
	proof := maps.Clone(l.ReclaimProof)
	if proof == nil {
		proof = map[string]any{}
	}
	proof["deleted_pod_idle"] = map[string]any{"pod_uid": uid.String(), "resource_version": pods.ResourceVersion, "cards": samples}
	return proof, free
}

func explicitZero(v any) bool {
	// JSON numbers decode to float64. In-process agents use int and int64.
	return v == float64(0) || v == int64(0) || v == int(0)
}

func (s *Service) freshIdleSample(t time.Time) bool {
	age := s.now().Sub(t)
	return age >= -5*time.Second && age <= s.maxTelemetryAge()
}

func (s *Service) idlePendingCard(c cardLockState, uid string) bool {
	if c.State != "reconciling" || c.StateReason != "PENDING_LEASE_RECONCILIATION" ||
		c.TelemetryBootID == "" || c.TelemetrySampledAt == nil || !s.freshIdleSample(*c.TelemetrySampledAt) ||
		c.MeasuredUsedVRAMMiB != 0 || len(c.AttributedProcesses) != 0 {
		return false
	}
	for _, p := range c.ActiveGPUPods {
		if normPodUID(p.PodUID) == normPodUID(uid) {
			return false
		}
	}
	return true
}
