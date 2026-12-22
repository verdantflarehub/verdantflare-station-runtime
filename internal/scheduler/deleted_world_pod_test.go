package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type worldPodList struct {
	pods *v1.PodList
	err  error
}

func (p worldPodList) List(context.Context, metav1.ListOptions) (*v1.PodList, error) {
	return p.pods, p.err
}

func TestDeletedWorldPodIdleProof(t *testing.T) {
	const uid = "00000000-0000-4000-8000-000000000001"
	now := time.Now().UTC()
	for _, tc := range []string{"idle", "list error", "partial", "still present", "agent error", "process", "2 MiB", "16 MiB", "agent 17", "raw 17", "card 17", "raw process", "missing count", "missing measurement", "wrong GPU", "stale", "unhealthy", "other app", "not reconciling", "another card busy"} {
		t.Run(tc, func(t *testing.T) {
			l := activeLeaseRow{HolderAppID: "world-capture", PodUID: uid, State: "reconciling", NodeUID: "node", GPUUUIDs: []string{"gpu"}, CardCount: 1, ReclaimProof: map[string]any{"original": true}}
			pods := worldPodList{pods: &v1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: "123"}}}
			card := cardLockState{NodeUID: "node", GPUUUID: "gpu", State: "reconciling", StateReason: "PENDING_LEASE_RECONCILIATION", TelemetrySampledAt: &now, TelemetryBootID: "boot"}
			raw := map[string]any{"mode": "card_idle", "node_uid": "node", "agent_boot_id": "boot", "gpu_uuid": "gpu", "gpu_process_count": float64(0), "measured_used_vram_mib": float64(0), "sampled_at": now.Format(time.RFC3339Nano)}
			agent := &fakeVerifier{defRes: VerifyTerminatedResult{Verified: true, MeasuredFreeVRAMMiB: 32000, RawProof: raw}}
			switch tc {
			case "list error":
				pods.err = errors.New("forbidden")
			case "partial":
				pods.pods.Continue = "more"
			case "still present":
				pods.pods.Items = []v1.Pod{{ObjectMeta: metav1.ObjectMeta{UID: types.UID(uid)}}}
			case "agent error":
				agent.defErr = ErrNodeStateUnknown
			case "process":
				agent.defRes.GPUProcessCount = 1
			case "2 MiB", "16 MiB":
				used := int64(2)
				if tc == "16 MiB" {
					used = 16
				}
				card.MeasuredUsedVRAMMiB = used
				agent.defRes.MeasuredUsedVRAMMiB = used
				raw["measured_used_vram_mib"] = float64(used)
			case "agent 17":
				agent.defRes.MeasuredUsedVRAMMiB = 17
			case "raw 17":
				raw["measured_used_vram_mib"] = float64(17)
			case "card 17":
				card.MeasuredUsedVRAMMiB = 17
			case "raw process":
				raw["gpu_process_count"] = float64(1)
			case "missing count":
				delete(raw, "gpu_process_count")
			case "missing measurement":
				delete(raw, "measured_used_vram_mib")
			case "wrong GPU":
				raw["gpu_uuid"] = "other"
			case "stale":
				raw["sampled_at"] = now.Add(-time.Minute).Format(time.RFC3339Nano)
			case "unhealthy":
				card.StateReason = "TELEMETRY_UNHEALTHY"
			case "other app":
				l.HolderAppID = "blender"
			case "not reconciling":
				l.State = "running"
			case "another card busy":
				l.GPUUUIDs = append(l.GPUUUIDs, "gpu2")
				l.CardCount = 2
			}
			svc := Service{WorldPods: pods, Verifier: agent, Now: func() time.Time { return now }}
			cards := map[string]cardLockState{"gpu": card}
			if tc == "another card busy" {
				card.GPUUUID = "gpu2"
				card.MeasuredUsedVRAMMiB = 42
				cards["gpu2"] = card
			}
			proof, free := svc.deletedWorldPodIdle(context.Background(), l, cards)
			if tc != "idle" && tc != "2 MiB" && tc != "16 MiB" {
				if proof != nil || free != nil {
					t.Fatal("unsafe release")
				}
				return
			}
			if proof["original"] != true || proof["deleted_pod_idle"] == nil || free["gpu"] != 32000 || len(agent.calls) != 1 || agent.calls[0].Mode != "card_idle" {
				t.Fatalf("proof=%v free=%v", proof, free)
			}
		})
	}
}
