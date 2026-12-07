package scheduler

import (
	"testing"
	"time"
)

func TestMusicWarmResidencyAdmission(t *testing.T) {
	now := time.Now()
	spec, _ := DefaultConsumerSpec("music3")
	req := AcquireRequest{HolderAppID: "app-music", NodeUID: "node", PodUID: "pod", ContainerID: "container", BootID: "boot", PeakBudgetMiB: spec.PeakBudgetMiB, StartupFreeMinMiB: spec.StartupFreeMinMiB, PriorityClass: spec.Priority, HeadroomOverrideMiB: spec.HeadroomOverrideMiB}
	card := cardLockState{NodeUID: "node", GPUUUID: "gpu", TotalVRAMMiB: 32768, MeasuredUsedVRAMMiB: 24576, MeasuredFreeVRAMMiB: 8192, AdmissionMode: AdmissionActive, State: "ready", TelemetrySampledAt: &now, AttributedProcesses: []AttributedGPUProcess{{PodUID: "pod", ContainerID: "container", UsedVRAMMiB: 24576}}}
	residency := residencyRow{NodeUID: "node", GPUUUID: "gpu", PodUID: "pod", ContainerID: "container", BootID: "boot", AppID: "music", TemplateUpgraded: true, ResidencyState: "idle_evictable"}
	for _, name := range []string{"warm", "wrong-app", "wrong-boot", "wrong-pod", "wrong-container", "missing-identity", "stale", "human", "dirty", "active", "no-proof", "no-residency", "leased", "other-card", "unupgraded"} {
		t.Run(name, func(t *testing.T) {
			c, r, q := card, residency, req
			var leases []activeLeaseRow
			switch name {
			case "wrong-app":
				q.HolderAppID = "speech"
			case "wrong-boot":
				q.BootID = "restarted"
			case "wrong-pod":
				q.PodUID = "other"
			case "wrong-container":
				q.ContainerID = "sidecar"
			case "missing-identity":
				q.ContainerID = ""
			case "stale":
				old := now.Add(-time.Hour)
				c.TelemetrySampledAt = &old
			case "human":
				r.HumanProtected = true
			case "dirty":
				r.Dirty = true
			case "active":
				r.ResidencyState = "active_compute"
			case "no-proof":
				c.AttributedProcesses = nil
			case "no-residency":
				r.PodUID = "other"
			case "leased":
				leases = []activeLeaseRow{{LeaseID: "other", PodUID: "pod", ContainerID: "container", GPUUUIDs: []string{"gpu"}, State: "running", PeakBudgetMiB: 29696}}
			case "other-card":
				r.GPUUUID = "other"
			case "unupgraded":
				r.TemplateUpgraded = false
			}
			rs := []residencyRow{r}
			acc := computeCardAccounting(c, leases, rs, "new")
			fit := evaluateWarmCardFit(c, acc, nil, leases, rs, q, "new", now, time.Minute, nil)
			if fit.ImmediateFit != (name == "warm") {
				t.Fatalf("%s: %+v", name, fit)
			}
			if name == "warm" {
				cold := evaluateCardFit(c, acc, nil, "new", q.PeakBudgetMiB, q.StartupFreeMinMiB, q.HeadroomOverrideMiB, q.PriorityClass, now, time.Minute, nil)
				if cold.ImmediateFit {
					t.Fatal("fixture does not reproduce missing warm credit")
				}
			}
		})
	}
}
