package nodegpu

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAggregateContainerVRAMSumsPerContainerAndCard(t *testing.T) {
	snap := NVMLSnapshot{Processes: []GPUProcessObservation{
		{GPUUUID: "GPU-A", PID: 10, UsedVRAMMiB: 1000},
		{GPUUUID: "GPU-A", PID: 11, UsedVRAMMiB: 500},
		{GPUUUID: "GPU-B", PID: 12, UsedVRAMMiB: 700},
		{GPUUUID: "GPU-A", PID: 13, UsedVRAMMiB: 0},   // N/A graphics process
		{GPUUUID: "GPU-A", PID: 14, UsedVRAMMiB: 300}, // host process, no pod
		{GPUUUID: "GPU-A", PID: 15, UsedVRAMMiB: 200}, // not found in /proc scan
	}}
	procs := []ProcEntry{
		{PID: 10, PodUID: "pod-1", ContainerID: "c1"},
		{PID: 11, PodUID: "pod-1", ContainerID: "c1"},
		{PID: 12, PodUID: "pod-1", ContainerID: "c1"},
		{PID: 13, PodUID: "pod-2", ContainerID: "c2"},
		{PID: 14},
	}
	got := AggregateContainerVRAM(snap, procs)
	want := []ContainerVRAM{
		{GPUUUID: "GPU-A", PodUID: "pod-1", ContainerID: "c1", UsedVRAMMiB: 1500, Processes: 2},
		{GPUUUID: "GPU-A", PodUID: "pod-2", ContainerID: "c2", UsedVRAMMiB: 0, Processes: 1, UnknownProcesses: 1},
		{GPUUUID: "GPU-B", PodUID: "pod-1", ContainerID: "c1", UsedVRAMMiB: 700, Processes: 1},
	}
	if len(got) != len(want) {
		t.Fatalf("rows = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestCollectorServesContainerMetrics(t *testing.T) {
	c := &Collector{NodeUID: "node-1"}
	rec := httptest.NewRecorder()
	c.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `station_gpu_collector_last_sample_timestamp_seconds{node_uid=""} 0`) {
		t.Fatalf("empty metrics: code=%d body=%q", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "station_gpu_container_vram_mib{") {
		t.Fatalf("no container series expected before first sample")
	}

	at := time.Unix(1765600000, 0)
	c.metrics.publish("node-1", at, []ContainerVRAM{{GPUUUID: "GPU-A", PodUID: "pod-1", ContainerID: `c"1`, UsedVRAMMiB: 21180, Processes: 2, UnknownProcesses: 1}})
	rec = httptest.NewRecorder()
	c.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, line := range []string{
		`station_gpu_collector_last_sample_timestamp_seconds{node_uid="node-1"} 1765600000`,
		`station_gpu_container_vram_mib{node_uid="node-1",gpu_uuid="GPU-A",pod_uid="pod-1",container_id="c\"1"} 21180`,
		`station_gpu_container_vram_unknown_processes{node_uid="node-1",gpu_uuid="GPU-A",pod_uid="pod-1",container_id="c\"1"} 1`,
	} {
		if !strings.Contains(body, line) {
			t.Fatalf("missing %q in\n%s", line, body)
		}
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("content type = %q", ct)
	}
}
