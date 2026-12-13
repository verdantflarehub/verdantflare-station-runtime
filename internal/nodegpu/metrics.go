package nodegpu

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

// ContainerVRAM is the per-container GPU memory derived from one collector sample:
// the sum of every NVML process of that container on one physical GPU.
type ContainerVRAM struct {
	GPUUUID          string
	PodUID           string
	ContainerID      string
	UsedVRAMMiB      int64
	Processes        int
	UnknownProcesses int // processes whose NVML used_memory was N/A (recorded as 0)
}

type containerKey struct {
	gpuUUID     string
	podUID      string
	containerID string
}

// AggregateContainerVRAM joins NVML processes with /proc attribution by PID.
// Processes without a pod (host processes) are skipped.
func AggregateContainerVRAM(snap NVMLSnapshot, procs []ProcEntry) []ContainerVRAM {
	byPID := make(map[int]ProcEntry, len(procs))
	for _, p := range procs {
		byPID[p.PID] = p
	}
	agg := map[containerKey]*ContainerVRAM{}
	for _, gp := range snap.Processes {
		p, ok := byPID[gp.PID]
		if !ok || strings.TrimSpace(p.PodUID) == "" {
			continue
		}
		k := containerKey{gpuUUID: gp.GPUUUID, podUID: p.PodUID, containerID: p.ContainerID}
		row := agg[k]
		if row == nil {
			row = &ContainerVRAM{GPUUUID: gp.GPUUUID, PodUID: p.PodUID, ContainerID: p.ContainerID}
			agg[k] = row
		}
		row.Processes++
		if gp.UsedVRAMMiB > 0 {
			row.UsedVRAMMiB += gp.UsedVRAMMiB
		} else {
			row.UnknownProcesses++
		}
	}
	out := make([]ContainerVRAM, 0, len(agg))
	for _, row := range agg {
		out = append(out, *row)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].GPUUUID != out[j].GPUUUID {
			return out[i].GPUUUID < out[j].GPUUUID
		}
		if out[i].PodUID != out[j].PodUID {
			return out[i].PodUID < out[j].PodUID
		}
		return out[i].ContainerID < out[j].ContainerID
	})
	return out
}

// containerMetrics holds the latest published per-container snapshot.
type containerMetrics struct {
	mu        sync.RWMutex
	nodeUID   string
	sampledAt time.Time
	rows      []ContainerVRAM
}

func (m *containerMetrics) publish(nodeUID string, sampledAt time.Time, rows []ContainerVRAM) {
	m.mu.Lock()
	m.nodeUID = nodeUID
	m.sampledAt = sampledAt
	m.rows = rows
	m.mu.Unlock()
}

func escapeLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return strings.ReplaceAll(v, `"`, `\"`)
}

// writePrometheus renders the snapshot in Prometheus text exposition format.
// Nothing but the freshness gauge is emitted before the first successful sample.
func (m *containerMetrics) writePrometheus(w io.Writer) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	node := escapeLabel(m.nodeUID)
	var b strings.Builder
	b.WriteString("# HELP station_gpu_collector_last_sample_timestamp_seconds Unix time of the last successful collector sample.\n")
	b.WriteString("# TYPE station_gpu_collector_last_sample_timestamp_seconds gauge\n")
	ts := int64(0)
	if !m.sampledAt.IsZero() {
		ts = m.sampledAt.Unix()
	}
	fmt.Fprintf(&b, "station_gpu_collector_last_sample_timestamp_seconds{node_uid=\"%s\"} %d\n", node, ts)
	b.WriteString("# HELP station_gpu_container_vram_mib GPU memory used by one container on one physical GPU (sum of its NVML processes).\n")
	b.WriteString("# TYPE station_gpu_container_vram_mib gauge\n")
	for _, r := range m.rows {
		fmt.Fprintf(&b, "station_gpu_container_vram_mib{node_uid=\"%s\",gpu_uuid=\"%s\",pod_uid=\"%s\",container_id=\"%s\"} %d\n",
			node, escapeLabel(r.GPUUUID), escapeLabel(r.PodUID), escapeLabel(r.ContainerID), r.UsedVRAMMiB)
	}
	b.WriteString("# HELP station_gpu_container_vram_unknown_processes Container GPU processes whose NVML used memory was unavailable.\n")
	b.WriteString("# TYPE station_gpu_container_vram_unknown_processes gauge\n")
	for _, r := range m.rows {
		fmt.Fprintf(&b, "station_gpu_container_vram_unknown_processes{node_uid=\"%s\",gpu_uuid=\"%s\",pod_uid=\"%s\",container_id=\"%s\"} %d\n",
			node, escapeLabel(r.GPUUUID), escapeLabel(r.PodUID), escapeLabel(r.ContainerID), r.UnknownProcesses)
	}
	_, err := io.WriteString(w, b.String())
	return err
}
