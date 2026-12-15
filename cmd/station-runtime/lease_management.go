package main

import (
	"log/slog"
	"os"
	"strings"
	"time"

	"k8s.io/client-go/kubernetes"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/leasemgmt"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/scheduler"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/telemetry"
)

// newLeaseManagement wires exclusive card holds onto the GPU scheduler.
// LEASEMGMT_POD_NAMESPACES lists where workload pods may be deleted (default verdantflare-app);
// STATION_PROMETHEUS_URL overrides the in-cluster Prometheus address.
func newLeaseManagement(gpuSvc *scheduler.Service, kube kubernetes.Interface, logger *slog.Logger) *leasemgmt.Service {
	namespaces := []string{"verdantflare-app"}
	if raw := strings.TrimSpace(os.Getenv("LEASEMGMT_POD_NAMESPACES")); raw != "" {
		namespaces = nil
		for _, ns := range strings.Split(raw, ",") {
			if ns = strings.TrimSpace(ns); ns != "" {
				namespaces = append(namespaces, ns)
			}
		}
	}
	svc := &leasemgmt.Service{
		Locker:    gpuSvc,
		Sealer:    gpuSvc,
		Idle:      gpuSvc,
		Pool:      gpuSvc.Pool,
		StationID: gpuSvc.StationID,
		Peaks:     leasemgmt.PromPeaks{Prom: telemetry.NewPromClient(strings.TrimSpace(os.Getenv("STATION_PROMETHEUS_URL")), 5*time.Second)},
		Logger:    logger,
	}
	if kube != nil {
		svc.Pods = leasemgmt.KubePodKiller{Client: kube, Namespaces: namespaces}
	}
	return svc
}
