package main

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/executor"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/operatorengine"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/scheduler"
	"log/slog"
	"net/http"
	"os"
)

func runtimeControlMux(gpu, operator http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle(operatorengine.PathPrefix, operator)
	mux.Handle("/", gpu)
	return mux
}
func operatorEngineHandler(driver *executor.Kubernetes, pool *pgxpool.Pool, station string, gpu *scheduler.Service, logger *slog.Logger) http.Handler {
	backend := &operatorengine.KubernetesBackend{Client: driver.Client, Pool: pool, StationID: station, Namespace: "verdantflare-app", Scheduler: gpu,
		PinLeasedGPUApps: operatorengine.ParseAppSet(os.Getenv("OPERATOR_PIN_LEASED_GPU_APPS"))}
	if helm, ok := driver.Charts.(*executor.HelmLifecycle); ok {
		backend.Scope = func(ctx context.Context, id string) (operatorengine.AppScope, bool, error) {
			return helm.OperatorScope(ctx, backend.Namespace, id, station)
		}
	}
	if gpu != nil {
		// Operator control planes carry projected SA tokens, not minted Secrets.
		gpu.ServiceAccountCallers = backend
	}
	return &operatorengine.Handler{Auth: backend, Backend: backend, Logger: logger}
}
