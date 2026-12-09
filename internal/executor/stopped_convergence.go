package executor

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// StoppedApp is an installed App whose Core desired_state is stopped.
type StoppedApp struct {
	AppID          string
	InstallationID string
}

// StoppedStore reads Core desired state and serializes with the per-App
// runtime execution lock used by Service.reconcile.
type StoppedStore interface {
	StoppedApps(ctx context.Context) ([]StoppedApp, error)
	// WithAppLock runs fn under the runtime App lock after re-checking that the
	// App is still desired stopped and no non-stop execution is running. It
	// reports false without calling fn when the App is no longer eligible.
	WithAppLock(ctx context.Context, appID string, fn func(context.Context) error) (bool, error)
	// FinishStop terminates a stop execution left running after Core's
	// operation deadline, once the workloads are observed at zero.
	FinishStop(ctx context.Context, appID string) error
}

// StoppedConvergence is the resident D2 reconciler: an App desired stopped
// whose stop timed out while leased work was in flight is scaled to zero as
// soon as its :5056 leases and operator Jobs drain. It runs on a ticker in
// Runtime and does not depend on any AppCenter session or SSE subscriber.
type StoppedConvergence struct {
	Store        StoppedStore
	Client       kubernetes.Interface
	StationID    string
	Namespace    string
	ActiveLeases func(ctx context.Context, appID string) (int, error)
	Logger       *slog.Logger
	Interval     time.Duration
}

func (c *StoppedConvergence) Run(ctx context.Context) {
	interval := c.Interval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tickCtx, cancel := context.WithTimeout(ctx, interval)
			if err := c.Tick(tickCtx); err != nil && c.Logger != nil {
				c.Logger.Warn("stopped_convergence_failed", "error", err.Error())
			}
			cancel()
		}
	}
}

// Tick runs one convergence pass over every App desired stopped.
func (c *StoppedConvergence) Tick(ctx context.Context) error {
	if c == nil || c.Store == nil || c.Client == nil {
		return nil
	}
	apps, err := c.Store.StoppedApps(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, app := range apps {
		if err := c.converge(ctx, app); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *StoppedConvergence) owned(ctx context.Context, app StoppedApp) ([]appsv1.Deployment, error) {
	list, err := c.Client.AppsV1().Deployments(c.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	var out []appsv1.Deployment
	protected := false
	for _, d := range list.Items {
		a := d.Annotations
		if a[appKey] != app.AppID || a[ownerKey] != c.StationID || (app.InstallationID != "" && a[installationKey] != app.InstallationID) {
			continue
		}
		if d.Labels[appCenterServiceLabel] == "true" || a["meta.helm.sh/release-name"] == app.AppID {
			protected = true
		}
		out = append(out, d)
	}
	// Only AppCenter-protected installations are converged; platform and
	// legacy workloads keep their own lifecycle.
	if !protected {
		return nil, nil
	}
	return out, nil
}

func (c *StoppedConvergence) draining(ctx context.Context, app StoppedApp) (bool, error) {
	if c.ActiveLeases != nil {
		n, err := c.ActiveLeases(ctx, app.AppID)
		if err != nil || n > 0 {
			return true, err
		}
	}
	return activeJobs(ctx, c.Client, c.Namespace, app.AppID, app.InstallationID)
}

func (c *StoppedConvergence) converge(ctx context.Context, app StoppedApp) error {
	deps, err := c.owned(ctx, app)
	if err != nil || len(deps) == 0 {
		return err
	}
	needsScale, settled := false, true
	for _, d := range deps {
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 0 {
			needsScale, settled = true, false
		} else if d.Status.ObservedGeneration < d.Generation || d.Status.Replicas != 0 {
			settled = false
		}
	}
	draining, err := c.draining(ctx, app)
	if err != nil || draining {
		return err
	}
	if settled {
		return c.Store.FinishStop(ctx, app.AppID)
	}
	if !needsScale {
		return nil
	}
	_, err = c.Store.WithAppLock(ctx, app.AppID, func(ctx context.Context) error {
		// Re-check under the lock: a lease may have been granted before the
		// stop revision closed admission.
		if again, err := c.draining(ctx, app); err != nil || again {
			return err
		}
		zero := int32(0)
		deployments := c.Client.AppsV1().Deployments(c.Namespace)
		for _, d := range deps {
			live, err := deployments.Get(ctx, d.Name, metav1.GetOptions{})
			if err != nil {
				return err
			}
			if live.UID != d.UID || live.Annotations[appKey] != app.AppID || live.Annotations[ownerKey] != c.StationID {
				continue
			}
			if live.Spec.Replicas != nil && *live.Spec.Replicas == 0 {
				continue
			}
			live.Spec.Replicas = &zero
			if _, err := deployments.Update(ctx, live, metav1.UpdateOptions{}); err != nil {
				return err
			}
			if c.Logger != nil {
				c.Logger.Info("stopped_convergence_scaled_zero", "app_id", app.AppID, "deployment", live.Name)
			}
		}
		return nil
	})
	return err
}

// PGStoppedStore implements StoppedStore against the shared Station database.
type PGStoppedStore struct {
	Pool      *pgxpool.Pool
	StationID string
}

func (s *PGStoppedStore) StoppedApps(ctx context.Context) ([]StoppedApp, error) {
	rows, err := s.Pool.Query(ctx, `SELECT app_id, COALESCE(installation_id::text,'') FROM station.app_installations WHERE station_id=$1 AND state='installed' AND desired_state='stopped'`, s.StationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StoppedApp
	for rows.Next() {
		var a StoppedApp
		if err := rows.Scan(&a.AppID, &a.InstallationID); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *PGStoppedStore) WithAppLock(ctx context.Context, appID string, fn func(context.Context) error) (bool, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "runtime-app:"+s.StationID+":"+appID); err != nil {
		return false, err
	}
	if err = reapStaleExecutions(ctx, tx, s.StationID, appID, defaultExecutionTimeout); err != nil {
		return false, err
	}
	var eligible bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM station.app_installations WHERE station_id=$1 AND app_id=$2 AND state='installed' AND desired_state='stopped')
		AND NOT EXISTS(SELECT 1 FROM station.runtime_app_executions WHERE station_id=$1 AND app_id=$2 AND status='running' AND action<>'stop')`, s.StationID, appID).Scan(&eligible)
	if err != nil || !eligible {
		return false, err
	}
	if err = fn(ctx); err != nil {
		return true, err
	}
	return true, tx.Commit(ctx)
}

func (s *PGStoppedStore) FinishStop(ctx context.Context, appID string) error {
	_, err := s.Pool.Exec(ctx, `UPDATE station.runtime_app_executions SET status='succeeded',phase='completed',error_code='',error_message='',updated_at=now() WHERE station_id=$1 AND app_id=$2 AND action='stop' AND status='running'`, s.StationID, appID)
	return err
}
