package executor

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type fakeStoppedStore struct {
	apps      []StoppedApp
	eligible  bool
	locked    int
	finished  []string
	lastAppID string
}

func (s *fakeStoppedStore) StoppedApps(context.Context) ([]StoppedApp, error) { return s.apps, nil }
func (s *fakeStoppedStore) WithAppLock(ctx context.Context, appID string, fn func(context.Context) error) (bool, error) {
	s.locked++
	s.lastAppID = appID
	if !s.eligible {
		return false, nil
	}
	return true, fn(ctx)
}
func (s *fakeStoppedStore) FinishStop(_ context.Context, appID string) error {
	s.finished = append(s.finished, appID)
	return nil
}

func replicasOf(t *testing.T, fix *operatorChartFixture, name string) int32 {
	t.Helper()
	d, err := fix.client.AppsV1().Deployments(fix.namespace).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if d.Spec.Replicas == nil {
		return 1
	}
	return *d.Spec.Replicas
}

// D2 / S7: a stop must not scale away workloads that serve in-flight :5056
// leases. When Core's 60 s deadline expires the operation stays unfinished and
// the resident convergence loop scales to zero once the lease drains, without
// any AppCenter session, then closes the leftover stop execution.
func TestStopDrainsInFlightLeasesThenResidentConvergenceScalesZero(t *testing.T) {
	ctx := context.Background()
	fix := newOperatorChartFixture(t, "music-rvc", "music-rvc-control",
		[]subWorkloadSpec{{name: "music-rvc", replicas: 1}},
		"0.2.6",
	)
	lc := &operatorTestLifecycle{fix: fix, holdWorkloads: map[string]bool{}}
	svc, driver := fix.newService(lc)
	v1 := fix.releases["0.2.6"]
	leases := 1
	driver.ActiveLeases = func(_ context.Context, appID string) (int, error) {
		if appID != fix.appID {
			t.Fatalf("lease count for unexpected app %q", appID)
		}
		return leases, nil
	}

	obs, err := svc.InspectBound(ctx, &pb.AppCenterInspection{SchemaVersion: 1, UserId: fix.userID, OrganizationId: fix.orgID, StationId: fix.stationID, AppId: fix.appID, AppVersion: "0.2.6", Action: "stop", InstallationId: fix.installationID, TemplateDigest: v1.pkgDigest})
	if err != nil {
		t.Fatal(err)
	}
	in := &pb.AppRequest{AppId: fix.appID, AppVersion: "0.2.6", InstallationId: fix.installationID, StationId: fix.stationID, OrganizationId: fix.orgID, Action: "stop"}
	guard := &pb.AppCenterGuard{SchemaVersion: 1, WorkloadUid: obs.WorkloadUid, TemplateDigest: v1.pkgDigest}
	bases, err := svc.protectedBases(ctx, in, guard)
	if err != nil {
		t.Fatal(err)
	}
	resolved, ok := svc.Charts.Resolve(ctx, bases, fix.appID, "0.2.6", "", v1.pkgDigest)
	if !ok {
		t.Fatal("resolve failed")
	}
	stopTarget, err := bindAppCenterTarget(resolved, in, guard)
	if err != nil {
		t.Fatal(err)
	}
	stopOp := uuid.Must(uuid.NewV7()).String()

	// In-flight lease: stop keeps reporting stopping and scales nothing.
	for i := 0; i < 3; i++ {
		res, err := driver.Step(ctx, stopTarget, "stop", stopOp, fix.stationID, fix.orgID)
		if err != nil || res.Status != "running" || res.Phase != "stopping" {
			t.Fatalf("stop poll %d with in-flight lease: %+v err=%v", i, res, err)
		}
	}
	for _, name := range []string{"music-rvc-control", "music-rvc"} {
		if got := replicasOf(t, fix, name); got != 1 {
			t.Fatalf("%s scaled to %d while a lease was in flight", name, got)
		}
	}

	// Core's deadline passes (STOP_FAILED) and nobody polls the stop again.
	store := &fakeStoppedStore{apps: []StoppedApp{{AppID: fix.appID, InstallationID: fix.installationID}}, eligible: true}
	conv := &StoppedConvergence{Store: store, Client: fix.client, StationID: fix.stationID, Namespace: fix.namespace, ActiveLeases: driver.ActiveLeases}
	if err := conv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if store.locked != 0 || len(store.finished) != 0 || replicasOf(t, fix, "music-rvc") != 1 {
		t.Fatalf("convergence acted while lease in flight: locked=%d finished=%v", store.locked, store.finished)
	}

	// An active operator Job also holds the stop open.
	leases = 0
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "music-rvc-task", Namespace: fix.namespace, Labels: map[string]string{appKey: fix.appID}, Annotations: map[string]string{installationKey: fix.installationID}}, Status: batchv1.JobStatus{Active: 1}}
	if _, err := fix.client.BatchV1().Jobs(fix.namespace).Create(ctx, job, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if res, err := driver.Step(ctx, stopTarget, "stop", stopOp, fix.stationID, fix.orgID); err != nil || res.Status != "running" || replicasOf(t, fix, "music-rvc") != 1 {
		t.Fatalf("stop with active Job must not scale: %+v err=%v", res, err)
	}
	if err := conv.Tick(ctx); err != nil || store.locked != 0 {
		t.Fatalf("convergence acted while Job active: locked=%d err=%v", store.locked, err)
	}
	job.Status.Active = 0
	job.Status.Succeeded = 1
	if _, err := fix.client.BatchV1().Jobs(fix.namespace).UpdateStatus(ctx, job, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	// Drained: the resident loop scales every protected workload to zero.
	if err := conv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if store.locked != 1 || store.lastAppID != fix.appID {
		t.Fatalf("expected one locked convergence for %s, got %d %q", fix.appID, store.locked, store.lastAppID)
	}
	for _, name := range []string{"music-rvc-control", "music-rvc"} {
		if got := replicasOf(t, fix, name); got != 0 {
			t.Fatalf("%s not scaled to zero by convergence: %d", name, got)
		}
	}
	if len(store.finished) != 0 {
		t.Fatalf("stop finished before workloads settled: %v", store.finished)
	}
	fix.settleDeployment(t, "music-rvc-control")
	fix.settleDeployment(t, "music-rvc")
	if err := conv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if len(store.finished) != 1 || store.finished[0] != fix.appID || store.locked != 1 {
		t.Fatalf("expected settled convergence to finish the stop once: finished=%v locked=%d", store.finished, store.locked)
	}
	// A late poll of the original stop also reports success.
	if res, err := driver.Step(ctx, stopTarget, "stop", stopOp, fix.stationID, fix.orgID); err != nil || res.Status != "succeeded" {
		t.Fatalf("late stop poll: %+v err=%v", res, err)
	}
}

func TestStoppedConvergenceRespectsLockEligibilityAndOwnership(t *testing.T) {
	ctx := context.Background()
	fix := newOperatorChartFixture(t, "music-rvc", "music-rvc-control",
		[]subWorkloadSpec{{name: "music-rvc", replicas: 1}},
		"0.2.6",
	)
	// A concurrent start (or desired_state flipped back to running) makes the
	// App ineligible under the lock: nothing is scaled.
	store := &fakeStoppedStore{apps: []StoppedApp{{AppID: fix.appID, InstallationID: fix.installationID}}, eligible: false}
	conv := &StoppedConvergence{Store: store, Client: fix.client, StationID: fix.stationID, Namespace: fix.namespace}
	if err := conv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if store.locked != 1 || replicasOf(t, fix, "music-rvc-control") != 1 {
		t.Fatalf("ineligible app must not be scaled: locked=%d", store.locked)
	}
	// Another installation id or station never matches this App's workloads.
	store = &fakeStoppedStore{apps: []StoppedApp{{AppID: fix.appID, InstallationID: uuid.NewString()}}, eligible: true}
	conv = &StoppedConvergence{Store: store, Client: fix.client, StationID: fix.stationID, Namespace: fix.namespace}
	if err := conv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	conv = &StoppedConvergence{Store: &fakeStoppedStore{apps: []StoppedApp{{AppID: fix.appID}}, eligible: true}, Client: fix.client, StationID: uuid.NewString(), Namespace: fix.namespace}
	if err := conv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if store.locked != 0 || replicasOf(t, fix, "music-rvc-control") != 1 || replicasOf(t, fix, "music-rvc") != 1 {
		t.Fatal("foreign installation or station must not be converged")
	}
}

// D-S7-10: when FinalizationGrace > 0, an app that was actively draining must
// hold control-plane scale-to-zero until FinalizationGrace elapses after drain
// clears so the operator can persist status="succeeded" to PostgreSQL, while an
// app that had zero active work scales on the first tick without extra delay.
func TestStoppedConvergencePostDrainFinalizationGrace(t *testing.T) {
	ctx := context.Background()
	fix := newOperatorChartFixture(t, "video-engine-cluster", "video-engine-cluster-control",
		[]subWorkloadSpec{{name: "video-engine-cluster-fasth3", replicas: 1}},
		"0.1.11",
	)
	now := time.Date(2026, 12, 11, 3, 30, 0, 0, time.UTC)
	leases := 1
	store := &fakeStoppedStore{apps: []StoppedApp{{AppID: fix.appID, InstallationID: fix.installationID}}, eligible: true}
	conv := &StoppedConvergence{
		Store:             store,
		Client:            fix.client,
		StationID:         fix.stationID,
		Namespace:         fix.namespace,
		FinalizationGrace: DefaultStopFinalizationGrace,
		Now:               func() time.Time { return now },
		ActiveLeases:      func(context.Context, string) (int, error) { return leases, nil },
	}

	// Tick 1: lease is active -> drainingObserved recorded, no scale.
	if err := conv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if replicasOf(t, fix, "video-engine-cluster-control") != 1 {
		t.Fatal("scaled while lease active")
	}

	// Tick 2 (100ms after lease release): drain just cleared -> held by 5s FinalizationGrace!
	leases = 0
	now = now.Add(100 * time.Millisecond)
	if err := conv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if store.locked != 0 || replicasOf(t, fix, "video-engine-cluster-control") != 1 {
		t.Fatalf("D-S7-10 regression: control scaled 100ms after drain before finalization grace elapsed (locked=%d)", store.locked)
	}

	// Tick 3 (+3s, still < 5s grace): still held so operator ledger commit finishes safely.
	now = now.Add(3 * time.Second)
	if err := conv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if store.locked != 0 || replicasOf(t, fix, "video-engine-cluster-control") != 1 {
		t.Fatalf("D-S7-10 regression: control scaled at 3.1s (< 5s grace)")
	}

	// Tick 4 (+2.5s -> 5.5s >= 5s grace): scales control & sub-workloads cleanly to zero.
	now = now.Add(2500 * time.Millisecond)
	if err := conv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if store.locked != 1 || replicasOf(t, fix, "video-engine-cluster-control") != 0 || replicasOf(t, fix, "video-engine-cluster-fasth3") != 0 {
		t.Fatalf("expected scale to zero once 5s finalization grace elapsed, locked=%d ctrl=%d sub=%d",
			store.locked, replicasOf(t, fix, "video-engine-cluster-control"), replicasOf(t, fix, "video-engine-cluster-fasth3"))
	}

	// Idle app (never observed draining) scales immediately on first tick without grace delay.
	idleFix := newOperatorChartFixture(t, "world-dlss5", "world-dlss5-control",
		[]subWorkloadSpec{{name: "world-dlss5-worker", replicas: 0}},
		"0.1.3",
	)
	idleStore := &fakeStoppedStore{apps: []StoppedApp{{AppID: idleFix.appID, InstallationID: idleFix.installationID}}, eligible: true}
	idleConv := &StoppedConvergence{
		Store:             idleStore,
		Client:            idleFix.client,
		StationID:         idleFix.stationID,
		Namespace:         idleFix.namespace,
		FinalizationGrace: DefaultStopFinalizationGrace,
		Now:               func() time.Time { return now },
		ActiveLeases:      func(context.Context, string) (int, error) { return 0, nil },
	}
	if err := idleConv.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if idleStore.locked != 1 || replicasOf(t, idleFix, "world-dlss5-control") != 0 {
		t.Fatalf("idle app should scale immediately on first tick without grace delay, locked=%d", idleStore.locked)
	}
}
