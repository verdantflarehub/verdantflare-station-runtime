package executor

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func TestAcceptedOCIBindingRoundTripAndScope(t *testing.T) {
	app := target()
	app.OCIChart = &OCIChartMeta{Package: []byte("package bytes excluded")}
	app.Services = []*corev1.Service{{ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: app.Deployment.Namespace}}}
	raw, err := encodeAppCenterTarget(app)
	if err != nil || strings.Contains(string(raw), "package bytes excluded") {
		t.Fatal("package entered binding", err)
	}
	restored, err := decodeAppCenterTarget(raw, app.AppID, app.Version, app.Hash[:])
	if err != nil || restored.Deployment.Name != app.Deployment.Name || len(restored.Services) != 1 {
		t.Fatal(restored, err)
	}
	if _, err := decodeAppCenterTarget(raw, "other", app.Version, app.Hash[:]); err == nil {
		t.Fatal("another application accepted")
	}
	bad := app.Hash
	bad[0]++
	if _, err := decodeAppCenterTarget(raw, app.AppID, app.Version, bad[:]); err == nil {
		t.Fatal("another fixed package accepted")
	}
	app.Services[0].Namespace = "foreign"
	raw, _ = encodeAppCenterTarget(app)
	if _, err := decodeAppCenterTarget(raw, app.AppID, app.Version, app.Hash[:]); err == nil {
		t.Fatal("cross namespace service accepted")
	}
}

type deletingChartFixture struct{ client *fake.Clientset }

func (h deletingChartFixture) Ensure(context.Context, Target, string, string, string, string) (bool, error) {
	panic("delete cannot call install")
}
func (h deletingChartFixture) Uninstall(ctx context.Context, t Target, _, _ string) (bool, error) {
	_, err := h.client.AppsV1().Deployments(t.Deployment.Namespace).Get(ctx, t.Deployment.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := h.client.AppsV1().Deployments(t.Deployment.Namespace).Delete(ctx, t.Deployment.Name, metav1.DeleteOptions{}); err != nil {
		return false, err
	}
	for _, svc := range t.Services {
		if err := h.client.CoreV1().Services(svc.Namespace).Delete(ctx, svc.Name, metav1.DeleteOptions{}); err != nil {
			return false, err
		}
	}
	return true, nil
}
func TestAppCenterRuntimeDatabaseDeleteUsesStoredBindingAfterResourcesDisappear(t *testing.T) {
	pool, command := runtimeDB(t)
	request, app := protectedFixture()
	request.Command = command
	command.InstallationId = uuid.Must(uuid.NewV7()).String()
	command.Action = "delete"
	request.Guard.WorkloadUid = uuid.NewString()
	app.OCIChart = &OCIChartMeta{ChartName: app.AppID, Package: []byte("preverified cache fixture"), PackageDigest: request.Guard.TemplateDigest}
	app.Services = []*corev1.Service{{ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: app.Deployment.Namespace}}}
	bound := app
	bound.InstallationID = command.InstallationId
	live := app.Deployment.DeepCopy()
	mark(&live.ObjectMeta, bound, command.StationId, command.OrganizationId)
	live.UID = types.UID(request.Guard.WorkloadUid)
	service := app.Services[0].DeepCopy()
	mark(&service.ObjectMeta, bound, command.StationId, command.OrganizationId)
	client := fake.NewSimpleClientset(live, service)
	cacheKey := app.AppID + "@" + app.Version + "@" + request.Guard.ReleaseDigest + "@" + request.Guard.TemplateDigest
	fresh := func(targets map[string]Target) *Service {
		return &Service{Pool: pool, StationID: command.StationId, Targets: targets, Charts: &OCIChartSource{cache: map[string]*OCIChartMeta{cacheKey: app.OCIChart}}, Driver: &Kubernetes{Client: client, Charts: deletingChartFixture{client}}}
	}
	ctx := context.Background()
	first := fresh(map[string]Target{app.AppID + "@" + app.Version: app})
	result, err := first.ReconcileBound(ctx, request)
	if err != nil || result.Status != "running" {
		t.Fatal("admission not persisted", result, err)
	}
	var binding []byte
	if err := pool.QueryRow(ctx, `SELECT target_binding FROM station.runtime_app_executions WHERE operation_id=$1`, command.OperationId).Scan(&binding); err != nil || len(binding) == 0 {
		t.Fatal("binding not committed before mutation", err)
	}
	// A registry outage between acceptance and execution cannot turn the
	// original operation into a terminal conflict or mutate its resources.
	client.ClearActions()
	unavailable := fresh(nil)
	unavailable.Charts = nil
	if _, err := unavailable.ReconcileBound(ctx, request); status.Code(err) != codes.Unavailable || len(client.Actions()) != 0 {
		t.Fatal("registry outage was not retryable without writes", err)
	}
	var savedStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM station.runtime_app_executions WHERE operation_id=$1`, command.OperationId).Scan(&savedStatus); err != nil || savedStatus != "running" {
		t.Fatal("registry outage changed accepted journal", savedStatus, err)
	}
	// No global target remains. Each poll reconstructs a new Runtime Service;
	// only the exact accepted binding and fixed preverified package cache survive.
	result, err = fresh(nil).ReconcileBound(ctx, request)
	if err != nil || result.Status != "running" || result.Phase != "stopping" {
		t.Fatal("delete did not use accepted binding", result, err)
	}
	result, err = fresh(nil).ReconcileBound(ctx, request)
	if err != nil || result.Status != "succeeded" {
		t.Fatal("deleted resources prevented completion", result, err)
	}
	client.ClearActions()
	result, err = (&Service{Pool: pool, StationID: command.StationId}).ReconcileBound(ctx, request)
	if err != nil || result.Status != "succeeded" || len(client.Actions()) != 0 {
		t.Fatal("terminal replay depended on resources", result, err)
	}
}

func TestAppCenterRuntimeDatabaseBindingSchemaReadiness(t *testing.T) {
	pool, _ := runtimeDB(t)
	ctx := context.Background()
	if err := CheckAppCenterBindingSchema(ctx, pool); err != nil {
		t.Fatal("schema 34 not accepted", err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE station.runtime_app_executions DROP COLUMN target_binding`); err != nil {
		t.Fatal(err)
	}
	if err := CheckAppCenterBindingSchema(ctx, pool); err == nil {
		t.Fatal("old schema advertised ready")
	}
}
