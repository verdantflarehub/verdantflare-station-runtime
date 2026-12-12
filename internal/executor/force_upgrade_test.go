package executor

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/release"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func forceFixture() *pb.AppCenterRequest {
	r, _ := protectedFixture()
	r.Command.Action, r.Guard.WorkloadUid = "upgrade", uuid.NewString()
	r.Guard.SchemaVersion, r.Guard.ForceBasisOperationId = 5, uuid.NewString()
	return r
}

func TestForceUpgradeGuardProtocol(t *testing.T) {
	r := forceFixture()
	if err := validateAppCenterRequest(r); err != nil {
		t.Fatal("valid force upgrade rejected", err)
	}
	ordinary := proto.Clone(r).(*pb.AppCenterRequest)
	ordinary.Guard.SchemaVersion, ordinary.Guard.ForceBasisOperationId = 2, ""
	if appCenterOperationHash(ordinary) == appCenterOperationHash(r) {
		t.Fatal("force basis omitted from execution hash")
	}
	for name, mutate := range map[string]func(*pb.AppCenterRequest){
		"missing basis":   func(v *pb.AppCenterRequest) { v.Guard.ForceBasisOperationId = "" },
		"malformed basis": func(v *pb.AppCenterRequest) { v.Guard.ForceBasisOperationId = "INSTALLATION_BUSY" },
		"non-canonical basis": func(v *pb.AppCenterRequest) {
			v.Guard.ForceBasisOperationId = strings.ToUpper(v.Guard.ForceBasisOperationId)
		},
		"nil basis":            func(v *pb.AppCenterRequest) { v.Guard.ForceBasisOperationId = uuid.Nil.String() },
		"self basis":           func(v *pb.AppCenterRequest) { v.Guard.ForceBasisOperationId = v.Command.OperationId },
		"install action":       func(v *pb.AppCenterRequest) { v.Command.Action = "install" },
		"restart action":       func(v *pb.AppCenterRequest) { v.Command.Action = "restart" },
		"recovery baseline":    func(v *pb.AppCenterRequest) { v.Guard.RecoveryBaselineId = "baseline" },
		"recovery digest":      func(v *pb.AppCenterRequest) { v.Guard.RecoveryBaselineDigest = "sha256:" + strings.Repeat("d", 64) },
		"basis on protocol 1":  func(v *pb.AppCenterRequest) { v.Guard.SchemaVersion = 1 },
		"basis on protocol 2":  func(v *pb.AppCenterRequest) { v.Guard.SchemaVersion = 2 },
		"unknown protocol 6":   func(v *pb.AppCenterRequest) { v.Guard.SchemaVersion = 6 },
		"missing workload uid": func(v *pb.AppCenterRequest) { v.Guard.WorkloadUid = "" },
	} {
		v := proto.Clone(r).(*pb.AppCenterRequest)
		mutate(v)
		if status.Code(validateAppCenterRequest(v)) != codes.InvalidArgument {
			t.Fatal("invalid force guard accepted:", name)
		}
	}
	for _, action := range []string{"install", "start", "stop", "restart", "delete", "upgrade", "adopt"} {
		if appCenterProtocolSupported(5, action) != (action == "upgrade") {
			t.Fatal("unexpected force protocol support", action)
		}
	}
	_, app := protectedFixture()
	if _, err := bindAppCenterTarget(app, r.Command, r.Guard); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("force upgrade accepted a non-OCI target", err)
	}
	app.OCIChart = &OCIChartMeta{}
	bound, err := bindAppCenterTarget(app, r.Command, r.Guard)
	if err != nil || !bound.ForceUpgrade || bound.ForceBasisOperationID != r.Guard.ForceBasisOperationId || bound.RecoveryBaselineID != "" {
		t.Fatal("force flag was not bound", bound.ForceUpgrade, err)
	}
	normal, err := bindAppCenterTarget(app, ordinary.Command, ordinary.Guard)
	if err != nil || normal.ForceUpgrade || normal.ForceBasisOperationID != "" {
		t.Fatal("ordinary upgrade became a force upgrade", err)
	}

	// Core inspects with the execution protocol; version 5 carries no baseline.
	bound.InstallationID = r.Command.InstallationId
	live := app.Deployment.DeepCopy()
	mark(&live.ObjectMeta, bound, r.Command.StationId, r.Command.OrganizationId)
	live.UID = types.UID(r.Guard.WorkloadUid)
	zero := int32(0)
	live.Spec.Replicas = &zero
	client := fake.NewSimpleClientset(live)
	svc := &Service{StationID: r.Command.StationId, Targets: map[string]Target{app.AppID + "@" + app.Version: app}, Driver: &Kubernetes{Client: client}}
	inspection := &pb.AppCenterInspection{SchemaVersion: 5, UserId: r.Command.UserId, OrganizationId: r.Command.OrganizationId, StationId: r.Command.StationId, AppId: app.AppID, AppVersion: app.Version, Action: "upgrade", InstallationId: r.Command.InstallationId, TemplateDigest: r.Guard.TemplateDigest}
	out, err := svc.InspectBound(context.Background(), inspection)
	if err != nil || out.SchemaVersion != 5 {
		t.Fatal("force inspection rejected", out, err)
	}
	inspection.Action = "install"
	if _, err := svc.InspectBound(context.Background(), inspection); status.Code(err) != codes.InvalidArgument {
		t.Fatal("force inspection accepted a non-upgrade action", err)
	}
}

const forceChannelYAML = "schema_version: 1\nchannel_id: higgsfield\nactivity:\n  service: higgsfield-channel\n  port: 8001\n  path: /v1/activity\n"

func forceRelease(appVersion, channelYAML string) *release.Release {
	rel := channelRelease(channelYAML)
	rel.Name = "higgsfield"
	rel.Chart.Metadata = &chart.Metadata{Name: "higgsfield", Version: "0.1.11", AppVersion: appVersion}
	return rel
}

func forceTarget() Target {
	return Target{AppID: "higgsfield", Version: "0.5.22", ForceUpgrade: true, ForceBasisOperationID: uuid.NewString(),
		Deployment: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "verdantflare-app", Name: "higgsfield-channel"}}}
}

type handoverReply struct {
	status int
	body   string
	err    error
}

type handoverCall struct{ url, auth, action, operation string }

type handoverStub struct {
	replies map[string]handoverReply
	calls   []handoverCall
	ready   int32
}

func (s *handoverStub) env() forceHandoverEnv {
	return forceHandoverEnv{
		probe: channelActivityProbe{
			Getenv: func(name string) string {
				if name == "STATION_APP_HIGGSFIELD_TOKEN" {
					return activityTestToken
				}
				return ""
			},
			Do: func(r *http.Request) (*http.Response, error) {
				var body struct {
					Schema    int    `json:"schema_version"`
					Operation string `json:"operation_id"`
					Action    string `json:"action"`
				}
				raw, _ := io.ReadAll(r.Body)
				if json.Unmarshal(raw, &body) != nil || body.Schema != 1 || r.Method != http.MethodPost {
					return nil, errors.New("malformed handover request")
				}
				s.calls = append(s.calls, handoverCall{r.URL.String(), r.Header.Get("Authorization"), body.Action, body.Operation})
				reply, ok := s.replies[body.Action]
				if !ok {
					reply = handoverReply{status: 404, body: `{"code":"NOT_FOUND"}`}
				}
				if reply.err != nil {
					return nil, reply.err
				}
				return &http.Response{StatusCode: reply.status, Body: io.NopCloser(strings.NewReader(strings.ReplaceAll(reply.body, "OP", body.Operation))), Header: http.Header{}}, nil
			},
			Ready: func(context.Context, string, string) (int32, error) { return s.ready, nil },
		},
	}
}

func held(inProcess, recoverable, unverifiable int) handoverReply {
	return handoverReply{status: 200, body: fmt.Sprintf(`{"schema_version":1,"operation_id":"OP","phase":"held","in_process":%d,"recoverable":%d,"unverifiable":%d,"stages":{"submission_unknown":%d}}`, inProcess, recoverable, unverifiable, recoverable)}
}

var openReply = handoverReply{status: 200, body: `{"schema_version":1,"operation_id":"OP","phase":"open","in_process":0,"recoverable":0,"unverifiable":0,"stages":{}}`}

func (s *handoverStub) actions() string {
	var out []string
	for _, c := range s.calls {
		out = append(out, c.action)
	}
	return strings.Join(out, ",")
}

func TestForceUpgradeHandoverIsBestEffort(t *testing.T) {
	operation := uuid.NewString()
	draining := handoverReply{status: 200, body: `{"schema_version":1,"operation_id":"OP","phase":"draining","in_process":1,"recoverable":0,"unverifiable":0,"stages":{}}`}
	conflict := handoverReply{status: 200, body: `{"schema_version":1,"operation_id":"OP","phase":"conflict","in_process":0,"recoverable":0,"unverifiable":0,"stages":{}}`}
	for _, tc := range []struct {
		name    string
		hold    *handoverReply
		held    bool
		actions string
	}{
		{"held and idle", &[]handoverReply{held(0, 2, 0)}[0], true, "hold"},
		{"in-process work does not refuse", &[]handoverReply{held(2, 0, 0)}[0], true, "hold"},
		{"unverifiable records do not refuse", &[]handoverReply{held(0, 1, 3)}[0], true, "hold"},
		{"draining proceeds", &draining, true, "hold"},
		{"held by another operation proceeds", &conflict, true, "hold"},
		{"server error proceeds", &handoverReply{status: 503, body: `{}`}, true, "hold"},
		{"network error proceeds", &handoverReply{err: errors.New("dial refused")}, true, "hold"},
		{"unauthorized proceeds", &handoverReply{status: 401, body: `{}`}, true, "hold"},
		{"no handover endpoint", nil, false, "hold"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &handoverStub{ready: 1, replies: map[string]handoverReply{}}
			if tc.hold != nil {
				stub.replies["hold"] = *tc.hold
			}
			d := forceUpgradeHandover(context.Background(), forceRelease("0.5.21", forceChannelYAML), forceTarget(), operation, stub.env())
			if (d != nil) != tc.held || stub.actions() != tc.actions {
				t.Fatalf("unexpected handover outcome: held=%v calls=%q", d != nil, stub.actions())
			}
			want := handoverCall{"http://higgsfield-channel.verdantflare-app.svc.cluster.local:8001/internal/upgrade-handover", "Bearer " + activityTestToken, "hold", operation}
			if stub.calls[0] != want {
				t.Fatalf("unexpected handover request %+v", stub.calls[0])
			}
		})
	}
	for name, run := range map[string]func(*handoverStub) *channelActivityDeclaration{
		"no activity declaration": func(s *handoverStub) *channelActivityDeclaration {
			return forceUpgradeHandover(context.Background(), forceRelease("0.5.21", "schema_version: 1\nchannel_id: higgsfield\n"), forceTarget(), operation, s.env())
		},
		"no ready replica": func(s *handoverStub) *channelActivityDeclaration {
			s.ready = 0
			return forceUpgradeHandover(context.Background(), forceRelease("0.5.21", forceChannelYAML), forceTarget(), operation, s.env())
		},
		"image mcp uses its own drain": func(s *handoverStub) *channelActivityDeclaration {
			target := forceTarget()
			target.AppID = "image-mcp"
			return forceUpgradeHandover(context.Background(), forceRelease("0.2.113", forceChannelYAML), target, operation, s.env())
		},
	} {
		stub := &handoverStub{ready: 1, replies: map[string]handoverReply{"hold": held(0, 0, 0)}}
		if d := run(stub); d != nil || len(stub.calls) != 0 {
			t.Fatalf("%s must hold nothing: held=%v calls=%q", name, d != nil, stub.actions())
		}
	}
}

func TestForceUpgradeReleasesHoldWhenHelmFails(t *testing.T) {
	operation := uuid.NewString()
	stub := &handoverStub{ready: 1, replies: map[string]handoverReply{"hold": held(0, 1, 0), "release": openReply}}
	helmErr := errors.New("helm upgrade failed")
	applied := 0
	err := runForceUpgrade(context.Background(), forceRelease("0.5.30", forceChannelYAML), forceTarget(), operation, stub.env(), func() error { applied++; return helmErr })
	if !errors.Is(err, helmErr) || applied != 1 || stub.actions() != "hold,release" || stub.calls[1].operation != operation {
		t.Fatalf("Helm failure must release the hold: err=%v calls=%q", err, stub.actions())
	}

	stub = &handoverStub{ready: 1, replies: map[string]handoverReply{"hold": held(0, 1, 0), "release": openReply}}
	if err := runForceUpgrade(context.Background(), forceRelease("0.5.30", forceChannelYAML), forceTarget(), operation, stub.env(), func() error { return nil }); err != nil || stub.actions() != "hold" {
		t.Fatalf("successful Helm keeps the hold until rollout is Ready: err=%v calls=%q", err, stub.actions())
	}

	// In-process work is reported but still reaches Helm.
	stub = &handoverStub{ready: 1, replies: map[string]handoverReply{"hold": held(2, 0, 1), "release": openReply}}
	applied = 0
	if err := runForceUpgrade(context.Background(), forceRelease("0.5.30", forceChannelYAML), forceTarget(), operation, stub.env(), func() error { applied++; return nil }); err != nil || applied != 1 {
		t.Fatal("in-process work must not block a force upgrade", err)
	}

	// Without a handover endpoint nothing is held, so a Helm failure releases nothing.
	stub = &handoverStub{ready: 1, replies: map[string]handoverReply{}}
	if err := runForceUpgrade(context.Background(), forceRelease("0.5.21", forceChannelYAML), forceTarget(), operation, stub.env(), func() error { return helmErr }); !errors.Is(err, helmErr) || stub.actions() != "hold" {
		t.Fatalf("no hold to release: err=%v calls=%q", err, stub.actions())
	}
}

type forceLifecycleProbe struct {
	failure   error
	ensured   int
	operation string
	finished  int
	aborted   int
	finishErr error
}

func (h *forceLifecycleProbe) Ensure(_ context.Context, t Target, _, _, _, _ string) (bool, error) {
	h.ensured++
	h.operation = t.forceOperationID
	return false, h.failure
}

func (*forceLifecycleProbe) Uninstall(context.Context, Target, string, string) (bool, error) {
	return false, errors.New("unexpected uninstall")
}

func (h *forceLifecycleProbe) FinishForceUpgrade(context.Context, Target, string) error {
	h.finished++
	return h.finishErr
}

func (h *forceLifecycleProbe) AbortForceUpgrade(context.Context, Target, string) { h.aborted++ }

func TestForceUpgradeStepResults(t *testing.T) {
	ctx := context.Background()
	operation := uuid.NewString()
	labels := map[string]string{"app.kubernetes.io/name": "higgsfield-channel"}
	target := forceTarget()
	target.InstallationID, target.AppCenter, target.ExpectedUID = "higgsfield-installation", true, "existing-workload"
	target.OCIChart = &OCIChartMeta{ChartName: "higgsfield", PackageDigest: "sha256:" + strings.Repeat("1", 64)}
	target.Deployment = &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "verdantflare-app", Name: "higgsfield-channel", UID: "existing-workload", Generation: 2},
		Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "gateway", Image: "example/higgsfield:v0.5.22"}}}}},
	}
	deployed := target.Deployment.DeepCopy()
	deployed.Annotations = map[string]string{ownerKey: "station", orgKey: "org", appKey: target.AppID, installationKey: target.InstallationID, hashKey: hex.EncodeToString(target.Hash[:]), appCenterOperationKey: "original-installation-operation"}
	newDriver := func(h *forceLifecycleProbe) *Kubernetes {
		return &Kubernetes{Client: fake.NewSimpleClientset(deployed.DeepCopy()), Charts: h}
	}

	// Unreadable occupancy surfaced by Helm keeps its ordinary failure mapping.
	helm := &forceLifecycleProbe{failure: fmt.Errorf("%w: activity unavailable", errOCIActivityUnavailable)}
	result, err := newDriver(helm).stepOCIChart(ctx, target, "upgrade", operation, "station", "org")
	if err != nil || result.Status != "failed" || result.Code != "SERVICE_UNAVAILABLE" || helm.operation != operation {
		t.Fatalf("unexpected force step result %+v %v operation=%q", result, err, helm.operation)
	}

	// Image MCP force upgrades pass the force gate and continue to the Image
	// task-store binding (absent here) instead of FORCE_UNSUPPORTED.
	image := target
	image.AppID = "image-mcp"
	imageLive := deployed.DeepCopy()
	imageLive.Annotations[appKey] = "image-mcp"
	helm = &forceLifecycleProbe{}
	result, _ = (&Kubernetes{Client: fake.NewSimpleClientset(imageLive), Charts: helm}).stepOCIChart(ctx, image, "upgrade", operation, "station", "org")
	if result.Code != "SERVICE_UNAVAILABLE" || strings.HasPrefix(result.Message, "FORCE_UNSUPPORTED") || !strings.Contains(result.Message, "persistent task store") {
		t.Fatalf("force Image upgrade must reach the managed replacement checks: %+v", result)
	}

	// Force mode never combines with recovery or adoption.
	recovery := target
	recovery.RecoveryBaselineID = "baseline"
	helm = &forceLifecycleProbe{}
	if result, _ := newDriver(helm).stepOCIChart(ctx, recovery, "upgrade", operation, "station", "org"); result.Code != "CONFLICT" || !strings.HasPrefix(result.Message, "FORCE_UNSUPPORTED:") || helm.ensured != 0 {
		t.Fatalf("force recovery must be unsupported: %+v", result)
	}

	// The hold is released only after the target rollout is Ready.
	helm = &forceLifecycleProbe{}
	k := newDriver(helm)
	if result, err := k.stepOCIChart(ctx, target, "upgrade", operation, "station", "org"); err != nil || result.Status != "running" || helm.finished != 0 {
		t.Fatalf("release before Ready: %+v %v", result, err)
	}
	ready := deployed.DeepCopy()
	ready.Status = appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	if _, err := k.Client.AppsV1().Deployments("verdantflare-app").UpdateStatus(ctx, ready, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	helm.finishErr = errForceHandoverRetry
	if result, _ := k.stepOCIChart(ctx, target, "upgrade", operation, "station", "org"); result.Status != "running" || helm.finished != 1 {
		t.Fatalf("unreachable release must be retried: %+v", result)
	}
	helm.finishErr = nil
	if result, _ := k.stepOCIChart(ctx, target, "upgrade", operation, "station", "org"); result.Status != "succeeded" || helm.finished != 2 {
		t.Fatalf("Ready force upgrade must release and succeed: %+v", result)
	}

	// A failed rollout reopens admission before the operation fails.
	helm = &forceLifecycleProbe{}
	k = newDriver(helm)
	failedRollout := deployed.DeepCopy()
	failedRollout.Status = appsv1.DeploymentStatus{Conditions: []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: "ProgressDeadlineExceeded"}}}
	if _, err := k.Client.AppsV1().Deployments("verdantflare-app").UpdateStatus(ctx, failedRollout, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if result, _ := k.stepOCIChart(ctx, target, "upgrade", operation, "station", "org"); result.Code != "SERVICE_UNAVAILABLE" || helm.aborted != 1 {
		t.Fatalf("failed rollout must release the hold: %+v aborted=%d", result, helm.aborted)
	}

	// Ordinary upgrades keep the INSTALLATION_BUSY refusal and never finish a hold.
	ordinary := target
	ordinary.ForceUpgrade, ordinary.ForceBasisOperationID = false, ""
	helm = &forceLifecycleProbe{failure: fmt.Errorf("%w: 2 in-flight calls", errOCIInstallationBusy)}
	result, err = newDriver(helm).stepOCIChart(ctx, ordinary, "upgrade", operation, "station", "org")
	if err != nil || result.Code != "CONFLICT" || !strings.HasPrefix(result.Message, "INSTALLATION_BUSY: application has in-flight calls (2 in-flight calls)") || helm.operation != "" {
		t.Fatalf("ordinary busy upgrade changed: %+v %v", result, err)
	}
}

func TestForceUpgradeFinishSkipsReleaseWithoutHold(t *testing.T) {
	// A lifecycle without Kubernetes access: reaching the release path fails,
	// so a nil error proves the release was skipped.
	bare := &HelmLifecycle{}

	noHoldOp := uuid.NewString()
	stub := &handoverStub{ready: 1, replies: map[string]handoverReply{}}
	if err := runForceUpgrade(context.Background(), forceRelease("0.5.21", forceChannelYAML), forceTarget(), noHoldOp, stub.env(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := bare.FinishForceUpgrade(context.Background(), forceTarget(), noHoldOp); err != nil {
		t.Fatal("a channel without handover took no hold and must not attempt a release:", err)
	}
	if _, ok := forceHolds.Load(noHoldOp); ok {
		t.Fatal("skipped release must forget the operation")
	}

	heldOp := uuid.NewString()
	stub = &handoverStub{ready: 1, replies: map[string]handoverReply{"hold": held(0, 1, 0), "release": openReply}}
	if err := runForceUpgrade(context.Background(), forceRelease("0.5.30", forceChannelYAML), forceTarget(), heldOp, stub.env(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := bare.FinishForceUpgrade(context.Background(), forceTarget(), heldOp); err == nil {
		t.Fatal("a held operation must go through the release path")
	}

	if err := bare.FinishForceUpgrade(context.Background(), forceTarget(), uuid.NewString()); err == nil {
		t.Fatal("an operation unknown after a Runtime restart must fall back to a release attempt")
	}
}

func TestForceUpgradeImageReleaseWithoutHold(t *testing.T) {
	operation := uuid.NewString()
	force := Target{AppID: "image-mcp", ForceUpgrade: true}
	busy := fmt.Errorf("%w: Image upgrade admission conflict", errOCIInstallationBusy)
	if err := finishImageAdmission(busy, force, operation); err != nil {
		t.Fatal("a force drain that never held must not block completion", err)
	}
	retry := fmt.Errorf("%w: unreachable", errImageUpgradeAdmissionRetry)
	if err := finishImageAdmission(retry, force, operation); !errors.Is(err, errImageUpgradeAdmissionRetry) {
		t.Fatal("transport failures must still be retried", err)
	}
	ordinary := Target{AppID: "image-mcp"}
	if err := finishImageAdmission(busy, ordinary, operation); !errors.Is(err, errOCIInstallationBusy) {
		t.Fatal("ordinary upgrades keep the strict release", err)
	}
	if err := finishImageAdmission(nil, force, operation); err != nil {
		t.Fatal(err)
	}
}
