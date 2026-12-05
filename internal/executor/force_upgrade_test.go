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
	ledger  []string
	output  []byte
	execErr error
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
		readLedger: func(_ context.Context, namespace, workload string, reader forceLedgerReader) ([]byte, error) {
			s.ledger = append(s.ledger, namespace+"/"+workload+"/"+reader.container)
			if reader.program != higgsfieldLedgerProgram {
				return nil, errors.New("unexpected reader program")
			}
			return s.output, s.execErr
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

func TestForceUpgradeHandoverProtocol(t *testing.T) {
	operation := uuid.NewString()
	for _, tc := range []struct {
		name    string
		hold    handoverReply
		want    error
		held    bool
		actions string
		prefix  string
	}{
		{"held and idle", held(0, 2, 0), nil, true, "hold", ""},
		{"draining keeps operation running", handoverReply{status: 200, body: `{"schema_version":1,"operation_id":"OP","phase":"draining","in_process":1,"recoverable":0,"unverifiable":0,"stages":{}}`}, errForceHandoverDraining, false, "hold", ""},
		{"in-process work", held(1, 0, 0), errForceInProcess, false, "hold,release", "FORCE_IN_PROCESS: 1 in-process calls"},
		{"unverifiable records", held(0, 1, 2), errForceUnverifiable, false, "hold,release", "FORCE_UNVERIFIABLE: 2 unverifiable records"},
		{"server error retries", handoverReply{status: 503, body: `{}`}, errForceHandoverRetry, false, "hold", ""},
		{"network error retries", handoverReply{err: errors.New("dial refused")}, errForceHandoverRetry, false, "hold", ""},
		{"held by another operation", handoverReply{status: 200, body: `{"schema_version":1,"operation_id":"OP","phase":"conflict","in_process":0,"recoverable":0,"unverifiable":0,"stages":{}}`}, errOCIActivityUnavailable, false, "hold,release", "Task occupancy is unavailable"},
		{"foreign operation echo", handoverReply{status: 200, body: `{"schema_version":1,"operation_id":"` + uuid.NewString() + `","phase":"held","in_process":0,"recoverable":0,"unverifiable":0,"stages":{}}`}, errOCIActivityUnavailable, false, "hold,release", ""},
		{"missing counts", handoverReply{status: 200, body: `{"schema_version":1,"operation_id":"OP","phase":"held","stages":{}}`}, errOCIActivityUnavailable, false, "hold,release", ""},
		{"unauthorized", handoverReply{status: 401, body: `{}`}, errOCIActivityUnavailable, false, "hold,release", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &handoverStub{ready: 1, replies: map[string]handoverReply{"hold": tc.hold, "release": openReply}}
			d, err := forceUpgradeHandover(context.Background(), forceRelease("0.5.30", forceChannelYAML), forceTarget(), operation, stub.env())
			if !errors.Is(err, tc.want) || (err == nil) != (tc.want == nil) || (d != nil) != tc.held {
				t.Fatalf("unexpected handover outcome: held=%v err=%v", d != nil, err)
			}
			if stub.actions() != tc.actions || len(stub.ledger) != 0 {
				t.Fatalf("unexpected handover calls %q ledger=%v", stub.actions(), stub.ledger)
			}
			want := handoverCall{"http://higgsfield-channel.verdantflare-app.svc.cluster.local:8001/internal/upgrade-handover", "Bearer " + activityTestToken, "hold", operation}
			if stub.calls[0] != want {
				t.Fatalf("unexpected handover request %+v", stub.calls[0])
			}
			if tc.prefix != "" {
				result, ok := channelActivityResult(err)
				if !ok || result.Status != "failed" || !strings.HasPrefix(result.Message, tc.prefix) || !strings.HasSuffix(result.Message, "upgrade was not executed") {
					t.Fatalf("unexpected result %+v", result)
				}
				if errors.Is(err, errForceInProcess) || errors.Is(err, errForceUnverifiable) {
					if result.Code != "CONFLICT" {
						t.Fatalf("force refusal must be CONFLICT: %+v", result)
					}
				} else if result.Code != "SERVICE_UNAVAILABLE" {
					t.Fatalf("unreadable handover must be SERVICE_UNAVAILABLE: %+v", result)
				}
			}
		})
	}
}

func TestForceUpgradeTrustedLedgerFallback(t *testing.T) {
	operation := uuid.NewString()
	ledger := func(inProcess, recoverable, unverifiable int) []byte {
		return []byte(fmt.Sprintf("{\"in_process\": %d, \"recoverable\": %d, \"schema_version\": 1, \"stages\": {\"remote_pending\": 1, \"submission_unknown\": %d}, \"unverifiable\": %d}\n", inProcess, recoverable, recoverable-1, unverifiable))
	}
	for _, tc := range []struct {
		name    string
		version string
		yaml    string
		output  []byte
		execErr error
		ready   int32
		want    error
		reads   int
		prefix  string
	}{
		{"recoverable records hand over", "0.5.21", forceChannelYAML, ledger(0, 2, 0), nil, 1, nil, 1, ""},
		{"in-process work aborts", "0.5.21", forceChannelYAML, ledger(1, 2, 0), nil, 1, errForceInProcess, 1, "FORCE_IN_PROCESS: 1 in-process calls"},
		{"unverifiable records abort", "0.5.21", forceChannelYAML, ledger(0, 2, 3), nil, 1, errForceUnverifiable, 1, "FORCE_UNVERIFIABLE: 3 unverifiable records"},
		{"reader reports unavailable", "0.5.21", forceChannelYAML, []byte(`{"error":"ledger_unavailable"}`), nil, 1, errOCIActivityUnavailable, 1, "Task occupancy is unavailable"},
		{"exec failure retries", "0.5.21", forceChannelYAML, nil, errors.New("exec failed"), 1, errForceHandoverRetry, 1, ""},
		{"unknown version", "0.5.20", forceChannelYAML, ledger(0, 1, 0), nil, 1, errForceUnsupported, 0, "FORCE_UNSUPPORTED: running version 0.5.20"},
		{"no activity declaration", "0.5.21", "schema_version: 1\nchannel_id: higgsfield\n", ledger(0, 1, 0), nil, 1, errForceUnsupported, 0, "FORCE_UNSUPPORTED: running release does not declare channel activity"},
		{"no ready replica", "0.5.21", forceChannelYAML, ledger(1, 1, 0), nil, 0, nil, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &handoverStub{ready: tc.ready, output: tc.output, execErr: tc.execErr, replies: map[string]handoverReply{}}
			d, err := forceUpgradeHandover(context.Background(), forceRelease(tc.version, tc.yaml), forceTarget(), operation, stub.env())
			if !errors.Is(err, tc.want) || (err == nil) != (tc.want == nil) || d != nil {
				t.Fatalf("unexpected ledger outcome: held=%v err=%v", d != nil, err)
			}
			if len(stub.ledger) != tc.reads || (tc.reads == 1 && stub.ledger[0] != "verdantflare-app/higgsfield-channel/gateway") {
				t.Fatalf("unexpected ledger reads %v", stub.ledger)
			}
			if strings.Contains(stub.actions(), "release") {
				t.Fatal("ledger mode has no hold to release")
			}
			if tc.prefix != "" {
				result, ok := channelActivityResult(err)
				if !ok || !strings.HasPrefix(result.Message, tc.prefix) {
					t.Fatalf("unexpected result %+v", result)
				}
			}
		})
	}
	stub := &handoverStub{ready: 1, output: ledger(0, 1, 0), replies: map[string]handoverReply{}}
	target := forceTarget()
	target.AppID = "image-mcp"
	if _, err := forceUpgradeHandover(context.Background(), forceRelease("0.5.21", forceChannelYAML), target, operation, stub.env()); !errors.Is(err, errForceUnsupported) || len(stub.calls) != 0 {
		t.Fatal("Image MCP must keep its own admission drain", err)
	}
}

func TestForceUpgradeLedgerOutputIsStrict(t *testing.T) {
	for _, raw := range []string{
		`{"schema_version":1,"in_process":0,"recoverable":1,"unverifiable":0}`,
		`{"schema_version":2,"in_process":0,"recoverable":1,"unverifiable":0,"stages":{}}`,
		`{"schema_version":1,"in_process":-1,"recoverable":1,"unverifiable":0,"stages":{}}`,
		`{"schema_version":1,"in_process":0,"recoverable":1,"unverifiable":0,"stages":{},"records":[]}`,
		`{"schema_version":1,"in_process":0,"recoverable":1,"unverifiable":0,"stages":{"":1}}`,
		`not json`,
	} {
		if _, err := parseForceLedger([]byte(raw)); !errors.Is(err, errOCIActivityUnavailable) {
			t.Fatal("malformed ledger output accepted:", raw)
		}
	}
	counts, err := parseForceLedger([]byte("{\"in_process\": 0, \"recoverable\": 1, \"schema_version\": 1, \"stages\": {\"submission_unknown\": 1}, \"unverifiable\": 0}\r\n"))
	if err != nil || counts.Recoverable != 1 || counts.Stages["submission_unknown"] != 1 {
		t.Fatal("valid ledger output rejected", err)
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

	stub = &handoverStub{ready: 1, replies: map[string]handoverReply{"hold": held(2, 0, 0), "release": openReply}}
	applied = 0
	if err := runForceUpgrade(context.Background(), forceRelease("0.5.30", forceChannelYAML), forceTarget(), operation, stub.env(), func() error { applied++; return nil }); !errors.Is(err, errForceInProcess) || applied != 0 {
		t.Fatal("in-process work must not reach Helm", err)
	}

	stub = &handoverStub{ready: 1, output: []byte(`{"in_process":0,"recoverable":1,"schema_version":1,"stages":{"submission_unknown":1},"unverifiable":0}`), replies: map[string]handoverReply{}}
	if err := runForceUpgrade(context.Background(), forceRelease("0.5.21", forceChannelYAML), forceTarget(), operation, stub.env(), func() error { return helmErr }); !errors.Is(err, helmErr) || stub.actions() != "hold" {
		t.Fatalf("ledger mode has no hold to release: err=%v calls=%q", err, stub.actions())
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

	for _, tc := range []struct {
		failure error
		code    string
		prefix  string
	}{
		{fmt.Errorf("%w: 1 in-process calls", errForceInProcess), "CONFLICT", "FORCE_IN_PROCESS: 1 in-process calls"},
		{fmt.Errorf("%w: 2 unverifiable records", errForceUnverifiable), "CONFLICT", "FORCE_UNVERIFIABLE: 2 unverifiable records"},
		{fmt.Errorf("%w: running version 0.5.20 has neither an upgrade handover endpoint nor a trusted ledger reader", errForceUnsupported), "CONFLICT", "FORCE_UNSUPPORTED:"},
		{fmt.Errorf("%w: trusted ledger reader reported no classification", errOCIActivityUnavailable), "SERVICE_UNAVAILABLE", "Task occupancy is unavailable"},
	} {
		helm := &forceLifecycleProbe{failure: tc.failure}
		result, err := newDriver(helm).stepOCIChart(ctx, target, "upgrade", operation, "station", "org")
		if err != nil || result.Status != "failed" || result.Code != tc.code || !strings.HasPrefix(result.Message, tc.prefix) || helm.operation != operation {
			t.Fatalf("unexpected force step result %+v %v operation=%q", result, err, helm.operation)
		}
	}
	for _, retry := range []error{errForceHandoverDraining, fmt.Errorf("%w: unreachable", errForceHandoverRetry)} {
		result, err := newDriver(&forceLifecycleProbe{failure: retry}).stepOCIChart(ctx, target, "upgrade", operation, "station", "org")
		if err != nil || result.Status != "running" {
			t.Fatalf("draining or unreachable handover must retry the same operation: %+v %v", result, err)
		}
	}

	// Image MCP keeps its own drain protocol and never reaches Helm in force mode.
	image := target
	image.AppID = "image-mcp"
	helm := &forceLifecycleProbe{}
	result, _ := newDriver(helm).stepOCIChart(ctx, image, "upgrade", operation, "station", "org")
	if result.Code != "CONFLICT" || !strings.HasPrefix(result.Message, "FORCE_UNSUPPORTED:") || helm.ensured != 0 {
		t.Fatalf("force Image upgrade must be unsupported: %+v", result)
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
	result, err := newDriver(helm).stepOCIChart(ctx, ordinary, "upgrade", operation, "station", "org")
	if err != nil || result.Code != "CONFLICT" || !strings.HasPrefix(result.Message, "INSTALLATION_BUSY: application has in-flight calls (2 in-flight calls)") || helm.operation != "" {
		t.Fatalf("ordinary busy upgrade changed: %+v %v", result, err)
	}
}

func TestForceLedgerPodRequiresVerifiedRunningContainer(t *testing.T) {
	ctx := context.Background()
	reader := forceLedgerReaders["higgsfield@0.5.21"]
	readOnly := true
	labels := map[string]string{"app.kubernetes.io/name": "higgsfield-channel"}
	container := corev1.Container{Name: "gateway", Image: "example/higgsfield:v0.5.21", SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &readOnly},
		VolumeMounts: []corev1.VolumeMount{{Name: "state", MountPath: "/data/higgsfield"}, {Name: "tmp", MountPath: "/tmp"}}}
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "verdantflare-app", Name: "higgsfield-channel", UID: "deployment-uid"},
		Spec: appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: labels}, Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{Containers: []corev1.Container{container}}}}}
	yes := true
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: "verdantflare-app", Name: "higgsfield-channel-abc", UID: "rs-uid",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: d.Name, UID: d.UID, Controller: &yes}}}}
	pod := func(mutate func(*corev1.Pod)) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "verdantflare-app", Name: "higgsfield-channel-abc-1", Labels: labels,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: &yes}}},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{*container.DeepCopy()}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "gateway", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}}
		if mutate != nil {
			mutate(p)
		}
		return p
	}
	name, err := forceLedgerPod(ctx, fake.NewSimpleClientset(d, rs, pod(nil)), "verdantflare-app", "higgsfield-channel", reader)
	if err != nil || name != "higgsfield-channel-abc-1" {
		t.Fatal("verified pod rejected", err)
	}
	for label, mutate := range map[string]func(*corev1.Pod){
		"image drift":       func(p *corev1.Pod) { p.Spec.Containers[0].Image = "example/other:latest" },
		"command override":  func(p *corev1.Pod) { p.Spec.Containers[0].Command = []string{"sh"} },
		"writable root":     func(p *corev1.Pod) { p.Spec.Containers[0].SecurityContext = nil },
		"missing state":     func(p *corev1.Pod) { p.Spec.Containers[0].VolumeMounts = p.Spec.Containers[0].VolumeMounts[1:] },
		"not running":       func(p *corev1.Pod) { p.Status.Phase = corev1.PodPending },
		"container waiting": func(p *corev1.Pod) { p.Status.ContainerStatuses[0].State = corev1.ContainerState{} },
		"foreign owner":     func(p *corev1.Pod) { p.OwnerReferences[0].UID = "other" },
	} {
		if _, err := forceLedgerPod(ctx, fake.NewSimpleClientset(d, rs, pod(mutate)), "verdantflare-app", "higgsfield-channel", reader); err == nil {
			t.Fatal("unverified ledger pod accepted:", label)
		}
	}
	second := pod(nil)
	second.Name = "higgsfield-channel-abc-2"
	if _, err := forceLedgerPod(ctx, fake.NewSimpleClientset(d, rs, pod(nil), second), "verdantflare-app", "higgsfield-channel", reader); err == nil {
		t.Fatal("ambiguous ledger pod accepted")
	}
}

func TestForceUpgradeFinishSkipsReleaseWithoutHold(t *testing.T) {
	ledgerOutput := []byte(`{"in_process":0,"recoverable":1,"schema_version":1,"stages":{"submission_unknown":1},"unverifiable":0}`)
	// A lifecycle without Kubernetes access: reaching the release path fails,
	// so a nil error proves the release was skipped.
	bare := &HelmLifecycle{}

	ledgerOp := uuid.NewString()
	stub := &handoverStub{ready: 1, output: ledgerOutput, replies: map[string]handoverReply{}}
	if err := runForceUpgrade(context.Background(), forceRelease("0.5.21", forceChannelYAML), forceTarget(), ledgerOp, stub.env(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := bare.FinishForceUpgrade(context.Background(), forceTarget(), ledgerOp); err != nil {
		t.Fatal("trusted ledger mode took no hold and must not attempt a release:", err)
	}
	if _, ok := forceHolds.Load(ledgerOp); ok {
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
