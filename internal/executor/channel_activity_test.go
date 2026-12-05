package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/release"
)

const activityTestToken = "0123456789abcdef0123456789abcdef"

func channelRelease(channelYAML string) *release.Release {
	files := []*chart.File{{Name: "values.yaml", Data: []byte("{}")}}
	if channelYAML != "" {
		files = append(files, &chart.File{Name: "channel.yaml", Data: []byte(channelYAML)})
	}
	return &release.Release{Name: "apimart", Namespace: "verdantflare-app", Chart: &chart.Chart{Files: files}}
}

const declaredActivity = "schema_version: 1\nchannel_id: apimart\nactivity:\n  service: apimart-channel\n  port: 8000\n  path: /v1/activity\n"

type activityCall struct {
	url, auth string
}

func activityProbe(status int, body string, calls *[]activityCall) channelActivityProbe {
	return channelActivityProbe{
		Getenv: func(name string) string {
			if name == "STATION_APP_APIMART_TOKEN" {
				return activityTestToken
			}
			return ""
		},
		Do: func(r *http.Request) (*http.Response, error) {
			*calls = append(*calls, activityCall{r.URL.String(), r.Header.Get("Authorization")})
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
		},
	}
}

func TestChannelActivityGateSkipsUndeclaredReleases(t *testing.T) {
	var calls []activityCall
	probe := activityProbe(200, "", &calls)
	for name, rel := range map[string]*release.Release{
		"no chart":       {Name: "apimart"},
		"no channel":     channelRelease(""),
		"no declaration": channelRelease("schema_version: 1\nchannel_id: apimart\n"),
	} {
		if err := checkChannelActivity(context.Background(), rel, "apimart", "verdantflare-app", "apimart-channel", probe); err != nil {
			t.Fatalf("%s: undeclared release must keep the previous behavior: %v", name, err)
		}
	}
	if len(calls) != 0 {
		t.Fatalf("undeclared releases must not be probed: %+v", calls)
	}
}

func TestChannelActivityGateIdleAllowsUpgrade(t *testing.T) {
	var calls []activityCall
	probe := activityProbe(200, `{"schema_version":1,"scope":"installation","submitted_count":12,"active_count":0}`, &calls)
	if err := checkChannelActivity(context.Background(), channelRelease(declaredActivity), "apimart", "verdantflare-app", "apimart-channel", probe); err != nil {
		t.Fatalf("idle channel must allow upgrade: %v", err)
	}
	want := activityCall{"http://apimart-channel.verdantflare-app.svc.cluster.local:8000/v1/activity", "Bearer " + activityTestToken}
	if len(calls) != 1 || calls[0] != want {
		t.Fatalf("unexpected activity probe: %+v", calls)
	}
}

func TestChannelActivityGateBusyRefusesUpgrade(t *testing.T) {
	var calls []activityCall
	probe := activityProbe(200, `{"schema_version":1,"scope":"installation","submitted_count":12,"active_count":2}`, &calls)
	err := checkChannelActivity(context.Background(), channelRelease(declaredActivity), "apimart", "verdantflare-app", "apimart-channel", probe)
	if !errors.Is(err, errOCIInstallationBusy) {
		t.Fatalf("busy channel must refuse upgrade, got %v", err)
	}
	result, ok := channelActivityResult(err)
	if !ok || result.Status != "failed" || result.Code != "CONFLICT" || !strings.HasPrefix(result.Message, "INSTALLATION_BUSY") || !strings.Contains(result.Message, "2 in-flight calls") {
		t.Fatalf("busy result is not persistable as INSTALLATION_BUSY: %+v", result)
	}
}

func TestChannelActivityGateFailsClosed(t *testing.T) {
	okBody := `{"schema_version":1,"scope":"installation","submitted_count":1,"active_count":0}`
	cases := map[string]struct {
		yaml   string
		status int
		body   string
		token  bool
		netErr bool
	}{
		"unknown declaration field": {strings.Replace(declaredActivity, "  path:", "  extra: 1\n  path:", 1), 200, okBody, true, false},
		"foreign path":              {strings.Replace(declaredActivity, "/v1/activity", "/limits", 1), 200, okBody, true, false},
		"bad service name":          {strings.Replace(declaredActivity, "apimart-channel", "Apimart.channel", 1), 200, okBody, true, false},
		"bad port":                  {strings.Replace(declaredActivity, "8000", "70000", 1), 200, okBody, true, false},
		"missing token":             {declaredActivity, 200, okBody, false, false},
		"unreachable":               {declaredActivity, 200, okBody, true, true},
		"http error":                {declaredActivity, 503, `{"code":"activity_unavailable"}`, true, false},
		"wrong scope":               {declaredActivity, 200, `{"schema_version":1,"scope":"organization","submitted_count":1,"active_count":0}`, true, false},
		"missing active":            {declaredActivity, 200, `{"schema_version":1,"scope":"installation","submitted_count":1}`, true, false},
		"active above submitted":    {declaredActivity, 200, `{"schema_version":1,"scope":"installation","submitted_count":1,"active_count":3}`, true, false},
		"duplicate keys":            {declaredActivity, 200, `{"schema_version":1,"scope":"installation","submitted_count":1,"active_count":0,"active_count":0}`, true, false},
	}
	for name, c := range cases {
		probe := channelActivityProbe{
			Getenv: func(string) string {
				if c.token {
					return activityTestToken
				}
				return ""
			},
			Do: func(*http.Request) (*http.Response, error) {
				if c.netErr {
					return nil, fmt.Errorf("dial refused")
				}
				return &http.Response{StatusCode: c.status, Body: io.NopCloser(strings.NewReader(c.body)), Header: http.Header{}}, nil
			},
		}
		err := checkChannelActivity(context.Background(), channelRelease(c.yaml), "apimart", "verdantflare-app", "apimart-channel", probe)
		if !errors.Is(err, errOCIActivityUnavailable) {
			t.Fatalf("%s: expected fail-closed activity error, got %v", name, err)
		}
		result, ok := channelActivityResult(err)
		if !ok || result.Code != "SERVICE_UNAVAILABLE" || !strings.Contains(result.Message, "upgrade was not executed") {
			t.Fatalf("%s: unexpected result %+v", name, result)
		}
	}
}

func TestChannelActivityTokenEnvName(t *testing.T) {
	if got := channelActivityTokenEnv("google-flow"); got != "STATION_APP_GOOGLE_FLOW_TOKEN" {
		t.Fatalf("unexpected token env: %s", got)
	}
}

func TestOCIStepMapsBusyChannelToConflict(t *testing.T) {
	ctx := context.Background()
	helm := &chartLifecycleStub{failure: fmt.Errorf("%w: 1 in-flight calls", errOCIInstallationBusy)}
	k := &Kubernetes{Client: fake.NewSimpleClientset(), Charts: helm}
	target := Target{
		AppID:          "apimart",
		Version:        "0.1.4",
		InstallationID: "01a14d95-9a6a-72e0-be03-07ee6d33c97c",
		AppCenter:      true,
		Deployment: &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "apimart-channel", Namespace: "verdantflare-app"},
			Spec:       appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "channel", Image: "example/apimart:v0.1.4"}}}}},
		},
		OCIChart: &OCIChartMeta{ChartName: "apimart", PackageDigest: "sha256:" + strings.Repeat("b", 64)},
	}
	result, err := k.stepOCIChart(ctx, target, "install", "operation-1", "station-1", "org-1")
	if err != nil || result.Status != "failed" || result.Code != "CONFLICT" || !strings.HasPrefix(result.Message, "INSTALLATION_BUSY") {
		t.Fatalf("busy channel must surface as INSTALLATION_BUSY conflict: %+v %v", result, err)
	}
}

func TestChannelActivityGateSkipsWorkloadWithoutReadyReplica(t *testing.T) {
	var calls []activityCall
	probe := activityProbe(200, `{"schema_version":1,"scope":"installation","submitted_count":3,"active_count":2}`, &calls)
	var asked string
	probe.Ready = func(_ context.Context, namespace, name string) (int32, error) {
		asked = namespace + "/" + name
		return 0, nil
	}
	if err := checkChannelActivity(context.Background(), channelRelease(declaredActivity), "apimart", "verdantflare-app", "apimart-channel", probe); err != nil {
		t.Fatalf("a crashed workload must be repairable by upgrade: %v", err)
	}
	if asked != "verdantflare-app/apimart-channel" || len(calls) != 0 {
		t.Fatalf("unexpected readiness lookup %q or activity probe %+v", asked, calls)
	}
	probe.Ready = func(context.Context, string, string) (int32, error) { return 1, nil }
	if err := checkChannelActivity(context.Background(), channelRelease(declaredActivity), "apimart", "verdantflare-app", "apimart-channel", probe); !errors.Is(err, errOCIInstallationBusy) {
		t.Fatalf("a ready workload with in-flight calls must stay gated: %v", err)
	}
	probe.Ready = func(context.Context, string, string) (int32, error) { return 0, fmt.Errorf("api down") }
	if err := checkChannelActivity(context.Background(), channelRelease(declaredActivity), "apimart", "verdantflare-app", "apimart-channel", probe); !errors.Is(err, errOCIActivityUnavailable) {
		t.Fatalf("unknown readiness must fail closed: %v", err)
	}
}
