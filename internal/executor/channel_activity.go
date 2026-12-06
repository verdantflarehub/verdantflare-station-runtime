package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/strictjson"
	"helm.sh/helm/v3/pkg/release"
	"sigs.k8s.io/yaml"
)

// Channel apps declare an optional upgrade gate in channel.yaml (channel
// contract v1, "升级前在途门禁声明"). The declaration of the running release is
// authoritative because it describes the process that owns in-flight calls.

var (
	errOCIInstallationBusy      = errors.New("INSTALLATION_BUSY")
	errOCIActivityUnavailable   = errors.New("ACTIVITY_UNAVAILABLE")
	channelActivityServiceName  = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
	channelActivityPath         = "/v1/activity"
	channelActivityResponseSize = int64(64 << 10)
)

type channelActivityDeclaration struct {
	Service string `json:"service"`
	Port    int    `json:"port"`
	Path    string `json:"path"`
}

type channelActivityProbe struct {
	Getenv func(string) string
	Do     func(*http.Request) (*http.Response, error)
	// Ready reports ready replicas of the running workload. A workload with no
	// ready replica cannot own in-flight calls (persisted records survive in the
	// PVC), so the gate must not block the upgrade that repairs it.
	Ready func(ctx context.Context, namespace, name string) (int32, error)
}

func defaultChannelActivityProbe() channelActivityProbe {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return channelActivityProbe{Getenv: os.Getenv, Do: client.Do}
}

func channelActivityTokenEnv(appID string) string {
	return "STATION_APP_" + strings.ToUpper(strings.ReplaceAll(appID, "-", "_")) + "_TOKEN"
}

type channelActivityPayload struct {
	SchemaVersion  int    `json:"schema_version"`
	Scope          string `json:"scope"`
	ActiveCount    int    `json:"active_count"`
	SubmittedCount int    `json:"submitted_count"`
}

func parseChannelActivityYAML(raw []byte) (*channelActivityDeclaration, error) {
	if raw == nil {
		return nil, nil
	}
	var doc map[string]json.RawMessage
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%w: channel.yaml is not valid YAML", errOCIActivityUnavailable)
	}
	section, ok := doc["activity"]
	if !ok || string(section) == "null" {
		return nil, nil
	}
	var d channelActivityDeclaration
	decoder := json.NewDecoder(bytes.NewReader(section))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&d) != nil || !channelActivityServiceName.MatchString(d.Service) || d.Port < 1 || d.Port > 65535 || d.Path != channelActivityPath {
		return nil, fmt.Errorf("%w: channel.yaml activity declaration is invalid", errOCIActivityUnavailable)
	}
	return &d, nil
}

// declaredChannelActivity returns nil when the running Chart has no activity
// declaration. A present but malformed declaration is an error (fail closed).
func declaredChannelActivity(rel *release.Release) (*channelActivityDeclaration, error) {
	if rel == nil || rel.Chart == nil {
		return nil, nil
	}
	var raw []byte
	for _, file := range rel.Chart.Files {
		if file != nil && file.Name == "channel.yaml" {
			raw = file.Data
			break
		}
	}
	return parseChannelActivityYAML(raw)
}

// readChannelActivity fetches the channel /v1/activity payload without applying
// the upgrade occupancy gate (active_count > 0 is returned as a normal fact).
func readChannelActivity(ctx context.Context, d *channelActivityDeclaration, appID, namespace string, probe channelActivityProbe) (*channelActivityPayload, error) {
	if d == nil {
		return nil, nil
	}
	if probe.Getenv == nil || probe.Do == nil {
		def := defaultChannelActivityProbe()
		if probe.Getenv == nil {
			probe.Getenv = def.Getenv
		}
		if probe.Do == nil {
			probe.Do = def.Do
		}
	}
	token := probe.Getenv(channelActivityTokenEnv(appID))
	if !validManagementToken(token) {
		return nil, fmt.Errorf("%w: %s is not configured", errOCIActivityUnavailable, channelActivityTokenEnv(appID))
	}
	endpoint := "http://" + d.Service + "." + namespace + ".svc.cluster.local:" + strconv.Itoa(d.Port) + d.Path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid activity endpoint", errOCIActivityUnavailable)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := probe.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: activity endpoint is unreachable", errOCIActivityUnavailable)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: activity endpoint returned HTTP %d", errOCIActivityUnavailable, res.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, channelActivityResponseSize+1))
	if err != nil || int64(len(body)) > channelActivityResponseSize {
		return nil, fmt.Errorf("%w: activity response is unreadable", errOCIActivityUnavailable)
	}
	var activity struct {
		Schema    *int   `json:"schema_version"`
		Scope     string `json:"scope"`
		Active    *int   `json:"active_count"`
		Submitted *int   `json:"submitted_count"`
	}
	checked, err := strictjson.ReadValue(bytes.NewReader(body), channelActivityResponseSize)
	if err != nil || json.Unmarshal(checked, &activity) != nil || activity.Schema == nil || *activity.Schema != 1 || activity.Scope != "installation" ||
		activity.Active == nil || activity.Submitted == nil || *activity.Active < 0 || *activity.Submitted < *activity.Active {
		return nil, fmt.Errorf("%w: activity response does not match the channel contract", errOCIActivityUnavailable)
	}
	return &channelActivityPayload{
		SchemaVersion:  *activity.Schema,
		Scope:          activity.Scope,
		ActiveCount:    *activity.Active,
		SubmittedCount: *activity.Submitted,
	}, nil
}

// checkChannelActivity refuses an upgrade while the running channel reports
// in-flight calls, and fails closed when occupancy cannot be proven.
func checkChannelActivity(ctx context.Context, rel *release.Release, appID, namespace, workload string, probe channelActivityProbe) error {
	d, err := declaredChannelActivity(rel)
	if err != nil || d == nil {
		return err
	}
	if probe.Ready != nil {
		ready, err := probe.Ready(ctx, namespace, workload)
		if err != nil {
			return fmt.Errorf("%w: workload readiness is unknown", errOCIActivityUnavailable)
		}
		if ready == 0 {
			return nil
		}
	}
	activity, err := readChannelActivity(ctx, d, appID, namespace, probe)
	if err != nil {
		return err
	}
	if activity.ActiveCount != 0 {
		return fmt.Errorf("%w: %d in-flight calls", errOCIInstallationBusy, activity.ActiveCount)
	}
	return nil
}

func channelActivityResult(err error) (Result, bool) {
	switch {
	case errors.Is(err, errOCIInstallationBusy):
		return failed("CONFLICT", "INSTALLATION_BUSY: application has in-flight calls ("+strings.TrimPrefix(err.Error(), errOCIInstallationBusy.Error()+": ")+"); upgrade was not executed"), true
	case errors.Is(err, errForceInProcess), errors.Is(err, errForceUnverifiable), errors.Is(err, errForceUnsupported):
		return failed("CONFLICT", err.Error()+"; upgrade was not executed"), true
	case errors.Is(err, errOCIActivityUnavailable):
		return failed("SERVICE_UNAVAILABLE", "Task occupancy is unavailable ("+strings.TrimPrefix(err.Error(), errOCIActivityUnavailable.Error()+": ")+"); upgrade was not executed"), true
	}
	return Result{}, false
}
