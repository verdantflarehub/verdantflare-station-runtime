package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/strictjson"
	"helm.sh/helm/v3/pkg/release"
)

// Administrator force upgrade (AppCenter guard protocol 5). An administrator
// may replace any managed app with a released newer version without waiting
// for in-flight work to drain. Runtime still verifies the release, template,
// workload binding and persistent task store; it closes admission on a best
// effort basis and then runs the ordinary managed replacement. Persistent
// volumes and task records stay with the installation. Ordinary upgrades are
// unchanged and keep their drain and INSTALLATION_BUSY refusal.

var (
	errForceUnsupported = errors.New("FORCE_UNSUPPORTED")
	// Draining and transport failures of the handover call itself; a force
	// upgrade proceeds past them, the release step retries transport failures.
	errForceHandoverDraining = errors.New("channel upgrade handover is draining")
	errForceHandoverRetry    = errors.New("channel upgrade handover must be read again on the original operation")
	errForceHandoverAbsent   = errors.New("channel has no upgrade handover endpoint")
)

const (
	upgradeHandoverPath     = "/internal/upgrade-handover"
	upgradeHandoverProtocol = 1
	forceStagesLimit        = 64
	forceHandoverTimeout    = 10 * time.Second
)

// forceLedgerCounts is the informational occupancy a channel reports when it
// accepts a hold. It is logged and never used to refuse a force upgrade.
type forceLedgerCounts struct {
	InProcess    int            `json:"in_process"`
	Recoverable  int            `json:"recoverable"`
	Unverifiable int            `json:"unverifiable"`
	Stages       map[string]int `json:"stages"`
}

type forceHandoverEnv struct {
	probe channelActivityProbe
}

func validForceCounts(c forceLedgerCounts) bool {
	if c.InProcess < 0 || c.Recoverable < 0 || c.Unverifiable < 0 || len(c.Stages) > forceStagesLimit {
		return false
	}
	for stage, count := range c.Stages {
		if stage == "" || len(stage) > 64 || count < 0 {
			return false
		}
	}
	return true
}

// channelUpgradeHandover calls the channel handover endpoint (design 6.2).
func channelUpgradeHandover(ctx context.Context, d *channelActivityDeclaration, appID, namespace, operation, action string, probe channelActivityProbe) (forceLedgerCounts, error) {
	var zero forceLedgerCounts
	id, err := uuid.Parse(operation)
	if err != nil || id.String() != operation || !validName(namespace) || d == nil {
		return zero, fmt.Errorf("%w: invalid upgrade handover identity", errOCIActivityUnavailable)
	}
	token := probe.Getenv(channelActivityTokenEnv(appID))
	if !validManagementToken(token) {
		return zero, fmt.Errorf("%w: %s is not configured", errOCIActivityUnavailable, channelActivityTokenEnv(appID))
	}
	payload, _ := json.Marshal(map[string]any{"schema_version": upgradeHandoverProtocol, "operation_id": operation, "action": action})
	endpoint := "http://" + d.Service + "." + namespace + ".svc.cluster.local:" + strconv.Itoa(d.Port) + upgradeHandoverPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return zero, fmt.Errorf("%w: invalid upgrade handover endpoint", errOCIActivityUnavailable)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := probe.Do(req)
	if err != nil {
		return zero, fmt.Errorf("%w: upgrade handover endpoint is unreachable", errForceHandoverRetry)
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusUnauthorized && action == "release" && appID == "midjourney" {
		return zero, errMidjourneyReleaseUnauthorized
	}
	if res.StatusCode == http.StatusNotFound {
		return zero, errForceHandoverAbsent
	}
	if res.StatusCode >= 500 {
		return zero, fmt.Errorf("%w: upgrade handover returned HTTP %d", errForceHandoverRetry, res.StatusCode)
	}
	if res.StatusCode != http.StatusOK {
		return zero, fmt.Errorf("%w: upgrade handover returned HTTP %d", errOCIActivityUnavailable, res.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, channelActivityResponseSize+1))
	if err != nil {
		return zero, fmt.Errorf("%w: upgrade handover response is unreadable", errForceHandoverRetry)
	}
	var state struct {
		Schema       *int           `json:"schema_version"`
		Operation    string         `json:"operation_id"`
		Phase        string         `json:"phase"`
		InProcess    *int           `json:"in_process"`
		Recoverable  *int           `json:"recoverable"`
		Unverifiable *int           `json:"unverifiable"`
		Stages       map[string]int `json:"stages"`
	}
	checked, err := strictjson.ReadValue(bytes.NewReader(body), channelActivityResponseSize)
	if err != nil || json.Unmarshal(checked, &state) != nil || state.Schema == nil || *state.Schema != upgradeHandoverProtocol || state.Operation != operation {
		return zero, fmt.Errorf("%w: upgrade handover response does not match the channel contract", errOCIActivityUnavailable)
	}
	if action == "release" {
		if state.Phase == "open" {
			return zero, nil
		}
		return zero, fmt.Errorf("%w: upgrade handover did not confirm release (%s)", errOCIActivityUnavailable, phaseLabel(state.Phase))
	}
	switch state.Phase {
	case "draining":
		return zero, errForceHandoverDraining
	case "held":
	case "conflict":
		return zero, fmt.Errorf("%w: upgrade handover is held by another operation", errOCIActivityUnavailable)
	default:
		return zero, fmt.Errorf("%w: upgrade handover did not confirm hold (%s)", errOCIActivityUnavailable, phaseLabel(state.Phase))
	}
	if state.InProcess == nil || state.Recoverable == nil || state.Unverifiable == nil {
		return zero, fmt.Errorf("%w: upgrade handover response does not match the channel contract", errOCIActivityUnavailable)
	}
	counts := forceLedgerCounts{InProcess: *state.InProcess, Recoverable: *state.Recoverable, Unverifiable: *state.Unverifiable, Stages: state.Stages}
	if !validForceCounts(counts) {
		return zero, fmt.Errorf("%w: upgrade handover response does not match the channel contract", errOCIActivityUnavailable)
	}
	return counts, nil
}

func phaseLabel(phase string) string {
	switch phase {
	case "open", "held", "draining", "conflict", "expired", "released":
		return phase
	}
	return "unknown phase"
}

// releaseUpgradeHandover reopens admission held by this operation. A channel
// without the endpoint (404) holds nothing. Errors are best-effort: the channel
// gate also expires on its own.
func releaseUpgradeHandover(ctx context.Context, d *channelActivityDeclaration, t Target, operation string, probe channelActivityProbe) error {
	if d == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_, err := channelUpgradeHandover(ctx, d, t.AppID, t.Deployment.Namespace, operation, "release", probe)
	if errors.Is(err, errForceHandoverAbsent) {
		return nil
	}
	if err != nil {
		slog.Warn("force_upgrade_release_failed", "app_id", t.AppID, "operation_id", operation, "error", err.Error())
	}
	return err
}

// forceUpgradeHandover runs immediately before Helm. It asks a channel that
// declares activity to hold admission so no new call starts on the old
// version, and returns the declaration whose hold must be released later.
// It never refuses: in-process, unverifiable or unreadable work does not block
// an administrator force upgrade. Image MCP closes admission through its own
// drain in the Helm lifecycle and holds nothing here.
func forceUpgradeHandover(ctx context.Context, current *release.Release, t Target, operation string, env forceHandoverEnv) *channelActivityDeclaration {
	if t.AppID == "image-mcp" || t.Deployment == nil {
		return nil
	}
	d, err := declaredChannelActivity(current)
	if err != nil || d == nil {
		slog.Info("force_upgrade_handover", "app_id", t.AppID, "operation_id", operation, "mode", "no_channel_activity")
		return nil
	}
	namespace, workload := t.Deployment.Namespace, t.Deployment.Name
	if env.probe.Ready != nil {
		if ready, err := env.probe.Ready(ctx, namespace, workload); err == nil && ready == 0 {
			slog.Info("force_upgrade_handover", "app_id", t.AppID, "operation_id", operation, "mode", "no_ready_replica")
			return nil
		}
	}
	holdCtx, cancel := context.WithTimeout(ctx, forceHandoverTimeout)
	defer cancel()
	counts, err := channelUpgradeHandover(holdCtx, d, t.AppID, namespace, operation, "hold", env.probe)
	switch {
	case err == nil:
		slog.Info("force_upgrade_handover", "app_id", t.AppID, "operation_id", operation, "mode", "held",
			"in_process", counts.InProcess, "recoverable", counts.Recoverable, "unverifiable", counts.Unverifiable, "stages", counts.Stages)
		return d
	case errors.Is(err, errForceHandoverAbsent):
		slog.Info("force_upgrade_handover", "app_id", t.AppID, "operation_id", operation, "mode", "no_handover_endpoint")
		return nil
	default:
		// The hold may have been applied (draining, or a response that failed
		// validation); keep the declaration so the hold is released later.
		slog.Warn("force_upgrade_handover", "app_id", t.AppID, "operation_id", operation, "mode", "best_effort", "error", err.Error())
		return d
	}
}

// forceHolds remembers, per force operation, whether this Runtime process took
// a channel admission hold. Finish skips the release when it is known that no
// hold was taken (no channel activity, no endpoint, no ready replica). After a Runtime
// restart the entry is gone and Finish falls back to a best-effort release.
var forceHolds sync.Map

// runForceUpgrade wraps the Helm mutation: a failed mutation reopens admission
// held by this operation before the failure is reported.
func runForceUpgrade(ctx context.Context, current *release.Release, t Target, operation string, env forceHandoverEnv, apply func() error) error {
	held := forceUpgradeHandover(ctx, current, t, operation, env)
	forceHolds.Store(operation, held != nil)
	if err := apply(); err != nil {
		_ = releaseUpgradeHandover(ctx, held, t, operation, env.probe)
		return err
	}
	return nil
}

func (h *HelmLifecycle) forceHandoverEnv() forceHandoverEnv {
	return forceHandoverEnv{probe: h.channelProbe()}
}

// FinishForceUpgrade reopens admission after the target rollout is Ready. Only
// a transient transport failure is returned, so the step retries the release;
// a target without the endpoint or with an expired hold has nothing to reopen.
func (h *HelmLifecycle) FinishForceUpgrade(ctx context.Context, t Target, operation string) error {
	if v, ok := forceHolds.Load(operation); ok && !v.(bool) {
		forceHolds.Delete(operation)
		slog.Info("force_upgrade_release_skipped", "app_id", t.AppID, "operation_id", operation, "reason", "no_hold_taken")
		return nil
	}
	cfg, err := h.configuration(t.Deployment.Namespace)
	if err != nil {
		return err
	}
	current, err := cfg.Releases.Last(t.AppID)
	if err != nil {
		return err
	}
	d, err := declaredChannelActivity(current)
	if err != nil || d == nil {
		return nil
	}
	if err := releaseUpgradeHandover(ctx, d, t, operation, h.channelProbe()); errors.Is(err, errForceHandoverRetry) || (t.update != nil && err != nil) {
		return err
	}
	forceHolds.Delete(operation)
	return nil
}

// AbortForceUpgrade reopens admission after a failed rollout, best effort.
func (h *HelmLifecycle) AbortForceUpgrade(ctx context.Context, t Target, operation string) {
	_ = h.FinishForceUpgrade(ctx, t, operation)
}
