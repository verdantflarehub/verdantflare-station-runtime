package executor

import (
	"bytes"
	"context"
	_ "embed"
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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// Administrator force upgrade (AppCenter guard protocol 5). Instead of refusing
// an upgrade while a channel reports in-flight calls, Runtime proves that no
// call is inside the process and every persisted call is recoverable by its
// original identity, then replaces the release. Ordinary upgrades are unchanged.

//go:embed higgsfield_0521_ledger.py
var higgsfieldLedgerProgram string

var (
	errForceInProcess    = errors.New("FORCE_IN_PROCESS")
	errForceUnverifiable = errors.New("FORCE_UNVERIFIABLE")
	errForceUnsupported  = errors.New("FORCE_UNSUPPORTED")
	// Draining and transport failures keep the operation running; the next
	// reconcile of the same operation repeats the idempotent hold.
	errForceHandoverDraining = errors.New("channel upgrade handover is draining")
	errForceHandoverRetry    = errors.New("channel upgrade handover must be read again on the original operation")
	errForceHandoverAbsent   = errors.New("channel has no upgrade handover endpoint")
)

const (
	upgradeHandoverPath     = "/internal/upgrade-handover"
	upgradeHandoverProtocol = 1
	forceStagesLimit        = 64
)

// A trusted ledger reader is bound to one exact running channel version whose
// persisted journal and stage semantics were verified from source. New
// versions must implement the handover endpoint instead of extending guesses.
type forceLedgerReader struct {
	container  string
	stateMount string
	program    string
}

var forceLedgerReaders = map[string]forceLedgerReader{
	// higgsfield_gateway/jobs.py at 0.5.21: /data/higgsfield/jobs.sqlite3, table
	// jobs, JSON record{status,stage,remote_id}. See higgsfield_0521_ledger.py.
	"higgsfield@0.5.21": {container: "gateway", stateMount: "/data/higgsfield", program: higgsfieldLedgerProgram},
}

type forceLedgerCounts struct {
	InProcess    int            `json:"in_process"`
	Recoverable  int            `json:"recoverable"`
	Unverifiable int            `json:"unverifiable"`
	Stages       map[string]int `json:"stages"`
}

type forceHandoverEnv struct {
	probe channelActivityProbe
	// readLedger runs a trusted reader inside the single running workload pod.
	readLedger func(ctx context.Context, namespace, workload string, reader forceLedgerReader) ([]byte, error)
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

func forceCountsAllowUpgrade(c forceLedgerCounts) error {
	if c.InProcess > 0 {
		return fmt.Errorf("%w: %d in-process calls", errForceInProcess, c.InProcess)
	}
	if c.Unverifiable > 0 {
		return fmt.Errorf("%w: %d unverifiable records", errForceUnverifiable, c.Unverifiable)
	}
	return nil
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

func parseForceLedger(raw []byte) (forceLedgerCounts, error) {
	var out struct {
		Schema       int            `json:"schema_version"`
		InProcess    int            `json:"in_process"`
		Recoverable  int            `json:"recoverable"`
		Unverifiable int            `json:"unverifiable"`
		Stages       map[string]int `json:"stages"`
	}
	raw = bytes.TrimRight(raw, "\r\n")
	if strictjson.Decode(bytes.NewReader(raw), 16<<10, &out) != nil || out.Schema != 1 || out.Stages == nil {
		return forceLedgerCounts{}, fmt.Errorf("%w: trusted ledger reader reported no classification", errOCIActivityUnavailable)
	}
	counts := forceLedgerCounts{InProcess: out.InProcess, Recoverable: out.Recoverable, Unverifiable: out.Unverifiable, Stages: out.Stages}
	if !validForceCounts(counts) {
		return forceLedgerCounts{}, fmt.Errorf("%w: trusted ledger reader reported no classification", errOCIActivityUnavailable)
	}
	return counts, nil
}

func runningAppVersion(rel *release.Release) string {
	if rel == nil || rel.Chart == nil || rel.Chart.Metadata == nil {
		return ""
	}
	return rel.Chart.Metadata.AppVersion
}

// forceUpgradeHandover runs immediately before Helm (design 6.1). It returns
// the declaration whose admission this operation holds, or nil when nothing
// is held (trusted ledger mode or a workload without a ready replica).
func forceUpgradeHandover(ctx context.Context, current *release.Release, t Target, operation string, env forceHandoverEnv) (*channelActivityDeclaration, error) {
	if t.AppID == "image-mcp" {
		return nil, fmt.Errorf("%w: Image MCP uses its own admission drain", errForceUnsupported)
	}
	if id, err := uuid.Parse(operation); err != nil || id.String() != operation || t.Deployment == nil {
		return nil, fmt.Errorf("%w: invalid force upgrade identity", errOCIActivityUnavailable)
	}
	d, err := declaredChannelActivity(current)
	if err != nil {
		return nil, err
	}
	if d == nil {
		return nil, fmt.Errorf("%w: running release does not declare channel activity", errForceUnsupported)
	}
	namespace, workload := t.Deployment.Namespace, t.Deployment.Name
	if env.probe.Ready != nil {
		ready, err := env.probe.Ready(ctx, namespace, workload)
		if err != nil {
			return nil, fmt.Errorf("%w: workload readiness is unknown", errOCIActivityUnavailable)
		}
		if ready == 0 {
			// No process can own in-process work; persisted records stay in the PVC.
			slog.Info("force_upgrade_handover", "app_id", t.AppID, "operation_id", operation, "basis_operation_id", t.ForceBasisOperationID, "mode", "no_ready_replica")
			return nil, nil
		}
	}
	counts, err := channelUpgradeHandover(ctx, d, t.AppID, namespace, operation, "hold", env.probe)
	switch {
	case err == nil:
		if err := forceCountsAllowUpgrade(counts); err != nil {
			_ = releaseUpgradeHandover(ctx, d, t, operation, env.probe)
			return nil, err
		}
		logForceHandover(t, operation, "handover", counts)
		return d, nil
	case errors.Is(err, errForceHandoverDraining), errors.Is(err, errForceHandoverRetry):
		return nil, err
	case !errors.Is(err, errForceHandoverAbsent):
		// The hold may have been applied before the response failed validation.
		_ = releaseUpgradeHandover(ctx, d, t, operation, env.probe)
		return nil, err
	}
	version := runningAppVersion(current)
	reader, ok := forceLedgerReaders[t.AppID+"@"+version]
	if !ok {
		return nil, fmt.Errorf("%w: running version %s has neither an upgrade handover endpoint nor a trusted ledger reader", errForceUnsupported, version)
	}
	if env.readLedger == nil {
		return nil, fmt.Errorf("%w: trusted ledger reader is unavailable", errOCIActivityUnavailable)
	}
	// This is the final read: the old version has no admission hold, so Helm
	// must follow immediately and new in-process work aborts the replacement.
	raw, err := env.readLedger(ctx, namespace, workload, reader)
	if err != nil {
		return nil, fmt.Errorf("%w: trusted ledger is unreadable", errForceHandoverRetry)
	}
	counts, err = parseForceLedger(raw)
	if err != nil {
		return nil, err
	}
	if err := forceCountsAllowUpgrade(counts); err != nil {
		return nil, err
	}
	logForceHandover(t, operation, "trusted_ledger", counts)
	return nil, nil
}

func logForceHandover(t Target, operation, mode string, c forceLedgerCounts) {
	slog.Info("force_upgrade_handover", "app_id", t.AppID, "operation_id", operation, "basis_operation_id", t.ForceBasisOperationID,
		"mode", mode, "recoverable", c.Recoverable, "stages", c.Stages)
}

// forceHolds remembers, per force operation, whether this Runtime process took
// a channel admission hold. Finish skips the release when it is known that no
// hold was taken (trusted ledger mode, no ready replica). After a Runtime
// restart the entry is gone and Finish falls back to a best-effort release.
var forceHolds sync.Map

// runForceUpgrade wraps the Helm mutation: a failed mutation reopens admission
// held by this operation before the failure is reported.
func runForceUpgrade(ctx context.Context, current *release.Release, t Target, operation string, env forceHandoverEnv, apply func() error) error {
	held, err := forceUpgradeHandover(ctx, current, t, operation, env)
	if err != nil {
		return err
	}
	forceHolds.Store(operation, held != nil)
	if err := apply(); err != nil {
		_ = releaseUpgradeHandover(ctx, held, t, operation, env.probe)
		return err
	}
	return nil
}

// forceLedgerPod resolves the single ready pod of the bound workload whose
// container still runs the verified image with the expected state mount.
func forceLedgerPod(ctx context.Context, client kubernetes.Interface, namespace, workload string, reader forceLedgerReader) (string, error) {
	invalid := errors.New("trusted ledger pod is unavailable")
	d, err := client.AppsV1().Deployments(namespace).Get(ctx, workload, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	var want *corev1.Container
	for i := range d.Spec.Template.Spec.Containers {
		if d.Spec.Template.Spec.Containers[i].Name == reader.container {
			want = &d.Spec.Template.Spec.Containers[i]
		}
	}
	selector, err := metav1.LabelSelectorAsSelector(d.Spec.Selector)
	if want == nil || err != nil || selector.Empty() {
		return "", invalid
	}
	pods, err := client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return "", err
	}
	if len(pods.Items) != 1 {
		return "", invalid
	}
	p := pods.Items[0]
	owner := metav1.GetControllerOf(&p)
	if p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning || owner == nil || owner.Kind != "ReplicaSet" ||
		(p.Spec.ShareProcessNamespace != nil && *p.Spec.ShareProcessNamespace) {
		return "", invalid
	}
	rs, err := client.AppsV1().ReplicaSets(namespace).Get(ctx, owner.Name, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	parent := metav1.GetControllerOf(rs)
	if rs.UID != owner.UID || parent == nil || parent.Kind != "Deployment" || parent.UID != d.UID {
		return "", invalid
	}
	for _, c := range p.Spec.Containers {
		if c.Name != reader.container {
			continue
		}
		stateMount := false
		for _, m := range c.VolumeMounts {
			stateMount = stateMount || (m.MountPath == reader.stateMount && !m.ReadOnly)
		}
		if c.Image != want.Image || len(c.Command) != 0 || len(c.Args) != 0 || !stateMount ||
			c.SecurityContext == nil || c.SecurityContext.ReadOnlyRootFilesystem == nil || !*c.SecurityContext.ReadOnlyRootFilesystem {
			return "", invalid
		}
		for _, s := range p.Status.ContainerStatuses {
			if s.Name == reader.container && s.Ready && s.State.Running != nil {
				return p.Name, nil
			}
		}
	}
	return "", invalid
}

func (h *HelmLifecycle) readForceLedger(ctx context.Context, namespace, workload string, reader forceLedgerReader) ([]byte, error) {
	if h.Getter == nil {
		return nil, errors.New("Kubernetes access is unavailable")
	}
	config, err := h.Getter.ToRESTConfig()
	if err != nil {
		return nil, err
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	pod, err := forceLedgerPod(ctx, client, namespace, workload, reader)
	if err != nil {
		return nil, err
	}
	return newFixedMaintenanceExec(config, client, reader.program)(ctx, namespace, pod, reader.container, nil)
}

func (h *HelmLifecycle) forceHandoverEnv() forceHandoverEnv {
	env := forceHandoverEnv{probe: h.channelProbe(), readLedger: h.readForceLedger}
	if h.forceLedger != nil {
		env.readLedger = h.forceLedger
	}
	return env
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
	if err := releaseUpgradeHandover(ctx, d, t, operation, h.channelProbe()); errors.Is(err, errForceHandoverRetry) {
		return err
	}
	forceHolds.Delete(operation)
	return nil
}

// AbortForceUpgrade reopens admission after a failed rollout, best effort.
func (h *HelmLifecycle) AbortForceUpgrade(ctx context.Context, t Target, operation string) {
	_ = h.FinishForceUpgrade(ctx, t, operation)
}
