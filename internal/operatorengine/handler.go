// Package operatorengine implements the Station Runtime controlled Operator Engine API
// (/internal/v1/operator-engine/{app_id}/*) per 04-station-runtime-design.operator-engine.md (A05 slimmed).
package operatorengine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	PathPrefix      = "/internal/v1/operator-engine/"
	MaxLogBytes     = 64 << 10
	MaxJobBodyBytes = 64 << 10
	MaxJobParams    = 64
	MaxParamLen     = 4096
)

var (
	ErrUnauthenticated      = errors.New("UNAUTHENTICATED")
	ErrOutOfScope           = errors.New("OUT_OF_SCOPE")
	ErrAppStopped           = errors.New("APP_STOPPED")
	ErrLeaseRequired        = errors.New("LEASE_REQUIRED")
	ErrConcurrencyExceeded  = errors.New("CONCURRENCY_EXCEEDED")
	ErrTemplateParamInvalid = errors.New("TEMPLATE_PARAM_REJECTED")
	ErrAlreadyExists        = errors.New("JOB_ALREADY_EXISTS")
)

// Caller is the verified operator ServiceAccount identity mapped to an installed app_id.
type Caller struct {
	Namespace      string
	ServiceAccount string
	AppID          string
}

// Authenticator verifies a projected ServiceAccount token via K8s TokenReview
// (checking audience) and maps (namespace, serviceAccount) -> appID via Core installation records.
type Authenticator interface {
	Authenticate(ctx context.Context, bearerToken string) (Caller, error)
}

// ParamRule defines one whitelisted template parameter.
type ParamRule struct {
	Type     string   // "string", "int", "bool", "artifact_id"
	Enum     []string // optional allowed string values
	MaxLen   int      // defaults to MaxParamLen
	EnvName  string   // fixed target env var name in Job container
	Required bool
}

// JobTemplate describes a Chart-registered Job template.
type JobTemplate struct {
	Manifest       JobTemplateManifest
	Name           string
	Digest         string
	MaxConcurrency int
	RequiresGPU    bool
	Params         map[string]ParamRule
}

// AppScope holds the Chart-registered resources owned by an operator app.
type AppScope struct {
	InstallationID       string
	ServiceAccount       string
	InferenceDeployments []string
	AppID                string
	Namespace            string
	InferenceDeployment  string
	ControlDeployment    string
	JobTemplates         map[string]JobTemplate
}

type StatusSnapshot struct {
	AppID           string `json:"appId"`
	Deployment      string `json:"deployment"`
	DesiredReplicas int32  `json:"desiredReplicas"`
	ReadyReplicas   int32  `json:"readyReplicas"`
	LeaseHolder     string `json:"leaseHolder,omitempty"`
	IdleScaleInSec  *int64 `json:"idleScaleInSec,omitempty"`
}

type K8sEvent struct {
	Reason    string `json:"reason"`
	Message   string `json:"message"`
	Type      string `json:"type"`
	Timestamp string `json:"timestamp"`
}

type JobSummary struct {
	Name       string `json:"name"`
	Status     string `json:"status"` // active, succeeded, failed
	ExitCode   *int32 `json:"exitCode,omitempty"`
	DurationMs int64  `json:"durationMs"`
	OwnerAppID string `json:"-"`
}

type ReclaimResult struct {
	AppID         string `json:"appId"`
	WorkerSettled bool   `json:"workerSettled"`
	ScaledToZero  bool   `json:"scaledToZero"`
}

// Backend abstracts K8s List/Watch cache reads, :5056 lease/stop-gate checks,
// and controlled scale/Job mutations.
type Backend interface {
	LookupScope(ctx context.Context, appID string) (AppScope, bool, error)
	IsAppStopped(ctx context.Context, appID string) (bool, error)
	HasValidLease(ctx context.Context, appID, leaseID string) (bool, error)

	// Read-only (must read from cache and NEVER wake 0-replica workloads).
	GetStatus(ctx context.Context, scope AppScope) (StatusSnapshot, error)
	ListEvents(ctx context.Context, scope AppScope, limit int) ([]K8sEvent, error)
	GetLogs(ctx context.Context, scope AppScope, tailBytes int) (string, error)
	ListJobs(ctx context.Context, scope AppScope, limit int) ([]JobSummary, error)

	// Controlled writes.
	ScaleInference(ctx context.Context, scope AppScope, replicas int32) error
	ReclaimAndScaleZero(ctx context.Context, scope AppScope, leaseID string) (ReclaimResult, error)
	CreateJob(ctx context.Context, scope AppScope, jobName string, tmpl JobTemplate, env map[string]string) (JobSummary, error)
	DeleteJob(ctx context.Context, scope AppScope, jobName string) error
}

// GPUPinner is implemented by backends that can pin an app's inference pods to
// the card its :5056 lease granted before warm scales them up.
type GPUPinner interface {
	PinInferenceGPU(ctx context.Context, scope AppScope, leaseID string) error
}

type Handler struct {
	jobMu   sync.Mutex
	Auth    Authenticator
	Backend Backend
	Logger  *slog.Logger
}

type warmRequest struct {
	LeaseID string `json:"leaseId"`
}

type reclaimRequest struct {
	LeaseID string `json:"leaseId"`
}

type createJobRequest struct {
	TaskID         string         `json:"taskId"`
	Template       string         `json:"template"`
	TemplateDigest string         `json:"templateDigest"`
	LeaseID        string         `json:"leaseId,omitempty"`
	Params         map[string]any `json:"params"`
}

var (
	validTaskIDPattern   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$`)
	validArtifactPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}$`)
	redactPatterns       = []*regexp.Regexp{
		regexp.MustCompile(`(?i)(Bearer\s+)[A-Za-z0-9._\-+/=]+`),
		regexp.MustCompile(`(?i)(password|passwd|secret|token|cookie|authorization)([\s:=]+["']?)([^\s"',;]+)`),
		regexp.MustCompile(`(?i)([?&](?:X-Amz-Signature|Signature|token|sig|key)=)[^&\s]+`),
	}
)

// RedactLogs strips tokens, passwords, cookies, and signed URLs (A05: preserves private IPs)
// and truncates output to MaxLogBytes.
func RedactLogs(raw string) string {
	if len(raw) > MaxLogBytes {
		raw = raw[len(raw)-MaxLogBytes:]
	}
	out := redactPatterns[0].ReplaceAllString(raw, "${1}[REDACTED]")
	out = redactPatterns[1].ReplaceAllString(out, "${1}${2}[REDACTED]")
	out = redactPatterns[2].ReplaceAllString(out, "${1}[REDACTED]")
	return out
}

// EscapeK8sEnv prevents Kubernetes $(VAR) interpolation by doubling '$('.
func EscapeK8sEnv(val string) string {
	return strings.ReplaceAll(val, "$(", "$$(")
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	if h == nil || h.Auth == nil || h.Backend == nil {
		writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "operator engine not configured")
		return
	}
	authz := r.Header.Get("Authorization")
	if !strings.HasPrefix(authz, "Bearer ") {
		writeErr(w, http.StatusUnauthorized, "UNAUTHENTICATED", "missing bearer token")
		return
	}
	caller, err := h.Auth.Authenticate(r.Context(), strings.TrimPrefix(authz, "Bearer "))
	if err != nil || caller.AppID == "" {
		writeErr(w, http.StatusUnauthorized, "UNAUTHENTICATED", "invalid or unmapped service account token")
		return
	}

	rel := strings.TrimPrefix(r.URL.Path, PathPrefix)
	parts := strings.Split(strings.Trim(rel, "/"), "/")
	if len(parts) < 2 || parts[0] == "" {
		writeErr(w, http.StatusNotFound, "NOT_FOUND", "invalid operator-engine path")
		return
	}
	pathAppID, action := parts[0], parts[1]
	if pathAppID != caller.AppID {
		writeErr(w, http.StatusForbidden, "OUT_OF_SCOPE", "caller identity does not match target app_id")
		return
	}

	scope, ok, err := h.Backend.LookupScope(r.Context(), caller.AppID)
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "scope lookup unavailable")
		return
	}
	if !ok {
		writeErr(w, http.StatusForbidden, "OUT_OF_SCOPE", "application has no registered operator scope")
		return
	}
	if caller.Namespace != scope.Namespace || caller.ServiceAccount != scope.ServiceAccount && scope.ServiceAccount != "" {
		writeErr(w, http.StatusForbidden, "OUT_OF_SCOPE", "caller does not match installed scope")
		return
	}

	switch {
	case r.Method == http.MethodGet && action == "status" && len(parts) == 2:
		targetScope, ok := resolveWorkloadScope(r, scope)
		if !ok {
			writeErr(w, http.StatusForbidden, "OUT_OF_SCOPE", "requested workload is not in application inference scope")
			return
		}
		snap, err := h.Backend.GetStatus(r.Context(), targetScope)
		if err != nil {
			writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, snap)

	case r.Method == http.MethodGet && action == "events" && len(parts) == 2:
		targetScope, ok := resolveWorkloadScope(r, scope)
		if !ok {
			writeErr(w, http.StatusForbidden, "OUT_OF_SCOPE", "requested workload is not in application inference scope")
			return
		}
		events, err := h.Backend.ListEvents(r.Context(), targetScope, 50)
		if err != nil {
			writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": events})

	case r.Method == http.MethodGet && action == "logs" && len(parts) == 2:
		targetScope, ok := resolveWorkloadScope(r, scope)
		if !ok {
			writeErr(w, http.StatusForbidden, "OUT_OF_SCOPE", "requested workload is not in application inference scope")
			return
		}
		raw, err := h.Backend.GetLogs(r.Context(), targetScope, MaxLogBytes)
		if err != nil {
			writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"logs": RedactLogs(raw), "truncated": len(raw) > MaxLogBytes})

	case r.Method == http.MethodGet && action == "jobs" && len(parts) == 2:
		jobs, err := h.Backend.ListJobs(r.Context(), scope, 20)
		if err != nil {
			writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": jobs})

	case r.Method == http.MethodPost && action == "warm" && len(parts) == 2:
		targetScope, ok := resolveWorkloadScope(r, scope)
		if !ok {
			h.audit(scope.AppID, "warm", r.URL.Query().Get("workload"), "", "OUT_OF_SCOPE", started)
			writeErr(w, http.StatusForbidden, "OUT_OF_SCOPE", "requested workload is not in application inference scope")
			return
		}
		h.handleWarm(w, r, targetScope, started)

	case r.Method == http.MethodPost && action == "reclaim" && len(parts) == 2:
		targetScope, ok := resolveWorkloadScope(r, scope)
		if !ok {
			h.audit(scope.AppID, "reclaim", r.URL.Query().Get("workload"), "", "OUT_OF_SCOPE", started)
			writeErr(w, http.StatusForbidden, "OUT_OF_SCOPE", "requested workload is not in application inference scope")
			return
		}
		h.handleReclaim(w, r, targetScope, started)

	case r.Method == http.MethodPost && action == "jobs" && len(parts) == 2:
		h.handleCreateJob(w, r, scope, started)

	case r.Method == http.MethodDelete && action == "jobs" && len(parts) == 3 && parts[2] != "":
		h.handleDeleteJob(w, r, scope, parts[2], started)

	default:
		writeErr(w, http.StatusNotFound, "NOT_FOUND", "unsupported operator-engine endpoint")
	}
}

func resolveWorkloadScope(r *http.Request, scope AppScope) (AppScope, bool) {
	vals, exists := r.URL.Query()["workload"]
	if !exists {
		return scope, true
	}
	if len(vals) != 1 {
		return AppScope{}, false
	}
	target := strings.TrimSpace(vals[0])
	if target == "" {
		return scope, true
	}
	if !slices.Contains(deploymentNames(scope), target) {
		return AppScope{}, false
	}
	narrowed := scope
	narrowed.InferenceDeployment = target
	narrowed.InferenceDeployments = []string{target}
	narrowed.ControlDeployment = ""
	return narrowed, true
}

func (h *Handler) handleWarm(w http.ResponseWriter, r *http.Request, scope AppScope, started time.Time) {
	names := deploymentNames(scope)
	targetName := scope.InferenceDeployment
	if targetName == "" && len(names) > 0 {
		targetName = names[0]
	}
	if stopped, err := h.Backend.IsAppStopped(r.Context(), scope.AppID); err != nil || stopped {
		h.audit(scope.AppID, "warm", targetName, "", "APP_STOPPED", started)
		writeErr(w, http.StatusConflict, "APP_STOPPED", "application is stopped")
		return
	}
	var req warmRequest
	if err := decodeStrictJSON(r.Body, 4<<10, &req); err != nil || strings.TrimSpace(req.LeaseID) == "" {
		writeErr(w, http.StatusConflict, "LEASE_REQUIRED", "valid :5056 leaseId is required to warm workload")
		return
	}
	valid, err := h.Backend.HasValidLease(r.Context(), scope.AppID, req.LeaseID)
	if err != nil || !valid {
		h.audit(scope.AppID, "warm", targetName, req.LeaseID, "LEASE_REQUIRED", started)
		writeErr(w, http.StatusConflict, "LEASE_REQUIRED", "valid :5056 lease owned by this app is required")
		return
	}
	if len(names) == 0 {
		writeErr(w, http.StatusForbidden, "OUT_OF_SCOPE", "app has no registered inference deployment")
		return
	}
	if pinner, ok := h.Backend.(GPUPinner); ok {
		if err := pinner.PinInferenceGPU(r.Context(), scope, req.LeaseID); err != nil {
			h.audit(scope.AppID, "warm", targetName, req.LeaseID, "PIN_FAILED", started)
			writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "failed to pin inference deployment to the leased GPU")
			return
		}
	}
	if err := h.Backend.ScaleInference(r.Context(), scope, 1); err != nil {
		h.audit(scope.AppID, "warm", targetName, req.LeaseID, "FAILED", started)
		writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "failed to scale inference deployment")
		return
	}
	h.audit(scope.AppID, "warm", targetName, req.LeaseID, "OK", started)
	writeJSON(w, http.StatusOK, map[string]any{"status": "warming", "deployment": targetName})
}

func (h *Handler) handleReclaim(w http.ResponseWriter, r *http.Request, scope AppScope, started time.Time) {
	// Reclaim is permitted even when desired_state=stopped so D2 in-flight cleanup converges.
	var req reclaimRequest
	_ = decodeStrictJSON(r.Body, 4<<10, &req)
	res, err := h.Backend.ReclaimAndScaleZero(r.Context(), scope, req.LeaseID)
	if err != nil {
		h.audit(scope.AppID, "reclaim", scope.InferenceDeployment, req.LeaseID, "FAILED", started)
		writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", err.Error())
		return
	}
	h.audit(scope.AppID, "reclaim", scope.InferenceDeployment, req.LeaseID, "OK", started)
	writeJSON(w, http.StatusOK, res)
}

func (h *Handler) handleCreateJob(w http.ResponseWriter, r *http.Request, scope AppScope, started time.Time) {
	h.jobMu.Lock()
	defer h.jobMu.Unlock()
	if stopped, err := h.Backend.IsAppStopped(r.Context(), scope.AppID); err != nil || stopped {
		h.audit(scope.AppID, "create_job", "", "", "APP_STOPPED", started)
		writeErr(w, http.StatusConflict, "APP_STOPPED", "application is stopped")
		return
	}
	var req createJobRequest
	if err := decodeStrictJSON(r.Body, MaxJobBodyBytes, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "TEMPLATE_PARAM_REJECTED", "invalid or unknown fields in job request")
		return
	}
	if !validTaskIDPattern.MatchString(req.TaskID) {
		writeErr(w, http.StatusBadRequest, "TEMPLATE_PARAM_REJECTED", "invalid taskId")
		return
	}
	tmpl, ok := scope.JobTemplates[req.Template]
	if !ok || tmpl.Digest == "" || tmpl.Digest != req.TemplateDigest {
		writeErr(w, http.StatusBadRequest, "TEMPLATE_PARAM_REJECTED", "unknown job template or digest mismatch")
		return
	}
	env, err := validateJobParams(tmpl, req.Params)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "TEMPLATE_PARAM_REJECTED", err.Error())
		return
	}
	if tmpl.RequiresGPU {
		valid, err := h.Backend.HasValidLease(r.Context(), scope.AppID, req.LeaseID)
		if err != nil || !valid {
			writeErr(w, http.StatusConflict, "LEASE_REQUIRED", "GPU job requires a valid :5056 lease")
			return
		}
	}
	// A05: count active jobs directly from List/Watch cache (no persistent slot table).
	maxConc := tmpl.MaxConcurrency
	if maxConc <= 0 {
		maxConc = 1
	}
	jobs, err := h.Backend.ListJobs(r.Context(), scope, 100)
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "unable to inspect active jobs")
		return
	}
	activeCount := 0
	jobName := deterministicJobName(scope.AppID, req.TaskID)
	for _, j := range jobs {
		if j.Name == jobName {
			// Idempotent replay: return existing Job.
			writeJSON(w, http.StatusOK, j)
			return
		}
		if j.Status == "active" {
			activeCount++
		}
	}
	if activeCount >= maxConc {
		writeErr(w, http.StatusConflict, "CONCURRENCY_EXCEEDED", "template max concurrency reached")
		return
	}
	created, err := h.Backend.CreateJob(r.Context(), scope, jobName, tmpl, env)
	if err != nil {
		if errors.Is(err, ErrAlreadyExists) {
			writeJSON(w, http.StatusOK, created)
			return
		}
		h.audit(scope.AppID, "create_job", jobName, req.LeaseID, "FAILED", started)
		writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", err.Error())
		return
	}
	h.audit(scope.AppID, "create_job", jobName, req.LeaseID, "OK", started)
	writeJSON(w, http.StatusCreated, created)
}

func (h *Handler) handleDeleteJob(w http.ResponseWriter, r *http.Request, scope AppScope, jobName string, started time.Time) {
	jobs, err := h.Backend.ListJobs(r.Context(), scope, 100)
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "unable to inspect jobs")
		return
	}
	owned := false
	for _, j := range jobs {
		if j.Name == jobName && (j.OwnerAppID == "" || j.OwnerAppID == scope.AppID) {
			owned = true
			break
		}
	}
	if !owned {
		h.audit(scope.AppID, "delete_job", jobName, "", "OUT_OF_SCOPE", started)
		writeErr(w, http.StatusForbidden, "OUT_OF_SCOPE", "job does not belong to this application")
		return
	}
	if err := h.Backend.DeleteJob(r.Context(), scope, jobName); err != nil {
		h.audit(scope.AppID, "delete_job", jobName, "", "FAILED", started)
		writeErr(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", err.Error())
		return
	}
	h.audit(scope.AppID, "delete_job", jobName, "", "OK", started)
	writeJSON(w, http.StatusAccepted, map[string]any{"status": "deleting", "job": jobName})
}

func validateJobParams(tmpl JobTemplate, params map[string]any) (map[string]string, error) {
	if len(params) > MaxJobParams {
		return nil, errors.New("too many parameters")
	}
	for k := range params {
		if _, allowed := tmpl.Params[k]; !allowed {
			return nil, errors.New("unknown parameter: " + k)
		}
	}
	env := make(map[string]string, len(params))
	for name, rule := range tmpl.Params {
		val, exists := params[name]
		if !exists || val == nil {
			if rule.Required {
				return nil, errors.New("missing required parameter: " + name)
			}
			continue
		}
		var strVal string
		switch rule.Type {
		case "string", "artifact_id":
			s, ok := val.(string)
			if !ok {
				return nil, errors.New("parameter must be string: " + name)
			}
			maxLen := rule.MaxLen
			if maxLen <= 0 || maxLen > MaxParamLen {
				maxLen = MaxParamLen
			}
			if len(s) > maxLen {
				return nil, errors.New("parameter exceeds max length: " + name)
			}
			if rule.Type == "artifact_id" {
				if strings.Contains(s, "..") || strings.HasPrefix(s, "/") || strings.Contains(s, "\\") || !validArtifactPattern.MatchString(s) {
					return nil, errors.New("invalid artifact_id: " + name)
				}
			}
			if len(rule.Enum) > 0 && !slices.Contains(rule.Enum, s) {
				return nil, errors.New("parameter value not in enum: " + name)
			}
			strVal = EscapeK8sEnv(s)
		case "int":
			num, ok := val.(json.Number)
			if !ok {
				return nil, errors.New("parameter must be integer: " + name)
			}
			if _, err := num.Int64(); err != nil {
				return nil, errors.New("parameter must be integer: " + name)
			}
			strVal = num.String()
		case "bool":
			b, ok := val.(bool)
			if !ok {
				return nil, errors.New("parameter must be boolean: " + name)
			}
			if b {
				strVal = "true"
			} else {
				strVal = "false"
			}
		default:
			return nil, errors.New("unsupported parameter type")
		}
		envName := rule.EnvName
		if envName == "" {
			envName = "VF_PARAM_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
		}
		env[envName] = strVal
	}
	return env, nil
}

func deterministicJobName(appID, taskID string) string {
	cleanTask := strings.ToLower(strings.ReplaceAll(taskID, "_", "-"))
	name := appID + "-" + cleanTask
	if len(name) > 63 {
		name = strings.TrimRight(name[:63], "-")
	}
	return name
}

func decodeStrictJSON(r io.Reader, limit int64, dst any) error {
	if r == nil {
		return errors.New("empty body")
	}
	raw, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || int64(len(raw)) > limit || len(raw) == 0 {
		return errors.New("body invalid or too large")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("trailing tokens")
	}
	return nil
}

func (h *Handler) audit(appID, action, target, leaseID, outcome string, started time.Time) {
	if h.Logger != nil {
		h.Logger.Info("operator_engine_write",
			"app_id", appID,
			"action", action,
			"target", target,
			"lease_id", leaseID,
			"outcome", outcome,
			"duration_ms", time.Since(started).Milliseconds(),
		)
	}
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{"error_code": code, "message": msg})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
