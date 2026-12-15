package operatorengine

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/scheduler"
	"io"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"slices"
	"strings"
	"time"
)

const TokenAudience = "verdantflare-operator-engine"
const scopeLabel = "station.verdantflare.com/app-id"
const installationAnnotation = "station.verdantflare.com/installation-id"

type KubernetesBackend struct {
	Client    kubernetes.Interface
	Pool      *pgxpool.Pool
	StationID string
	Namespace string
	Scheduler *scheduler.Service
	Scope     func(context.Context, string) (AppScope, bool, error)
	// Installation validates a Helm scope against Core's durable installation.
	Installation func(context.Context, AppScope) (bool, error)
	// PinLeasedGPUApps lists apps whose inference pods are pinned to the card
	// the :5056 lease granted. Without pinning the device plugin may place the
	// pod on the other (time-sliced) card; if that card is busy the rebind is
	// rejected and the session fails.
	PinLeasedGPUApps map[string]bool
}

// ParseAppSet accepts comma-separated app IDs and appID/deployment entries.
func ParseAppSet(raw string) map[string]bool {
	out := map[string]bool{}
	for _, id := range strings.Split(raw, ",") {
		if id = strings.TrimSpace(id); id != "" {
			out[id] = true
		}
	}
	return out
}

// A workload-only registration must never pin siblings during an app-wide warm.
func (b *KubernetesBackend) pinEnabled(s AppScope) bool {
	names := deploymentNames(s)
	return b.PinLeasedGPUApps[s.AppID] ||
		(len(names) == 1 && b.PinLeasedGPUApps[s.AppID+"/"+names[0]])
}

// PinInferenceGPU writes the leased card into the GPU containers of an
// opted-in app before warm scales it up. It only touches single-card leases
// and is a no-op when the template already targets that card.
func (b *KubernetesBackend) PinInferenceGPU(ctx context.Context, s AppScope, leaseID string) error {
	if !b.pinEnabled(s) || b.Scheduler == nil {
		return nil
	}
	d, err := b.Scheduler.GetLease(ctx, scheduler.CallerIdentity{AppID: s.AppID, Kind: scheduler.CallerConsumer}, leaseID)
	if err != nil {
		return err
	}
	if d.HolderAppID != s.AppID || len(d.GPUUUIDs) != 1 || strings.TrimSpace(d.GPUUUIDs[0]) == "" {
		return nil
	}
	gpu := strings.TrimSpace(d.GPUUUIDs[0])
	for _, name := range deploymentNames(s) {
		dep, err := b.deployment(ctx, s, name)
		if err != nil {
			return err
		}
		if !pinGPUEnv(&dep.Spec.Template.Spec, gpu) {
			continue
		}
		if _, err = b.Client.AppsV1().Deployments(s.Namespace).Update(ctx, dep, metav1.UpdateOptions{}); err != nil {
			return err
		}
	}
	return nil
}

// pinGPUEnv sets NVIDIA_VISIBLE_DEVICES and LEASED_GPU_UUID on every container
// that requests exactly one GPU. It reports whether the spec changed.
func pinGPUEnv(spec *corev1.PodSpec, gpu string) bool {
	changed := false
	for i := range spec.Containers {
		c := &spec.Containers[i]
		q, ok := c.Resources.Limits["nvidia.com/gpu"]
		if !ok || q.Value() != 1 {
			continue
		}
		for _, name := range []string{"NVIDIA_VISIBLE_DEVICES", "LEASED_GPU_UUID"} {
			found := false
			for j := range c.Env {
				if c.Env[j].Name != name {
					continue
				}
				found = true
				if c.Env[j].Value != gpu || c.Env[j].ValueFrom != nil {
					c.Env[j].Value, c.Env[j].ValueFrom = gpu, nil
					changed = true
				}
			}
			if !found {
				c.Env = append(c.Env, corev1.EnvVar{Name: name, Value: gpu})
				changed = true
			}
		}
	}
	return changed
}

func (b *KubernetesBackend) installed(ctx context.Context, s AppScope) (bool, error) {
	if b.Installation != nil {
		return b.Installation(ctx, s)
	}
	if b.Pool == nil {
		return false, errors.New("Core installation store unavailable")
	}
	var ok bool
	err := b.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM station.app_installations WHERE station_id=$1 AND app_id=$2 AND installation_id::text=$3 AND state='installed')`, b.StationID, s.AppID, s.InstallationID).Scan(&ok)
	return ok, err
}
func (b *KubernetesBackend) LookupScope(ctx context.Context, appID string) (AppScope, bool, error) {
	if b.Scope == nil {
		return AppScope{}, false, errors.New("operator scope unavailable")
	}
	s, ok, err := b.Scope(ctx, appID)
	if err != nil || !ok {
		return s, false, err
	}
	if s.AppID != appID || s.Namespace != b.Namespace {
		return s, false, ErrOutOfScope
	}
	ok, err = b.installed(ctx, s)
	return s, ok, err
}
func (b *KubernetesBackend) Authenticate(ctx context.Context, token string) (Caller, error) {
	if b.Client == nil {
		return Caller{}, ErrUnauthenticated
	}
	review, err := b.Client.AuthenticationV1().TokenReviews().Create(ctx, &authv1.TokenReview{Spec: authv1.TokenReviewSpec{Token: token, Audiences: []string{TokenAudience}}}, metav1.CreateOptions{})
	if err != nil || !review.Status.Authenticated || !slices.Contains(review.Status.Audiences, TokenAudience) {
		return Caller{}, ErrUnauthenticated
	}
	parts := strings.Split(review.Status.User.Username, ":")
	if len(parts) != 4 || parts[0] != "system" || parts[1] != "serviceaccount" || parts[2] != b.Namespace || parts[3] == "default" {
		return Caller{}, ErrUnauthenticated
	}
	ds, err := b.Client.AppsV1().Deployments(parts[2]).List(ctx, metav1.ListOptions{LabelSelector: "verdantflare.ai/appcenter-service=true"})
	if err != nil {
		return Caller{}, err
	}
	var caller Caller
	for _, d := range ds.Items {
		if d.Spec.Template.Spec.ServiceAccountName != parts[3] {
			continue
		}
		appID := d.Annotations[scopeLabel]
		if appID == "" {
			continue
		}
		s, ok, err := b.LookupScope(ctx, appID)
		if err != nil {
			return Caller{}, err
		}
		if !ok || s.ControlDeployment != d.Name || s.ServiceAccount != parts[3] || s.InstallationID != d.Annotations[installationAnnotation] {
			continue
		}
		if caller.AppID != "" {
			return Caller{}, ErrUnauthenticated
		}
		caller = Caller{Namespace: parts[2], ServiceAccount: parts[3], AppID: appID}
	}
	if caller.AppID == "" {
		return Caller{}, ErrUnauthenticated
	}
	return caller, nil
}

// AuthenticateServiceAccount lets the :5056 GPU scheduler reuse the operator
// TokenReview + installed ServiceAccount -> app_id identity chain.
func (b *KubernetesBackend) AuthenticateServiceAccount(ctx context.Context, token string) (string, error) {
	c, err := b.Authenticate(ctx, token)
	if err != nil {
		return "", err
	}
	return c.AppID, nil
}

var _ scheduler.ServiceAccountAuthenticator = (*KubernetesBackend)(nil)

func (b *KubernetesBackend) IsAppStopped(ctx context.Context, appID string) (bool, error) {
	gate := &scheduler.DBDesiredStateChecker{Pool: b.Pool, StationID: b.StationID}
	state, known, err := gate.CheckDesiredState(ctx, appID)
	return !known || state != "running", err
}
func (b *KubernetesBackend) HasValidLease(ctx context.Context, appID, id string) (bool, error) {
	if b.Scheduler == nil || id == "" {
		return false, nil
	}
	d, err := b.Scheduler.GetLease(ctx, scheduler.CallerIdentity{AppID: appID, Kind: scheduler.CallerConsumer}, id)
	expiry, e := time.Parse(time.RFC3339Nano, d.ExpiresAt)
	return err == nil && e == nil && d.HolderAppID == appID && (d.State == "leased" || d.State == "running") && expiry.After(time.Now()), err
}
func deploymentNames(s AppScope) []string {
	if len(s.InferenceDeployments) > 0 {
		return s.InferenceDeployments
	}
	if s.InferenceDeployment != "" {
		return []string{s.InferenceDeployment}
	}
	return nil
}
func controlAndInferenceNames(s AppScope) []string {
	if s.ControlDeployment != "" {
		return append([]string{s.ControlDeployment}, deploymentNames(s)...)
	}
	return deploymentNames(s)
}
func (b *KubernetesBackend) deployment(ctx context.Context, s AppScope, name string) (*appsv1.Deployment, error) {
	d, err := b.Client.AppsV1().Deployments(s.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if d.Annotations[scopeLabel] != s.AppID || d.Annotations[installationAnnotation] != s.InstallationID || d.Annotations["station.verdantflare.com/station-id"] != b.StationID {
		return nil, ErrOutOfScope
	}
	return d, nil
}
func (b *KubernetesBackend) GetStatus(ctx context.Context, s AppScope) (StatusSnapshot, error) {
	names := deploymentNames(s)
	primary := s.InferenceDeployment
	if primary == "" && len(names) > 0 {
		primary = names[0]
	}
	out := StatusSnapshot{AppID: s.AppID, Deployment: primary}
	for _, name := range names {
		d, err := b.deployment(ctx, s, name)
		if err != nil {
			return out, err
		}
		if d.Spec.Replicas != nil {
			out.DesiredReplicas += *d.Spec.Replicas
		}
		out.ReadyReplicas += d.Status.ReadyReplicas
	}
	return out, nil
}

// Verify the controller chain rather than trusting Pod labels shared by tenants.
func (b *KubernetesBackend) pods(ctx context.Context, s AppScope) ([]corev1.Pod, error) {
	var out []corev1.Pod
	for _, name := range controlAndInferenceNames(s) {
		d, err := b.deployment(ctx, s, name)
		if err != nil {
			return nil, err
		}
		if d.Spec.Selector == nil {
			return nil, ErrOutOfScope
		}
		sel, err := metav1.LabelSelectorAsSelector(d.Spec.Selector)
		if err != nil {
			return nil, err
		}
		sets, err := b.Client.AppsV1().ReplicaSets(s.Namespace).List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
		if err != nil {
			return nil, err
		}
		owners := map[string]bool{}
		for _, rs := range sets.Items {
			for _, o := range rs.OwnerReferences {
				if o.Kind == "Deployment" && o.UID == d.UID && o.Controller != nil && *o.Controller {
					owners[string(rs.UID)] = true
				}
			}
		}
		pods, err := b.Client.CoreV1().Pods(s.Namespace).List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
		if err != nil {
			return nil, err
		}
		for _, p := range pods.Items {
			for _, o := range p.OwnerReferences {
				if o.Kind == "ReplicaSet" && owners[string(o.UID)] && o.Controller != nil && *o.Controller {
					out = append(out, p)
					break
				}
			}
		}
	}
	jobs, err := b.Client.BatchV1().Jobs(s.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labels.Set{scopeLabel: s.AppID}.String()})
	if err != nil {
		return nil, err
	}
	jobUIDs := map[string]bool{}
	for _, j := range jobs.Items {
		if j.Annotations[installationAnnotation] == s.InstallationID {
			jobUIDs[string(j.UID)] = true
		}
	}
	if len(jobUIDs) > 0 {
		pods, err := b.Client.CoreV1().Pods(s.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, err
		}
		for _, p := range pods.Items {
			for _, o := range p.OwnerReferences {
				if o.Kind == "Job" && jobUIDs[string(o.UID)] && o.Controller != nil && *o.Controller {
					out = append(out, p)
					break
				}
			}
		}
	}
	return out, nil
}
func (b *KubernetesBackend) ListEvents(ctx context.Context, s AppScope, limit int) ([]K8sEvent, error) {
	pods, err := b.pods(ctx, s)
	if err != nil {
		return nil, err
	}
	uids := map[string]bool{}
	for _, p := range pods {
		uids[string(p.UID)] = true
	}
	for _, n := range controlAndInferenceNames(s) {
		d, e := b.deployment(ctx, s, n)
		if e != nil {
			return nil, e
		}
		uids[string(d.UID)] = true
	}
	events, err := b.Client.CoreV1().Events(s.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := []K8sEvent{}
	for _, e := range events.Items {
		if uids[string(e.InvolvedObject.UID)] {
			out = append(out, K8sEvent{Reason: e.Reason, Message: RedactLogs(e.Message), Type: e.Type, Timestamp: e.LastTimestamp.Format(time.RFC3339)})
		}
	}
	if len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out, nil
}
func (b *KubernetesBackend) GetLogs(ctx context.Context, s AppScope, n int) (string, error) {
	pods, err := b.pods(ctx, s)
	if err != nil {
		return "", err
	}
	var out strings.Builder
	for _, p := range pods {
		for _, c := range p.Spec.Containers {
			size := int64(min(n, MaxLogBytes))
			r, e := b.Client.CoreV1().Pods(s.Namespace).GetLogs(p.Name, &corev1.PodLogOptions{Container: c.Name, LimitBytes: &size}).Stream(ctx)
			if e != nil {
				return "", e
			}
			raw, e := io.ReadAll(io.LimitReader(r, size))
			r.Close()
			if e != nil {
				return "", e
			}
			out.Write(raw)
			if out.Len() >= n {
				return RedactLogs(out.String()), nil
			}
		}
	}
	return RedactLogs(out.String()), nil
}
func jobSummary(j batchv1.Job) JobSummary {
	status := "active"
	if j.Status.Succeeded > 0 {
		status = "succeeded"
	} else if j.Status.Failed > 0 && j.Status.Active == 0 {
		status = "failed"
	}
	return JobSummary{Name: j.Name, Status: status, OwnerAppID: j.Labels[scopeLabel]}
}
func (b *KubernetesBackend) ListJobs(ctx context.Context, s AppScope, limit int) ([]JobSummary, error) {
	jobs, err := b.Client.BatchV1().Jobs(s.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labels.Set{scopeLabel: s.AppID}.String()})
	if err != nil {
		return nil, err
	}
	out := []JobSummary{}
	for _, j := range jobs.Items {
		if j.Annotations[installationAnnotation] == s.InstallationID {
			out = append(out, jobSummary(j))
		}
	}
	// Never truncate active jobs before concurrency and ownership checks.
	return out, nil
}
func (b *KubernetesBackend) ScaleInference(ctx context.Context, s AppScope, n int32) error {
	for _, name := range deploymentNames(s) {
		d, err := b.deployment(ctx, s, name)
		if err != nil {
			return err
		}
		scale, err := b.Client.AppsV1().Deployments(s.Namespace).GetScale(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if scale.UID != d.UID {
			return ErrOutOfScope
		}
		scale.Spec.Replicas = n
		if _, err = b.Client.AppsV1().Deployments(s.Namespace).UpdateScale(ctx, name, scale, metav1.UpdateOptions{}); err != nil {
			return err
		}
	}
	return nil
}
func (b *KubernetesBackend) ReclaimAndScaleZero(ctx context.Context, s AppScope, id string) (ReclaimResult, error) {
	out := ReclaimResult{AppID: s.AppID}
	if err := b.ScaleInference(ctx, s, 0); err != nil {
		return out, err
	}
	out.ScaledToZero = true
	pods, err := b.pods(ctx, s)
	if err != nil {
		return out, err
	}
	for _, p := range pods {
		if p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
			// The control plane stays live; only inference pods prevent settlement.
			for _, n := range deploymentNames(s) {
				d, e := b.deployment(ctx, s, n)
				if e != nil {
					return out, e
				}
				selector, e := metav1.LabelSelectorAsSelector(d.Spec.Selector)
				if e != nil {
					return out, e
				}
				if selector.Matches(labels.Set(p.Labels)) {
					return out, nil
				}
			}
		}
	}
	out.WorkerSettled = true
	jobs, err := b.ListJobs(ctx, s, 0)
	if err != nil {
		return out, err
	}
	for _, j := range jobs {
		if j.Status == "active" {
			out.WorkerSettled = false
			return out, nil
		}
	}
	if id != "" {
		if b.Scheduler == nil {
			return out, ErrLeaseRequired
		}
		caller := scheduler.CallerIdentity{AppID: s.AppID, Kind: scheduler.CallerConsumer}
		lease, e := b.Scheduler.GetLease(ctx, caller, id)
		if e != nil {
			return out, e
		}
		_, e = b.Scheduler.Release(ctx, caller, id, scheduler.ReleaseRequest{IdempotencyKey: "operator-reclaim-" + id, FencingToken: lease.FencingToken, ExpectedVersion: lease.Version, WorkerSettled: true, PodUID: lease.PodUID, ContainerID: lease.ContainerID, BootID: lease.BootID})
		if e != nil {
			return out, e
		}
	}
	return out, nil
}
func (b *KubernetesBackend) CreateJob(ctx context.Context, s AppScope, name string, t JobTemplate, env map[string]string) (JobSummary, error) {
	m := t.Manifest
	if m.Image == "" {
		return JobSummary{}, ErrTemplateParamInvalid
	}
	no := false
	yes := true
	user := int64(1000)
	zero := int32(0)
	c := corev1.Container{Name: "worker", Image: m.Image, ImagePullPolicy: corev1.PullAlways, SecurityContext: &corev1.SecurityContext{AllowPrivilegeEscalation: &no, RunAsNonRoot: &yes, RunAsUser: &user, Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}}}
	if m.RequiresGPU {
		c.Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
	}
	for k, v := range env {
		c.Env = append(c.Env, corev1.EnvVar{Name: k, Value: v})
	}
	j := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: s.Namespace, Labels: map[string]string{scopeLabel: s.AppID}, Annotations: map[string]string{installationAnnotation: s.InstallationID}}, Spec: batchv1.JobSpec{BackoffLimit: &zero, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, AutomountServiceAccountToken: &no, Containers: []corev1.Container{c}}}}}
	if m.ModelsReadOnlyMount != "" {
		// Reuse only the exact read-only model PVC already registered in this
		// application's Chart; callers cannot select mounts or claims.
		found := false
		for _, name := range controlAndInferenceNames(s) {
			d, e := b.deployment(ctx, s, name)
			if e != nil {
				return JobSummary{}, e
			}
			for _, container := range d.Spec.Template.Spec.Containers {
				for _, mount := range container.VolumeMounts {
					if mount.MountPath != m.ModelsReadOnlyMount || !mount.ReadOnly {
						continue
					}
					for _, v := range d.Spec.Template.Spec.Volumes {
						if v.Name == mount.Name && v.PersistentVolumeClaim != nil {
							if found {
								continue
							}
							v.PersistentVolumeClaim.ReadOnly = true
							j.Spec.Template.Spec.Volumes = []corev1.Volume{v}
							j.Spec.Template.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{mount}
							found = true
						}
					}
				}
			}
		}
		if !found {
			return JobSummary{}, errors.New("model mount has no registered read-only PVC")
		}
	}
	deadline := m.ActiveDeadlineSeconds
	if deadline <= 0 {
		deadline = 600
	}
	ttl := clampJobTTLSeconds(m.TTLSecondsAfterFinished)
	j.Spec.ActiveDeadlineSeconds = &deadline
	j.Spec.TTLSecondsAfterFinished = &ttl
	created, err := b.Client.BatchV1().Jobs(s.Namespace).Create(ctx, j, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		old, e := b.Client.BatchV1().Jobs(s.Namespace).Get(ctx, name, metav1.GetOptions{})
		if e != nil {
			return JobSummary{}, e
		}
		if old.Labels[scopeLabel] != s.AppID || old.Annotations[installationAnnotation] != s.InstallationID {
			return JobSummary{}, ErrOutOfScope
		}
		return jobSummary(*old), ErrAlreadyExists
	}
	if err != nil {
		return JobSummary{}, err
	}
	return jobSummary(*created), nil
}
func (b *KubernetesBackend) DeleteJob(ctx context.Context, s AppScope, name string) error {
	j, err := b.Client.BatchV1().Jobs(s.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if j.Labels[scopeLabel] != s.AppID || j.Annotations[installationAnnotation] != s.InstallationID {
		return ErrOutOfScope
	}
	policy := metav1.DeletePropagationForeground
	return b.Client.BatchV1().Jobs(s.Namespace).Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &policy, Preconditions: &metav1.Preconditions{UID: &j.UID}})
}

const (
	DefaultJobTTLSecondsAfterFinished int32 = 300
	MinJobTTLSecondsAfterFinished     int32 = 60
	MaxJobTTLSecondsAfterFinished     int32 = 3600
)

func clampJobTTLSeconds(ttl int32) int32 {
	if ttl <= 0 {
		return DefaultJobTTLSecondsAfterFinished
	}
	if ttl < MinJobTTLSecondsAfterFinished {
		return MinJobTTLSecondsAfterFinished
	}
	if ttl > MaxJobTTLSecondsAfterFinished {
		return MaxJobTTLSecondsAfterFinished
	}
	return ttl
}
