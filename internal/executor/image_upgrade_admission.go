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
	"path"
	"reflect"
	"strings"

	"github.com/google/uuid"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/strictjson"
	"helm.sh/helm/v3/pkg/release"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

const imageUpgradeDrainTokenEnv = "STATION_IMAGE_UPGRADE_DRAIN_TOKEN"
const imageUpgradeAdmissionProtocol = 2

var (
	errImageDrainClosed           = fmt.Errorf("%w: Image drain expired or released", errOCIInstallationBusy)
	errImageUpgradeDraining       = errors.New("image tasks are draining")
	errImageUpgradeAdmissionRetry = errors.New("Image upgrade admission must be read back on the original operation")
)

func imageUpgradeAdmission(ctx context.Context, namespace, operation, action string, probe channelActivityProbe) error {
	id, idErr := uuid.Parse(operation)
	if idErr != nil || id.String() != operation || !validName(namespace) {
		return fmt.Errorf("%w: invalid Image upgrade identity", errOCIActivityUnavailable)
	}
	token := probe.Getenv(imageUpgradeDrainTokenEnv)
	if !validManagementToken(token) {
		return fmt.Errorf("%w: Image upgrade token is not configured", errOCIActivityUnavailable)
	}
	payload, _ := json.Marshal(map[string]any{"schema_version": imageUpgradeAdmissionProtocol, "operation_id": operation, "action": action})
	endpoint := "http://image-mcp-server." + namespace + ".svc.cluster.local:8000/internal/upgrade-drain"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("%w: invalid Image upgrade request", errOCIActivityUnavailable)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := probe.Do(req)
	if err != nil {
		return fmt.Errorf("%w: Image upgrade admission is unreachable", errImageUpgradeAdmissionRetry)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 {
		return fmt.Errorf("%w: Image upgrade admission returned HTTP %d", errImageUpgradeAdmissionRetry, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: Image upgrade admission returned HTTP %d", errOCIActivityUnavailable, resp.StatusCode)
	}
	const limit = 4096
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return fmt.Errorf("%w: Image upgrade admission response is unreadable", errImageUpgradeAdmissionRetry)
	}
	checked, err := strictjson.ReadValue(bytes.NewReader(body), limit)
	var state struct {
		Schema    int    `json:"schema_version"`
		Operation string `json:"operation_id"`
		Phase     string `json:"phase"`
		Queued    *int   `json:"queued"`
		Running   *int   `json:"running"`
	}
	if err != nil || json.Unmarshal(checked, &state) != nil || state.Operation != operation {
		return fmt.Errorf("%w: invalid Image upgrade admission response", errImageUpgradeAdmissionRetry)
	}
	if state.Schema != imageUpgradeAdmissionProtocol {
		return fmt.Errorf("%w: unsupported Image upgrade admission protocol %d", errOCIActivityUnavailable, state.Schema)
	}
	if action == "release" && state.Phase == "open" {
		return nil
	}
	if state.Phase == "expired" || state.Phase == "released" {
		return errImageDrainClosed
	}
	if state.Phase == "conflict" {
		return fmt.Errorf("%w: Image upgrade admission %s", errOCIInstallationBusy, state.Phase)
	}
	if action == "drain" && state.Queued != nil && state.Running != nil && *state.Queued >= 0 && *state.Running >= 0 {
		if state.Phase == "held" && *state.Queued == 0 && *state.Running == 0 {
			return nil
		}
		if state.Phase == "draining" && (*state.Queued > 0 || *state.Running > 0) {
			return errImageUpgradeDraining
		}
	}
	return fmt.Errorf("%w: Image upgrade admission did not confirm %s", errImageUpgradeAdmissionRetry, action)
}

type imageTaskStoreBinding struct {
	root  string
	claim string
	mount corev1.VolumeMount
}

type imageUpgradeBinding struct {
	operation string
	store     imageTaskStoreBinding
	claimUID  string
	volume    string
}

func (k *Kubernetes) imageUpgradeBinding(ctx context.Context, d *appsv1.Deployment, operation string, stopped ...bool) (*imageUpgradeBinding, error) {
	if d.Spec.Replicas != nil && *d.Spec.Replicas != 1 && !(len(stopped) > 0 && stopped[0] && *d.Spec.Replicas == 0) {
		return nil, errors.New("Image task admission requires exactly one replica")
	}
	store, err := imageTaskStore(d, true)
	if err != nil {
		return nil, err
	}
	service, err := k.Client.CoreV1().Services(d.Namespace).Get(ctx, "image-mcp-server", metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if !imageDrainService(&service.Spec, d) {
		return nil, errors.New("Image admission service is not bound to the Image workload")
	}
	claim, err := k.Client.CoreV1().PersistentVolumeClaims(d.Namespace).Get(ctx, store.claim, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if claim.UID == "" || claim.DeletionTimestamp != nil || claim.Status.Phase != corev1.ClaimBound || claim.Spec.VolumeName == "" {
		return nil, errors.New("Image task store PVC is not bound")
	}
	return &imageUpgradeBinding{operation: operation, store: store, claimUID: string(claim.UID), volume: claim.Spec.VolumeName}, nil
}

func (b *imageUpgradeBinding) helmValues() map[string]interface{} {
	return map[string]interface{}{"operation": b.operation, "claimUID": b.claimUID, "volume": b.volume}
}

func imageUpgradeHelmValues(current *release.Release) map[string]interface{} {
	station, _ := current.Config["station"].(map[string]interface{})
	binding, _ := station["imageUpgradeAdmission"].(map[string]interface{})
	return binding
}

func (h *HelmLifecycle) FinishImageUpgrade(ctx context.Context, t Target, station, org string) error {
	cfg, err := h.configuration(t.Deployment.Namespace)
	if err != nil {
		return err
	}
	current, err := cfg.Releases.Last(t.AppID)
	if err != nil {
		return err
	}
	if err := requireDeployedRelease(current, t.Deployment.Namespace); err != nil {
		return err
	}
	if !releaseBoundToInstallation(current, t, station, org) || releasePackageDigest(current) != t.OCIChart.PackageDigest {
		return errors.New("Image upgrade release binding changed")
	}
	binding := imageUpgradeHelmValues(current)
	if binding["operation"] != t.ImageUpgrade.operation {
		// The already-installed target caused a no-op for this Operation.
		return nil
	}
	if !reflect.DeepEqual(binding, t.ImageUpgrade.helmValues()) {
		return errors.New("Image upgrade task volume changed before its admission gate could be released")
	}
	return closeImageAdmission(ctx, t.Deployment.Namespace, t.ImageUpgrade.operation, t, defaultChannelActivityProbe())
}

// Protocol 2 only releases a held gate. Replaying drain on the same operation
// confirms expiry or advances an idle gate to held so it can be released.
// A conflicting owner or an ambiguous response must never count as success.
func closeImageAdmission(ctx context.Context, ns, operation string, t Target, probe channelActivityProbe) error {
	release := func() error { return imageUpgradeAdmission(ctx, ns, operation, "release", probe) }
	err := release()
	if t.update == nil || !errors.Is(err, errOCIInstallationBusy) {
		return finishImageAdmission(err, t, operation)
	}
	if errors.Is(err, errImageDrainClosed) {
		return nil
	}
	err = imageUpgradeAdmission(ctx, ns, operation, "drain", probe)
	if errors.Is(err, errImageDrainClosed) {
		return nil
	}
	if err != nil {
		return err
	}
	return release()
}

// finishImageAdmission maps the release result. A force upgrade drains once
// without waiting, so its admission may never reach held; Image MCP then
// answers conflict or expired, and the time-limited drain reopens admission on
// its own. Only transport failures are retried for a force upgrade.
func finishImageAdmission(err error, t Target, operation string) error {
	if err != nil && t.ForceUpgrade && errors.Is(err, errOCIInstallationBusy) {
		slog.Info("force_upgrade_image_release_skipped", "operation_id", operation, "reason", err.Error())
		return nil
	}
	return err
}

func imageTaskStore(d *appsv1.Deployment, requireCredential bool) (imageTaskStoreBinding, error) {
	invalid := errors.New("Image upgrade requires the existing persistent task store and a drain-capable target")
	for _, c := range d.Spec.Template.Spec.Containers {
		if c.Name != "api" {
			continue
		}
		root, configured := "/data/projects", false
		var foundRoot, foundCredential, protocolReady bool
		for _, e := range c.Env {
			switch e.Name {
			case "IMAGE_ARTIFACT_ROOT":
				if foundRoot || e.ValueFrom != nil || !path.IsAbs(e.Value) {
					return imageTaskStoreBinding{}, invalid
				}
				root, foundRoot = path.Clean(e.Value), true
			case "IMAGE_UPGRADE_DRAIN_TOKEN":
				if foundCredential || e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil {
					return imageTaskStoreBinding{}, invalid
				}
				foundCredential = true
				ref := e.ValueFrom.SecretKeyRef
				configured = ref.Name == "image-upgrade-drain-auth" && ref.Key == "token"
			case "IMAGE_UPGRADE_ADMISSION_PROTOCOL":
				if protocolReady || e.ValueFrom != nil || e.Value != "2" {
					return imageTaskStoreBinding{}, invalid
				}
				protocolReady = true
			}
		}
		if requireCredential && (!configured || !protocolReady) {
			return imageTaskStoreBinding{}, invalid
		}
		var mount *corev1.VolumeMount
		for i := range c.VolumeMounts {
			m := &c.VolumeMounts[i]
			if mounted := path.Clean(m.MountPath); mounted == path.Join(root, "tasks.db") || mounted == path.Join(root, "tasks.db-wal") ||
				mounted == path.Join(root, "tasks.db-shm") || mounted == path.Join(root, "image-execution.lock") {
				return imageTaskStoreBinding{}, invalid
			}
			if root == m.MountPath || strings.HasPrefix(root, strings.TrimSuffix(m.MountPath, "/")+"/") {
				if mount == nil || len(m.MountPath) > len(mount.MountPath) {
					mount = m
				}
			}
		}
		if mount == nil || mount.ReadOnly || mount.SubPathExpr != "" {
			return imageTaskStoreBinding{}, invalid
		}
		for _, v := range d.Spec.Template.Spec.Volumes {
			if v.Name == mount.Name && v.PersistentVolumeClaim != nil && !v.PersistentVolumeClaim.ReadOnly && validName(v.PersistentVolumeClaim.ClaimName) {
				return imageTaskStoreBinding{root: root, claim: v.PersistentVolumeClaim.ClaimName, mount: *mount}, nil
			}
		}
	}
	return imageTaskStoreBinding{}, invalid
}

func imageDrainService(svc *corev1.ServiceSpec, d *appsv1.Deployment) bool {
	if svc == nil || svc.Type != corev1.ServiceTypeClusterIP || svc.ClusterIP == corev1.ClusterIPNone || len(svc.Ports) != 1 ||
		svc.Selector["app.kubernetes.io/name"] != "image-mcp-server" {
		return false
	}
	for label, value := range svc.Selector {
		if d.Spec.Template.Labels[label] != value {
			return false
		}
	}
	port := svc.Ports[0]
	if port.Port != 8000 || port.Protocol != corev1.ProtocolTCP {
		return false
	}
	if port.TargetPort == intstr.FromInt32(8000) {
		return true
	}
	for _, container := range d.Spec.Template.Spec.Containers {
		if container.Name == "api" {
			for _, bound := range container.Ports {
				if bound.ContainerPort == 8000 && bound.Name != "" && port.TargetPort == intstr.FromString(bound.Name) {
					return true
				}
			}
		}
	}
	return false
}

func imageChartSpec[T any](manifest, kind, name string) (*T, error) {
	decoder := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(manifest), 4096)
	for {
		var object struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec json.RawMessage `json:"spec"`
		}
		if err := decoder.Decode(&object); err == io.EOF {
			return nil, nil
		} else if err != nil {
			return nil, err
		}
		if object.Kind == kind && object.Metadata.Name == name {
			var spec T
			if err := json.Unmarshal(object.Spec, &spec); err != nil {
				return nil, err
			}
			return &spec, nil
		}
	}
}

func checkImageUpgradeTaskStore(t Target, previous, next string) error {
	old, err := renderedChartDeployment(previous, t.Deployment.Name, t.Deployment.Namespace)
	if err != nil {
		return err
	}
	target, err := renderedChartDeployment(next, t.Deployment.Name, t.Deployment.Namespace)
	if err != nil {
		return err
	}
	if target.Spec.Replicas != nil && *target.Spec.Replicas != 1 && !(t.update != nil && t.update.stopped && *target.Spec.Replicas == 0) {
		return errors.New("Image task admission requires exactly one target replica")
	}
	prior, err := imageTaskStore(old, false)
	if err != nil {
		return err
	}
	wanted, err := imageTaskStore(target, true)
	if err != nil {
		return err
	}
	if t.ImageUpgrade == nil || !reflect.DeepEqual(prior, wanted) || !reflect.DeepEqual(t.ImageUpgrade.store, wanted) {
		return errors.New("Image upgrade changes the persistent task store binding")
	}
	oldClaim, err := imageChartSpec[corev1.PersistentVolumeClaimSpec](previous, "PersistentVolumeClaim", prior.claim)
	if err != nil {
		return err
	}
	newClaim, err := imageChartSpec[corev1.PersistentVolumeClaimSpec](next, "PersistentVolumeClaim", prior.claim)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(oldClaim, newClaim) {
		return errors.New("Image upgrade changes the task store PVC")
	}
	service, err := imageChartSpec[corev1.ServiceSpec](next, "Service", "image-mcp-server")
	if err != nil {
		return err
	}
	if !imageDrainService(service, target) {
		return errors.New("Image upgrade changes the admission service binding")
	}
	return nil
}
