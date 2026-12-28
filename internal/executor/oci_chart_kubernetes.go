package executor

import (
	"context"
	"encoding/hex"
	"errors"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// forceUpgradeFinisher reopens channel admission held by a force upgrade.
type forceUpgradeFinisher interface {
	FinishForceUpgrade(context.Context, Target, string) error
	AbortForceUpgrade(context.Context, Target, string)
}

type upgradeRollbacker interface {
	RollbackUpgrade(context.Context, Target, string, string) error
}

func (k *Kubernetes) stepOCIChart(ctx context.Context, t Target, action, operation, station, org string) (Result, error) {
	if k.Charts == nil {
		return failed("SERVICE_UNAVAILABLE", "Helm execution is unavailable"), nil
	}
	if (t.ForceUpgrade || t.update != nil) && (action != "upgrade" || t.RecoveryBaselineID != "" || t.AdoptExisting) {
		return failed("CONFLICT", errForceUnsupported.Error()+": force mode applies only to managed app upgrades; upgrade was not executed"), nil
	}
	deployments := k.Client.AppsV1().Deployments(t.Deployment.Namespace)
	live, err := deployments.Get(ctx, t.Deployment.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if action != "install" || t.AdoptExisting {
			return failed("NOT_FOUND", "Application workload is absent"), nil
		}
		live = nil
	} else if err != nil {
		return Result{}, err
	}
	if live != nil {
		if t.RecoveryBaselineID == "" && !appCenterWorkloadMatches(t, live, action, operation, station, org) {
			return failed("CONFLICT", "Protected workload identity or ownership changed"), nil
		}
		if action == "install" && !t.AdoptExisting && !sameImages(live, t.Deployment) {
			return failed("CONFLICT", "Existing workload differs from the fixed Chart target"), nil
		}
	}
	if t.RecoveryBaselineID == "" {
		for _, sub := range t.SubordinateDeployments {
			subLive, subErr := deployments.Get(ctx, sub.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(subErr) {
				continue
			}
			if subErr != nil {
				return Result{}, subErr
			}
			if !appCenterSubordinateMatches(t, sub, subLive, action, operation, station, org) {
				return failed("CONFLICT", "Protected subordinate workload identity or ownership changed"), nil
			}
		}
	}
	if err := k.dependencies(ctx, t); err != nil {
		return failed("SERVICE_UNAVAILABLE", err.Error()), nil
	}
	creationOperation := operation
	if t.RecoveryBaselineID == "" && live != nil && live.Annotations[appCenterOperationKey] != "" {
		creationOperation = live.Annotations[appCenterOperationKey]
	}
	if t.AppID == "image-mcp" && action == "upgrade" && t.RecoveryBaselineID == "" {
		t.ImageUpgrade, err = k.imageUpgradeBinding(ctx, live, operation, t.update != nil && t.update.stopped)
		if err != nil {
			return failed("SERVICE_UNAVAILABLE", err.Error()), nil
		}
	}
	if t.update != nil && (live == nil || t.update.stopped != (live.Spec.Replicas != nil && *live.Spec.Replicas == 0)) {
		return failed("CONFLICT", "Upgrade running state changed"), nil
	}
	if t.ForceUpgrade || t.update != nil {
		t.forceOperationID = operation
	}
	changed, err := k.Charts.Ensure(ctx, t, action, creationOperation, station, org)
	if err != nil {
		if ctx.Err() != nil {
			return Result{}, err
		}
		if t.AdoptExisting {
			// The next protected check can resume one Helm-recorded failure of
			// this operation, or reject changed ownership and resource identity.
			return Result{}, err
		}
		if errors.Is(err, errImageUpgradeDraining) || errors.Is(err, errImageUpgradeAdmissionRetry) {
			return Result{"running", "installing", "", ""}, nil
		}
		if result, ok := channelActivityResult(err); ok {
			return result, nil
		}
		return failed("SERVICE_UNAVAILABLE", "Helm execution failed: "+err.Error()), nil
	}
	if changed {
		return Result{"running", "installing", "", ""}, nil
	}
	live, err = deployments.Get(ctx, t.Deployment.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return failed("CONFLICT", "Helm release exists but the bound workload is missing"), nil
	}
	if err != nil {
		return Result{}, err
	}
	if !ownedWorkload(live.Annotations, t, station, org) || live.Annotations[hashKey] != hex.EncodeToString(t.Hash[:]) || !sameImages(live, t.Deployment) {
		return failed("CONFLICT", "Helm workload differs from the fixed application version"), nil
	}
	subordinatesReady := true
	subordinateRolloutFailed := false
	for _, sub := range t.SubordinateDeployments {
		subLive, subErr := deployments.Get(ctx, sub.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(subErr) {
			return failed("CONFLICT", "Helm release exists but a subordinate workload is missing"), nil
		}
		if subErr != nil {
			return Result{}, subErr
		}
		if !ownedWorkload(subLive.Annotations, t, station, org) || subLive.Annotations[hashKey] != hex.EncodeToString(t.Hash[:]) || !sameImages(subLive, sub) {
			return failed("CONFLICT", "Helm subordinate workload differs from the fixed application version"), nil
		}
		for _, c := range subLive.Status.Conditions {
			if (c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse && c.Reason == "ProgressDeadlineExceeded") ||
				(c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue) {
				subordinateRolloutFailed = true
			}
		}
		subDesired := int32(1)
		if subLive.Spec.Replicas != nil {
			subDesired = *subLive.Spec.Replicas
		}
		if subDesired == 0 {
			if subLive.Status.ObservedGeneration < subLive.Generation || subLive.Status.Replicas != 0 {
				subordinatesReady = false
			}
		} else if subLive.Status.ObservedGeneration < subLive.Generation ||
			subLive.Status.Replicas != subDesired ||
			subLive.Status.UpdatedReplicas != subDesired ||
			subLive.Status.ReadyReplicas != subDesired ||
			subLive.Status.AvailableReplicas != subDesired {
			subordinatesReady = false
		}
	}
	for _, wanted := range t.Services {
		svc, err := k.Client.CoreV1().Services(wanted.Namespace).Get(ctx, wanted.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return Result{"running", "installing", "", ""}, nil
		}
		if err != nil {
			return Result{}, err
		}
		if !ownedWorkload(svc.Annotations, t, station, org) {
			return failed("CONFLICT", "Helm Service ownership differs from the installation"), nil
		}
	}
	primaryRolloutFailed := false
	for _, c := range live.Status.Conditions {
		if (c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse && c.Reason == "ProgressDeadlineExceeded") ||
			(c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue) {
			primaryRolloutFailed = true
		}
	}
	if primaryRolloutFailed || subordinateRolloutFailed {
		if t.update != nil && t.ImageUpgrade != nil {
			if finisher, ok := k.Charts.(interface {
				FinishImageUpgrade(context.Context, Target, string, string) error
			}); ok {
				_ = finisher.FinishImageUpgrade(ctx, t, station, org)
			}
		}
		if aborter, ok := k.Charts.(forceUpgradeFinisher); ok && (t.ForceUpgrade || t.update != nil) {
			aborter.AbortForceUpgrade(ctx, t, operation)
		}
		if action == "upgrade" && t.RecoveryBaselineID == "" && !t.AdoptExisting {
			if rb, ok := k.Charts.(upgradeRollbacker); ok {
				if rbErr := rb.RollbackUpgrade(ctx, t, station, org); rbErr != nil {
					if ctx.Err() != nil {
						return Result{}, rbErr
					}
					return failed("SERVICE_UNAVAILABLE", "Chart workload rollout and automatic rollback failed"), nil
				}
			}
		}
		return failed("SERVICE_UNAVAILABLE", "Chart workload rollout failed"), nil
	}
	desired := int32(1)
	if live.Spec.Replicas != nil {
		desired = *live.Spec.Replicas
	}
	if subordinatesReady && desired == 0 && live.Status.ObservedGeneration >= live.Generation && live.Status.Replicas == 0 {
		return Result{"succeeded", "completed", "", ""}, nil
	}
	if subordinatesReady && desired > 0 && live.Status.ObservedGeneration >= live.Generation && live.Status.Replicas == desired && live.Status.UpdatedReplicas == desired && live.Status.ReadyReplicas == desired && live.Status.AvailableReplicas == desired {
		if t.ImageUpgrade != nil {
			finisher, ok := k.Charts.(interface {
				FinishImageUpgrade(context.Context, Target, string, string) error
			})
			if !ok {
				return failed("SERVICE_UNAVAILABLE", "Image upgrade admission release is unavailable"), nil
			}
			if err := finisher.FinishImageUpgrade(ctx, t, station, org); err != nil {
				return Result{"running", "installing", "", ""}, nil
			}
		}
		if t.ForceUpgrade || (t.update != nil && t.ImageUpgrade == nil) {
			finisher, ok := k.Charts.(forceUpgradeFinisher)
			if !ok {
				return failed("SERVICE_UNAVAILABLE", "Force upgrade admission release is unavailable"), nil
			}
			if err := finisher.FinishForceUpgrade(ctx, t, operation); err != nil {
				if h, ok := finisher.(*HelmLifecycle); ok && errors.Is(err, errMidjourneyReleaseUnauthorized) &&
					h.confirmMidjourneyNoHold(ctx, t, station, org, string(live.UID)) {
					forceHolds.Delete(operation)
					return Result{"succeeded", "completed", "", ""}, nil
				}
				return Result{"running", "installing", "", ""}, nil
			}
		}
		return Result{"succeeded", "completed", "", ""}, nil
	}
	return Result{"running", "installing", "", ""}, nil
}

func (k *Kubernetes) stepOCIChartDelete(ctx context.Context, t Target, station, org string) (Result, error) {
	if k.Charts == nil {
		return failed("SERVICE_UNAVAILABLE", "Helm execution is unavailable"), nil
	}
	changed, err := k.Charts.Uninstall(ctx, t, station, org)
	if err != nil {
		if ctx.Err() != nil {
			return Result{}, err
		}
		return failed("SERVICE_UNAVAILABLE", "Helm uninstall failed: "+err.Error()), nil
	}
	if changed {
		return Result{"running", "stopping", "", ""}, nil
	}
	if d, err := k.Client.AppsV1().Deployments(t.Deployment.Namespace).Get(ctx, t.Deployment.Name, metav1.GetOptions{}); err == nil {
		if d.DeletionTimestamp != nil {
			return Result{"running", "stopping", "", ""}, nil
		}
		return failed("CONFLICT", "Helm release is absent but the workload still exists"), nil
	} else if !apierrors.IsNotFound(err) {
		return Result{}, err
	}
	for _, sub := range t.SubordinateDeployments {
		if d, err := k.Client.AppsV1().Deployments(sub.Namespace).Get(ctx, sub.Name, metav1.GetOptions{}); err == nil {
			if d.DeletionTimestamp != nil {
				return Result{"running", "stopping", "", ""}, nil
			}
			return failed("CONFLICT", "Helm release is absent but a subordinate workload still exists"), nil
		} else if !apierrors.IsNotFound(err) {
			return Result{}, err
		}
	}
	for _, wanted := range t.Services {
		if _, err := k.Client.CoreV1().Services(wanted.Namespace).Get(ctx, wanted.Name, metav1.GetOptions{}); err == nil {
			return Result{"running", "stopping", "", ""}, nil
		} else if !apierrors.IsNotFound(err) {
			return Result{}, err
		}
	}
	return Result{"succeeded", "completed", "", ""}, nil
}
