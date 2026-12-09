package executor

import (
	"errors"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

const appCenterServiceLabel = "verdantflare.ai/appcenter-service"

func isSubordinateAppCenterDeployment(d *appsv1.Deployment) bool {
	if d == nil {
		return false
	}
	if d.Labels[appCenterServiceLabel] == "false" {
		return true
	}
	return d.Labels[appCenterServiceLabel] != "true" && d.Annotations[appCenterServiceLabel] == "false"
}

// A legacy single Deployment needs no role label; multi-workload Charts must
// explicitly identify one control plane and every subordinate workload.
func chartPrimary(ds []*appsv1.Deployment) (*appsv1.Deployment, error) {
	if len(ds) == 0 {
		return nil, errors.New("Chart does not render a Deployment")
	}
	seen := map[string]bool{}
	var primary *appsv1.Deployment
	for _, d := range ds {
		if seen[d.Name] {
			return nil, errors.New("duplicate Chart Deployment")
		}
		seen[d.Name] = true
		if len(ds) == 1 {
			return d, nil
		}
		switch d.Labels[appCenterServiceLabel] {
		case "true":
			if primary != nil {
				return nil, errors.New("multiple control Deployments")
			}
			primary = d
		case "false":
		default:
			return nil, errors.New("ambiguous multi-Deployment Chart")
		}
	}
	if primary == nil {
		return nil, errors.New("missing control Deployment")
	}
	return primary, nil
}

func checkOperatorDeployment(d *appsv1.Deployment) error {
	p := d.Spec.Template.Spec
	if p.HostNetwork || p.HostPID || p.HostIPC {
		return errors.New("operator host namespaces forbidden")
	}
	for _, v := range p.Volumes {
		if v.HostPath != nil {
			return errors.New("operator hostPath forbidden")
		}
	}
	for _, c := range append(append([]corev1.Container{}, p.Containers...), p.InitContainers...) {
		if !imagePattern.MatchString(c.Image) {
			return errors.New("invalid operator image")
		}
		if s := c.SecurityContext; s != nil {
			if s.Privileged != nil && *s.Privileged || s.AllowPrivilegeEscalation != nil && *s.AllowPrivilegeEscalation {
				return errors.New("operator privilege escalation forbidden")
			}
			if s.Capabilities != nil && len(s.Capabilities.Add) > 0 {
				return errors.New("operator added capabilities forbidden")
			}
		}
	}
	if len(p.Containers) == 0 {
		return errors.New("operator Deployment has no containers")
	}
	return nil
}
