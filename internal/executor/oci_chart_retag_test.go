package executor

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

func TestRetagTargetImagesFollowsInitContainersReusingAppImage(t *testing.T) {
	d := &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
		Containers: []corev1.Container{{Name: "gateway", Image: "registry.example/wod/verdantflare-app:apimart-channel-v0.1.3"}},
		InitContainers: []corev1.Container{
			{Name: "init-state-dir", Image: "registry.example/wod/verdantflare-app:apimart-channel-v0.1.3"},
			{Name: "wait", Image: "registry.example/library/busybox:1.36"},
		},
	}}}}
	retagTargetImages(d, "apimart-channel-v0.1.4")
	if got := d.Spec.Template.Spec.Containers[0].Image; got != "registry.example/wod/verdantflare-app:apimart-channel-v0.1.4" {
		t.Fatalf("application image not retagged: %s", got)
	}
	if got := d.Spec.Template.Spec.InitContainers[0].Image; got != "registry.example/wod/verdantflare-app:apimart-channel-v0.1.4" {
		t.Fatalf("init container reusing the application image must follow the Chart tag: %s", got)
	}
	if got := d.Spec.Template.Spec.InitContainers[1].Image; got != "registry.example/library/busybox:1.36" {
		t.Fatalf("unrelated init image must keep its fixed reference: %s", got)
	}
}
