package executor

import (
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

func TestVerifiedImagePinOnInstalledTarget(t *testing.T) {
	const repo = "registry.example:5000/apps"
	const tag = "speech-mcp-server-v0.2.29"
	const old = repo + ":speech-mcp-server-v0.2.28"
	digest := "sha256:" + strings.Repeat("a", 64)
	want := repo + ":" + tag + "@" + digest
	values := map[string]any{"repository": repo, "tag": tag, "digest": digest}
	d := &appsv1.Deployment{}
	d.Namespace, d.Name = "apps", "speech"
	d.Spec.Template.Spec.Containers = []corev1.Container{{Name: "main", Image: old}, {Name: "sidecar", Image: "example/helper:v1.0.0"}}
	d.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "init", Image: old}}
	next := d.DeepCopy()
	next.Spec.Template.Spec.Containers[0].Image = want
	next.Spec.Template.Spec.InitContainers[0].Image = want
	next.Spec.Template.Spec.Containers[0].Args = []string{"chart-only"}
	for _, from := range []string{old, old + "@sha256:" + strings.Repeat("c", 64), want} {
		base := d.DeepCopy()
		base.Spec.Template.Spec.Containers[0].Image = from
		if !applyVerifiedImagePin(base, next, values) || !sameImages(base, next) || len(base.Spec.Template.Spec.Containers[0].Args) != 0 {
			t.Fatal("pinned workload or installed settings changed")
		}
	}
	for name, change := range map[string]func(*appsv1.Deployment){
		"namespace": func(x *appsv1.Deployment) { x.Namespace = "other" },
		"name":      func(x *appsv1.Deployment) { x.Name = "other" },
		"wrong digest": func(x *appsv1.Deployment) {
			x.Spec.Template.Spec.InitContainers[0].Image = repo + ":" + tag + "@sha256:" + strings.Repeat("b", 64)
		},
		"sidecar":          func(x *appsv1.Deployment) { x.Spec.Template.Spec.Containers[1].Image = "example/helper:v1.0.1" },
		"missing init":     func(x *appsv1.Deployment) { x.Spec.Template.Spec.InitContainers = nil },
		"duplicate":        func(x *appsv1.Deployment) { x.Spec.Template.Spec.Containers[1].Name = "main" },
		"only init pinned": func(x *appsv1.Deployment) { x.Spec.Template.Spec.Containers[0].Image = old },
	} {
		t.Run(name, func(t *testing.T) {
			base, altered := d.DeepCopy(), next.DeepCopy()
			change(altered)
			if applyVerifiedImagePin(base, altered, values) || !reflect.DeepEqual(base, d) {
				t.Fatal("unexpected target modification")
			}
		})
	}
	foreign := d.DeepCopy()
	foreign.Spec.Template.Spec.Containers[0].Image = repo + ":other-v0.2.28"
	if applyVerifiedImagePin(foreign, next, values) {
		t.Fatal("changed repository family")
	}
}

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

func TestVerifiedImagePinAddsOnlySharedAppImage(t *testing.T) {
	const repo = "registry.example/app"
	const tag = "sample-v0.1.8"
	digest := "sha256:" + strings.Repeat("a", 64)
	want := repo + ":" + tag + "@" + digest
	values := map[string]any{"repository": repo, "tag": tag, "digest": digest}
	d := &appsv1.Deployment{}
	d.Spec.Template.Spec.Containers = []corev1.Container{{Name: "gateway", Image: repo + ":sample-v0.1.7@sha256:" + strings.Repeat("b", 64)}}
	next := d.DeepCopy()
	next.Spec.Template.Spec.Containers = []corev1.Container{{Name: "gateway", Image: want}, {Name: "browser", Image: want}}
	next.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "prepare", Image: want}}
	base := d.DeepCopy()
	if !applyVerifiedImagePin(base, next, values) || !sameImages(base, next) || !ociChartUpgradeImagesAllowedWithMigrations(d, next, nil) || ociChartUpgradeImagesAllowed(d, next) {
		t.Fatal("verified upgrade failed or unverified upgrade accepted")
	}
	for _, other := range []string{want + "f", repo + ":" + tag + "@sha256:" + strings.Repeat("c", 64), "example/app:v1.0.0@" + digest} {
		for _, init := range []bool{true, false} {
			altered := next.DeepCopy()
			if init {
				altered.Spec.Template.Spec.InitContainers[0].Image = other
			} else {
				altered.Spec.Template.Spec.Containers[1].Image = other
			}
			base = d.DeepCopy()
			if applyVerifiedImagePin(base, altered, values) || !reflect.DeepEqual(base, d) || ociChartUpgradeImagesAllowedWithMigrations(d, altered, nil) {
				t.Fatal("foreign image accepted or installed template changed")
			}
		}
	}
	dup := next.DeepCopy()
	dup.Spec.Template.Spec.InitContainers[0].Name = "browser"
	if applyVerifiedImagePin(d.DeepCopy(), dup, values) || ociChartUpgradeImagesAllowedWithMigrations(d, dup, nil) {
		t.Fatal("duplicate name accepted")
	}
}
