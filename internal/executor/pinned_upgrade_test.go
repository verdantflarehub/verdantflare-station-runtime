package executor

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"strings"
	"testing"
)

func TestPinnedImageUpgrade(t *testing.T) {
	const old = "registry.example:5000/apps:video-mcp-server-v0.18.29"
	const next = "registry.example:5000/apps:video-mcp-server-v0.18.32"
	pin := "@sha256:" + strings.Repeat("a", 64)
	other := "@sha256:" + strings.Repeat("b", 64)
	for _, c := range []struct {
		name, from, to string
		want           bool
	}{
		{"first-pin", old, next + pin, true},
		{"both-pinned", old + other, next + pin, true},
		{"unchanged", old + pin, old + pin, true},
		{"same-version-repin", old + pin, old + other, false},
		{"same-version-tag", old, old + pin, false},
		{"drop-digest", old + pin, next, false},
		{"downgrade", next + pin, old + other, false},
		{"other-family", old, "registry.example:5000/apps:image-mcp-server-v0.18.32" + pin, false},
		{"short", old, next + pin[:12], false},
		{"uppercase", old, next + strings.ToUpper(pin), false},
		{"multiple", old, next + pin + other, false},
		{"malformed-base", old + "@invalid", next + pin, false},
		{"missing-version", old, "registry.example:5000/apps" + pin, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			live := &appsv1.Deployment{}
			live.Spec.Template.Spec.Containers = []corev1.Container{{Name: "api", Image: c.from}}
			target := live.DeepCopy()
			target.Spec.Template.Spec.Containers[0].Image = c.to
			if ociChartUpgradeImagesAllowedWithMigrations(live, target, nil) != c.want {
				t.Fatal("wrong upgrade decision")
			}
			if target.Spec.Template.Spec.Containers[0].Image != c.to || live.Spec.Template.Spec.Containers[0].Image != c.from {
				t.Fatal("image reference mutated")
			}
			if c.from != c.to && (upgradeImagesAllowed(live, target) || ociChartUpgradeImagesAllowed(live, target)) {
				t.Fatal("non-upgrade policy changed")
			}
		})
	}
}
