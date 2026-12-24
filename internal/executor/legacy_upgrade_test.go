package executor

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

func TestLegacyDevPrimaryUpgrade(t *testing.T) {
	for _, tc := range []struct{ app, container, from, to string }{
		{"image-mcp", "api", "0.3.9-dev.51409342000", "0.3.10"},
		{"speech-mcp", "speech-mcp-server", "0.2.21-dev.51409322268", "0.2.22"},
	} {
		t.Run(tc.app, func(t *testing.T) {
			live := new(appsv1.Deployment)
			live.Name, live.Namespace, live.UID = tc.app+"-server", "vf", "bound"
			live.Annotations = map[string]string{
				ownerKey: "station", orgKey: "org", appKey: tc.app,
				hashKey: strings.Repeat("a", 64), installationKey: "installation",
			}
			family := "example/app:" + live.Name + "-v"
			live.Spec.Template.Spec.Containers = []corev1.Container{{Name: tc.container, Image: family + tc.from}}
			want := live.DeepCopy()
			want.Spec.Template.Spec.Containers[0].Image = family + tc.to
			target := Target{AppID: tc.app, InstallationID: "installation", ExpectedUID: "bound", OCIChart: &OCIChartMeta{}, Deployment: want}
			matches := func() bool { return appCenterWorkloadMatches(target, live, "upgrade", "op", "station", "org") }
			if !matches() {
				t.Error("valid legacy upgrade rejected")
			}
			if appCenterSubordinateMatches(target, want, live, "upgrade", "op", "station", "org") ||
				upgradeImagesAllowed(live, want) || ociChartUpgradeImagesAllowed(live, want) {
				t.Fatal("legacy exception leaked to subordinate, recovery or delete")
			}
			if appCenterWorkloadMatches(target, live, "upgrade", "op", "station", "other") {
				t.Fatal("wrong organization accepted")
			}
			target.ExpectedUID = "other"
			if matches() {
				t.Fatal("wrong UID accepted")
			}
			target.ExpectedUID = "bound"
			target.InstallationID = "other"
			if matches() {
				t.Fatal("wrong installation accepted")
			}
			target.InstallationID = "installation"
			base, _, _ := strings.Cut(tc.from, "-dev.")
			for _, next := range []string{family + base, family + "0.1.99", family + tc.to + "-dev.1", "other/app:" + live.Name + "-v" + tc.to, "example/app:other-v" + tc.to} {
				want.Spec.Template.Spec.Containers[0].Image = next
				if matches() {
					t.Errorf("unsafe target accepted: %s", next)
				}
			}
			want.Spec.Template.Spec.Containers[0].Image = family + tc.to
			for _, bad := range []string{"-dev.", "-dev.0", "-dev.01", "-dev.+1", "-dev.x", "-dev.1.2", "-rc.1", "-dev.18446744073709551616", "-dev.1@sha256:abcd"} {
				live.Spec.Template.Spec.Containers[0].Image = family + base + bad
				if matches() {
					t.Errorf("invalid legacy suffix accepted: %s", bad)
				}
			}
			live.Spec.Template.Spec.Containers[0].Image = family + tc.from
			want.Spec.Template.Spec.Containers[0].Name = "different"
			if matches() {
				t.Fatal("renamed container accepted")
			}
			want.Spec.Template.Spec.Containers[0].Name = tc.container
			want.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "setup", Image: "example/setup:v1.0.0"}}
			if matches() {
				t.Fatal("changed pod topology accepted")
			}
		})
	}
}
