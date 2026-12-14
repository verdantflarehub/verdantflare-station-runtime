package executor

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	publicFamily  = "registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app:world-stage-ue5-v"
	privateFamily = "registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app-world:world-stage-replay-v"
)

func migrationDeployment(name string, images map[string]string) *appsv1.Deployment {
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "verdantflare-app"}}
	for _, c := range []string{"replay", "sidecar"} {
		if img, ok := images[c]; ok {
			d.Spec.Template.Spec.Containers = append(d.Spec.Template.Spec.Containers, corev1.Container{Name: c, Image: img})
		}
	}
	return d
}

func replayMigration() []ImageMigration {
	return []ImageMigration{{Deployment: "world-stage-replay", Container: "replay", From: publicFamily, To: privateFamily, Approval: "docs/design#7"}}
}

func TestImageMigrationDeclaredFamilyChangeAllowed(t *testing.T) {
	live := migrationDeployment("world-stage-replay", map[string]string{"replay": publicFamily + "0.1.4"})
	target := migrationDeployment("world-stage-replay", map[string]string{"replay": privateFamily + "0.1.4"})
	if !ociChartUpgradeImagesAllowedWithMigrations(live, target, replayMigration()) {
		t.Fatal("declared migration rejected")
	}
	// Cross-family moves are not version-compared: a lower target version is fine.
	target = migrationDeployment("world-stage-replay", map[string]string{"replay": privateFamily + "0.0.1"})
	if !ociChartUpgradeImagesAllowedWithMigrations(live, target, replayMigration()) {
		t.Fatal("declared migration with a new version line rejected")
	}
}

func TestImageMigrationUndeclaredFamilyChangeRejected(t *testing.T) {
	live := migrationDeployment("world-stage-replay", map[string]string{"replay": publicFamily + "0.1.4"})
	target := migrationDeployment("world-stage-replay", map[string]string{"replay": privateFamily + "0.1.4"})
	if ociChartUpgradeImagesAllowedWithMigrations(live, target, nil) || ociChartUpgradeImagesAllowed(live, target) {
		t.Fatal("undeclared family change accepted")
	}
}

func TestImageMigrationScopedToDeploymentAndContainer(t *testing.T) {
	live := migrationDeployment("other-deployment", map[string]string{"replay": publicFamily + "0.1.4"})
	target := migrationDeployment("other-deployment", map[string]string{"replay": privateFamily + "0.1.4"})
	if ociChartUpgradeImagesAllowedWithMigrations(live, target, replayMigration()) {
		t.Fatal("migration applied to another Deployment")
	}
	live = migrationDeployment("world-stage-replay", map[string]string{"sidecar": publicFamily + "0.1.4"})
	target = migrationDeployment("world-stage-replay", map[string]string{"sidecar": privateFamily + "0.1.4"})
	if ociChartUpgradeImagesAllowedWithMigrations(live, target, replayMigration()) {
		t.Fatal("migration applied to another container")
	}
}

func TestImageMigrationFamiliesMustMatchExactly(t *testing.T) {
	live := migrationDeployment("world-stage-replay", map[string]string{"replay": "registry.cn-qingdao.aliyuncs.com/wod/other:world-stage-ue5-v0.1.4"})
	target := migrationDeployment("world-stage-replay", map[string]string{"replay": privateFamily + "0.1.4"})
	if ociChartUpgradeImagesAllowedWithMigrations(live, target, replayMigration()) {
		t.Fatal("live family different from declared from accepted")
	}
	live = migrationDeployment("world-stage-replay", map[string]string{"replay": publicFamily + "0.1.4"})
	target = migrationDeployment("world-stage-replay", map[string]string{"replay": "registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app:evil-v9.9.9"})
	if ociChartUpgradeImagesAllowedWithMigrations(live, target, replayMigration()) {
		t.Fatal("target family different from declared to accepted")
	}
	target = migrationDeployment("world-stage-replay", map[string]string{"replay": privateFamily + "0.1.4@sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"})
	if ociChartUpgradeImagesAllowedWithMigrations(live, target, replayMigration()) {
		t.Fatal("digest-form target accepted")
	}
}

func TestImageMigrationDoesNotRelaxOtherContainers(t *testing.T) {
	live := migrationDeployment("world-stage-replay", map[string]string{"replay": publicFamily + "0.1.4", "sidecar": "registry.example/ns/side:side-v2.0.0"})
	target := migrationDeployment("world-stage-replay", map[string]string{"replay": privateFamily + "0.1.4", "sidecar": "registry.example/ns/side:side-v1.0.0"})
	if ociChartUpgradeImagesAllowedWithMigrations(live, target, replayMigration()) {
		t.Fatal("downgrade of an undeclared container accepted")
	}
	target.Spec.Template.Spec.Containers[1].Image = "registry.example/ns/side:side-v2.1.0"
	if !ociChartUpgradeImagesAllowedWithMigrations(live, target, replayMigration()) {
		t.Fatal("valid upgrade alongside a declared migration rejected")
	}
}

func TestParseImageMigrationsStrict(t *testing.T) {
	valid := `[{"deployment":"world-stage-replay","container":"replay","from":"` + publicFamily + `","to":"` + privateFamily + `","approval":"docs/design#7"}]`
	if m, err := parseImageMigrations(valid); err != nil || len(m) != 1 {
		t.Fatalf("valid declaration rejected: %v", err)
	}
	for name, raw := range map[string]string{
		"not json":       `{`,
		"empty list":     `[]`,
		"unknown field":  `[{"deployment":"world-stage-replay","container":"replay","from":"` + publicFamily + `","to":"` + privateFamily + `","approval":"a","extra":1}]`,
		"missing approv": `[{"deployment":"world-stage-replay","container":"replay","from":"` + publicFamily + `","to":"` + privateFamily + `"}]`,
		"same family":    `[{"deployment":"world-stage-replay","container":"replay","from":"` + publicFamily + `","to":"` + publicFamily + `","approval":"a"}]`,
		"full image ref": `[{"deployment":"world-stage-replay","container":"replay","from":"` + publicFamily + `0.1.4","to":"` + privateFamily + `","approval":"a"}]`,
		"bad deployment": `[{"deployment":"Bad_Name","container":"replay","from":"` + publicFamily + `","to":"` + privateFamily + `","approval":"a"}]`,
		"duplicate":      `[` + valid[1:len(valid)-1] + `,` + valid[1:len(valid)-1] + `]`,
		"trailing data":  valid + `[]`,
	} {
		if _, err := parseImageMigrations(raw); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if m, err := chartImageMigrations(map[string]any{"annotations": map[string]any{"other": "x"}}); err != nil || m != nil {
		t.Fatal("absent annotation must be a no-op")
	}
	if _, err := chartImageMigrations(map[string]any{"annotations": map[string]any{imageMigrationsAnnotation: 1}}); err == nil {
		t.Fatal("non-string annotation accepted")
	}
}
