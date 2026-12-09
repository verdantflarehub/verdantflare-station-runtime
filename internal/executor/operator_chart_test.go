package executor

import (
	"fmt"
	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/release"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"strings"
	"testing"
)

func TestOperatorServiceAccountDriftAndRecovery(t *testing.T) {
	no, yes := false, true
	want := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "image-sr", Namespace: "vf"}, AutomountServiceAccountToken: &no}
	live := want.DeepCopy()
	live.Labels = map[string]string{"app.kubernetes.io/managed-by": "Helm"}
	live.Annotations = map[string]string{"meta.helm.sh/release-name": "image-sr", "meta.helm.sh/release-namespace": "vf"}
	rel := &release.Release{Name: "image-sr", Namespace: "vf"}
	if ok, err := releaseResourceMatches(want, live, rel, "ServiceAccount"); err != nil || !ok {
		t.Fatal("ServiceAccount drift check failed", err)
	}
	live.AutomountServiceAccountToken = &yes
	if ok, err := releaseResourceMatches(want, live, rel, "ServiceAccount"); err != nil || ok {
		t.Fatal("ServiceAccount drift accepted", err)
	}
	if recoveryTyped("ServiceAccount") == nil {
		t.Fatal("ServiceAccount recovery unsupported")
	}
	if recoveryTyped("Role") != nil || recoveryTyped("RoleBinding") != nil {
		t.Fatal("RBAC recovery admitted")
	}
}

func TestOperatorJobTemplatesRegisteredFromChart(t *testing.T) {
	raw := []byte(`{"name":"retouch","image":"registry.example.com/worker:1.0.0","maxConcurrency":1,"requiresGPU":false,"params":{}}`)
	ch := &chart.Chart{Files: []*chart.File{{Name: "operator/job-templates/retouch.json", Data: raw}, {Name: "ignored.json", Data: []byte("not JSON")}}}
	templates, err := operatorTemplates(ch)
	if err != nil || len(templates) != 1 || templates["retouch"].Manifest.Image != "registry.example.com/worker:1.0.0" {
		t.Fatal("template not registered", err)
	}
	ch.Files = append(ch.Files, &chart.File{Name: "operator/job-templates/duplicate.json", Data: raw})
	if _, err = operatorTemplates(ch); err == nil {
		t.Fatal("duplicate template accepted")
	}
	ch.Files = []*chart.File{{Name: "operator/job-templates/broken.json", Data: []byte("invalid")}}
	if _, err = operatorTemplates(ch); err == nil {
		t.Fatal("invalid template accepted")
	}
}

func operatorDeployment(name, role, namespace, extra string) string {
	label := ""
	if role != "" {
		label = "  labels:\n    verdantflare.ai/appcenter-service: " + fmt.Sprintf("%q", role) + "\n"
	}
	return "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: " + name + "\n  namespace: " + namespace + "\n" + label + "spec:\n  selector:\n    matchLabels:\n      app: " + name + "\n  template:\n    metadata:\n      labels:\n        app: " + name + "\n    spec:\n      serviceAccountName: image-sr\n" + extra + "      containers:\n        - name: worker\n          image: registry.example.com/worker:0.1.0\n"
}
func TestOperatorChartPrimaryAndBoundary(t *testing.T) {
	for _, tt := range []struct {
		name, primary, worker, ns, extra, kind string
		want                                   bool
	}{
		{"valid", "true", "false", "verdantflare-app", "", "ServiceAccount", true},
		{"two-primary", "true", "true", "verdantflare-app", "", "ServiceAccount", false},
		{"unmarked", "true", "", "verdantflare-app", "", "ServiceAccount", false},
		{"no-primary", "false", "false", "verdantflare-app", "", "ServiceAccount", false},
		{"cross-namespace", "true", "false", "other", "", "ServiceAccount", false},
		{"host-network", "true", "false", "verdantflare-app", "      hostNetwork: true\n", "ServiceAccount", false},
		{"role", "true", "false", "verdantflare-app", "", "Role", false},
		{"role-binding", "true", "false", "verdantflare-app", "", "RoleBinding", false},
		{"cluster-role", "true", "false", "verdantflare-app", "", "ClusterRole", false},
		{"cluster-binding", "true", "false", "verdantflare-app", "", "ClusterRoleBinding", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			files := map[string]string{"deployment.yaml": operatorDeployment("image-sr-control", tt.primary, "verdantflare-app", ""), "engine.yaml": operatorDeployment("image-sr-engine", tt.worker, tt.ns, tt.extra), "sa.yaml": "apiVersion: v1\nkind: " + tt.kind + "\nmetadata:\n  name: image-sr\n"}
			raw := buildTestChartTGZ(t, "image-sr", "0.1.0", "0.1.0", "0.1.0", files)
			meta, err := parseChartArchive(raw, "image-sr", "", "")
			if err != nil {
				t.Fatal(err)
			}
			meta.Values["namespace"] = "verdantflare-app"
			target, err := buildTargetFromOCIChart(meta, nil, "image-sr", "0.1.0", make([]byte, 32))
			if (err == nil) != tt.want {
				t.Fatalf("got %v want success %v", err, tt.want)
			}
			if err == nil && target.Deployment.Name != "image-sr-control" {
				t.Fatal("wrong primary")
			}
		})
	}
}
func TestManifestRejectsExtraUnmarkedDeployment(t *testing.T) {
	raw := buildTestChartTGZ(t, "image-sr", "0.1.0", "0.1.0", "0.1.0", map[string]string{"deployment.yaml": operatorDeployment("image-sr-control", "true", "verdantflare-app", "")})
	meta, err := parseChartArchive(raw, "image-sr", "", "")
	if err != nil {
		t.Fatal(err)
	}
	meta.Values["namespace"] = "verdantflare-app"
	target, err := buildTargetFromOCIChart(meta, nil, "image-sr", "0.1.0", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	target.InstallationID = "installation"
	vals := chartValues(target, "station", "org")
	manifest, err := renderChart(target, vals, "op")
	if err != nil {
		t.Fatal(err)
	}
	if err = checkChartManifest(target, manifest+"\n---\n"+operatorDeployment("rogue", "", "verdantflare-app", ""), vals); err == nil {
		t.Fatal("extra Deployment accepted")
	}
	if !strings.Contains(manifest, "image-sr-control") {
		t.Fatal("missing control")
	}
}
