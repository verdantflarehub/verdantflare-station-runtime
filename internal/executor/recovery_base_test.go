package executor

import (
	"context"
	"errors"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"os"
	"strings"
	"testing"

	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"k8s.io/client-go/kubernetes/fake"
)

type installedBaseVerifier struct {
	ChartLifecycle
	err   error
	calls int
}

func (v *installedBaseVerifier) InstalledOCIBase(_ context.Context, target Target, _ string, _ string) (*appsv1.Deployment, error) {
	v.calls++
	return target.Deployment.DeepCopy(), v.err
}

func TestRecoveryMissingLegacyBaseRequiresExactEvidence(t *testing.T) {
	for _, scenario := range []string{"allowed", "foreign-org", "wrong-installation", "wrong-uid", "expired-or-removed", "changed-package"} {
		t.Run(scenario, func(t *testing.T) {
			f := newRecoveryFixture(t)
			live := f.kube.live["Deployment/vf/app-manager"].DeepCopyObject()
			client := fake.NewSimpleClientset(live)
			service := &Service{Targets: map[string]Target{"known@1.0.0": {AppID: "known", Version: "1.0.0", Deployment: f.target.Deployment.DeepCopy()}}, Driver: &Kubernetes{Client: client}}
			org, installation, uid, pkg := "org", "installation", "workload-uid", f.target.OCIChart.PackageDigest
			switch scenario {
			case "foreign-org":
				org = "other"
			case "wrong-installation":
				installation = "other"
			case "wrong-uid":
				uid = "other"
			case "expired-or-removed":
				os.Remove(f.path)
			case "changed-package":
				pkg = "sha256:" + strings.Repeat("c", 64)
			}
			bases, err := service.recoveryBases(context.Background(), "app", "1.0.1", installation, "station", org, uid, "", f.target.RecoveryBaselineID, f.target.RecoveryBaselineDigest, pkg)
			if scenario == "allowed" {
				if err != nil || bases["app@1.0.1"].Deployment == nil {
					t.Fatal("bound missing base rejected", err)
				}
			} else if err == nil {
				t.Fatal("unbound missing base accepted")
			}
			if len(service.Targets) != 1 {
				t.Fatal("repair modified global legacy registry")
			}
			for _, action := range client.Actions() {
				if action.GetVerb() != "get" && action.GetVerb() != "list" {
					t.Fatal("unexpected write", action.GetVerb())
				}
			}
		})
	}
}
func TestRepairedBaseSurvivesRestartWithoutEnablingLegacyInstall(t *testing.T) {
	f := newRecoveryFixture(t)
	live := f.kube.live["Deployment/vf/app-manager"].DeepCopyObject()
	accessor, _ := meta.Accessor(live)
	annotations := accessor.GetAnnotations()
	annotations[hashKey] = strings.TrimPrefix(f.target.OCIChart.PackageDigest, "sha256:")
	accessor.SetAnnotations(annotations)
	client := fake.NewSimpleClientset(live)
	verifier := &installedBaseVerifier{}
	service := &Service{Targets: map[string]Target{"known@1.0.0": {AppID: "known", Version: "1.0.0", Deployment: f.target.Deployment.DeepCopy()}}, Driver: &Kubernetes{Client: client, Charts: verifier}}
	in := &pb.AppRequest{AppId: "app", AppVersion: "1.0.1", InstallationId: "installation", StationId: "station", OrganizationId: "org", Action: "restart"}
	guard := &pb.AppCenterGuard{SchemaVersion: 1, WorkloadUid: "workload-uid"}
	bases, err := service.protectedBases(context.Background(), in, guard)
	if err != nil || bases["app@1.0.1"].Deployment == nil || verifier.calls != 1 {
		t.Fatal("installed OCI base not checked", err)
	}
	// A bad Helm proof must not fall back to the live annotations alone.
	verifier.err = errors.New("Helm manifest differs")
	if _, err := service.protectedBases(context.Background(), in, guard); err == nil {
		t.Fatal("unproved installation accepted")
	}
	verifier.err = nil
	for _, action := range []string{"install"} {
		in.Action = action
		if _, err := service.protectedBases(context.Background(), in, guard); err == nil {
			t.Fatal("discovery enabled install")
		}
	}
	in.Action = "restart"
	in.OrganizationId = "foreign"
	if _, err := service.protectedBases(context.Background(), in, guard); err == nil {
		t.Fatal("foreign installation discovered")
	}
	if len(service.Targets) != 1 {
		t.Fatal("protected discovery modified legacy registry")
	}
	for _, action := range client.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "list" {
			t.Fatal("unexpected write", action.GetVerb())
		}
	}
}

type fixtureInstalledBase struct {
	ChartLifecycle
	fixture *recoveryFixture
	client  *fake.Clientset
}

func (v fixtureInstalledBase) InstalledOCIBase(ctx context.Context, target Target, station, org string) (*appsv1.Deployment, error) {
	live, err := v.client.AppsV1().Deployments(target.Deployment.Namespace).Get(ctx, target.Deployment.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	v.fixture.kube.live["Deployment/vf/app-manager"] = live
	return installedOCIBaseProof(v.fixture.cfg, v.fixture.current, target, station, org)
}
func TestMissingLegacyBaseStopPollRestartAndStartUsesFixedHelmReplicas(t *testing.T) {
	f := newRecoveryFixture(t)
	commitRecoveryFixture(t, f, "repair-operation")
	os.Remove(f.path)
	client := fake.NewSimpleClientset(f.kube.live["Deployment/vf/app-manager"].DeepCopyObject())
	driver := &Kubernetes{Client: client, Charts: fixtureInstalledBase{fixture: f, client: client}}
	newService := func() *Service {
		return &Service{Targets: map[string]Target{"known@1.0.0": {AppID: "known", Version: "1.0.0", Deployment: f.target.Deployment.DeepCopy()}}, Driver: driver}
	}
	in := &pb.AppRequest{AppId: "app", AppVersion: "1.0.1", InstallationId: "installation", StationId: "station", OrganizationId: "org", Action: "stop"}
	guard := &pb.AppCenterGuard{SchemaVersion: 1, WorkloadUid: "workload-uid"}
	bound := func(s *Service) Target {
		bases, err := s.protectedBases(context.Background(), in, guard)
		if err != nil {
			t.Fatal(err)
		}
		target := bases["app@1.0.1"]
		if target.Deployment.Spec.Replicas == nil || *target.Deployment.Spec.Replicas != 1 {
			t.Fatal("live stopped replica replaced fixed desired count")
		}
		target.AppCenter = true
		target.Hash = f.target.Hash
		target.OCIChart = f.target.OCIChart
		target.ExpectedUID = "workload-uid"
		return target
	}
	target := bound(newService())
	result, err := driver.Step(context.Background(), target, "stop", "stop-op", "station", "org")
	if err != nil || result.Status != "running" {
		t.Fatal("stop not started", result, err)
	}
	// The observed rollout catches up; discovery is reconstructed every poll.
	live, _ := client.AppsV1().Deployments("vf").Get(context.Background(), "app-manager", metav1.GetOptions{})
	live.Status = appsv1.DeploymentStatus{ObservedGeneration: live.Generation}
	client.AppsV1().Deployments("vf").UpdateStatus(context.Background(), live, metav1.UpdateOptions{})
	target = bound(newService())
	result, err = driver.Step(context.Background(), target, "stop", "stop-op", "station", "org")
	if err != nil || result.Status != "succeeded" {
		t.Fatal("stop could not finish", result, err)
	}
	in.Action = "start"
	target = bound(newService())
	result, err = driver.Step(context.Background(), target, "start", "start-op", "station", "org")
	if err != nil || result.Status != "running" {
		t.Fatal("start not resumed", result, err)
	}
	live, _ = client.AppsV1().Deployments("vf").Get(context.Background(), "app-manager", metav1.GetOptions{})
	if live.Spec.Replicas == nil || *live.Spec.Replicas != 1 {
		t.Fatal("start restored zero replicas")
	}
	live.Status = appsv1.DeploymentStatus{ObservedGeneration: live.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	client.AppsV1().Deployments("vf").UpdateStatus(context.Background(), live, metav1.UpdateOptions{})
	target = bound(newService())
	result, err = driver.Step(context.Background(), target, "start", "start-op", "station", "org")
	if err != nil || result.Status != "succeeded" {
		t.Fatal("start not completed", result, err)
	}
	// An arbitrary scale or changed pod field remains drift, not lifecycle state.
	two := int32(2)
	live.Spec.Replicas = &two
	client.AppsV1().Deployments("vf").Update(context.Background(), live, metav1.UpdateOptions{})
	if _, err := newService().protectedBases(context.Background(), in, guard); err == nil {
		t.Fatal("arbitrary scale accepted")
	}
}
