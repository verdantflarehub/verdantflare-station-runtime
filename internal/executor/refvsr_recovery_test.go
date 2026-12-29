package executor

import (
	"context"
	"errors"
	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/release"
	"testing"

	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestRefVSRBoundLegacySingleDeployment(t *testing.T) {
	for _, tc := range []string{"restart", "upgrade", "wrong-org", "wrong-uid", "different-app", "different-hash", "different-version", "different-name", "different-namespace", "role-conflict", "missing-proof", "install"} {
		t.Run(tc, func(t *testing.T) {
			d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "video-refvsr", Namespace: "verdantflare-app", UID: "worker", Labels: map[string]string{appCenterServiceLabel: "false", "app.kubernetes.io/version": "0.18.42"}, Annotations: map[string]string{appCenterServiceLabel: "false", appKey: "video-refvsr", ownerKey: "station", orgKey: "org", installationKey: "installation", hashKey: "6ed4563b420b0d7c1f83b79ddbfc24d0b3b38e586dd004f7f26498eeea6c65cf"}}}
			in := &pb.AppRequest{AppId: d.Name, AppVersion: "0.18.42", InstallationId: "installation", StationId: "station", OrganizationId: "org", Action: "restart"}
			guard := &pb.AppCenterGuard{SchemaVersion: 1, WorkloadUid: "worker"}
			v := &installedBaseVerifier{}
			switch tc {
			case "upgrade":
				in.Action = "upgrade"
				in.AppVersion = "0.18.43"
				guard.SchemaVersion = 2
			case "install":
				in.Action = "install"
			case "wrong-org":
				in.OrganizationId = "other"
			case "wrong-uid":
				guard.WorkloadUid = "other"
			case "different-app":
				in.AppId = "other"
				d.Annotations[appKey] = "other"
			case "different-hash":
				d.Annotations[hashKey] = "0" + d.Annotations[hashKey][1:]
			case "different-name":
				d.Name = "other"
			case "different-version":
				d.Labels["app.kubernetes.io/version"] = "0.18.43"
			case "different-namespace":
				d.Namespace = "other"
			case "role-conflict":
				d.Annotations[appCenterServiceLabel] = "true"
			case "missing-proof":
				v.err = errors.New("failed Helm verification")
			}
			s := &Service{Targets: map[string]Target{"known@1.0.0": {Deployment: d.DeepCopy()}}, Driver: &Kubernetes{Client: fake.NewSimpleClientset(d), Charts: v}}
			_, err := s.protectedBases(context.Background(), in, guard)
			allowed := tc == "restart" || tc == "upgrade"
			if (err == nil) != allowed || (v.calls == 1) != (allowed || tc == "missing-proof") {
				t.Fatalf("unexpected outcome: calls=%d err=%v", v.calls, err)
			}
		})
	}
}

func TestRefVSRStoppedUpgradeControl(t *testing.T) {
	for _, tc := range []string{"started", "wrong-role", "wrong-hash", "wrong-owner", "wrong-namespace", "wrong-version", "two"} {
		t.Run(tc, func(t *testing.T) {
			zero, one := int32(0), int32(1)
			d := refVSRControlFixture()
			d.Spec.Replicas = &zero
			switch tc {
			case "wrong-role":
				d.Annotations[appCenterServiceLabel] = "false"
			case "wrong-hash":
				d.Annotations[hashKey] = "unknown"
			case "wrong-owner":
				delete(d.Annotations, installationKey)
			case "wrong-namespace":
				d.Namespace = "other"
			case "wrong-version":
				d.Labels["app.kubernetes.io/version"] = "0.18.45"
			case "two":
				one = 2
			}
			live := d.DeepCopy()
			live.Spec.Replicas = &one
			_, exact, err := alignLifecycleDeploymentReplicas(d, live)
			if (err == nil) != (tc == "started") || exact || *d.Spec.Replicas != 0 {
				t.Fatalf("exact=%v err=%v", exact, err)
			}
		})
	}
}

func refVSRControlFixture() *appsv1.Deployment {
	return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "video-refvsr", Namespace: "verdantflare-app", Labels: map[string]string{appCenterServiceLabel: "true", "app.kubernetes.io/name": "video-refvsr", "app.kubernetes.io/version": "0.18.46"}, Annotations: map[string]string{appCenterServiceLabel: "true", appKey: "video-refvsr", ownerKey: "station", orgKey: "org", installationKey: "installation", hashKey: "d15a85c3c611294cbf6e58916a3101c5b5f02d12d87b4a20fe1c1392219d178c"}}}
}

func TestRefVSRResidentWorker(t *testing.T) {
	for _, tc := range []string{"resident", "disabled", "other-installation", "other-org", "wrong-name", "wrong-role", "other-digest", "missing-values", "next-package"} {
		t.Run(tc, func(t *testing.T) {
			c := refVSRControlFixture()
			w := c.DeepCopy()
			w.Name = "video-refvsr-worker"
			w.Labels["app.kubernetes.io/name"] = w.Name
			w.Labels[appCenterServiceLabel] = "false"
			w.Annotations[appCenterServiceLabel] = "false"
			rel := &release.Release{Chart: &chart.Chart{Values: map[string]any{"replicas": float64(1)}}}
			switch tc {
			case "disabled":
				rel.Config = map[string]any{"replicas": 0}
			case "other-installation":
				w.Annotations[installationKey] = "other"
			case "other-org":
				w.Annotations[orgKey] = "other"
			case "wrong-name":
				w.Name = "other"
			case "wrong-role":
				w.Labels[appCenterServiceLabel] = "true"
			case "other-digest":
				w.Annotations[hashKey] = "other"
			case "missing-values":
				rel.Chart.Values = nil
			case "next-package":
				for _, d := range []*appsv1.Deployment{c, w} {
					d.Labels["app.kubernetes.io/version"] = "0.18.47"
					d.Annotations[hashKey] = "77af2222ea232f6bf0b7a523189efe97117e70c1d799f1601a7d82424fb682a0"
				}
			}
			if restoreRefVSRWorker(rel, c, w) != (tc == "resident" || tc == "next-package") {
				t.Fatal("unexpected replica recovery")
			}
		})
	}
}
