package executor

import (
	"context"
	"errors"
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
