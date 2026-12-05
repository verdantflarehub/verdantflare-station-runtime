package executor

import (
	"context"
	"testing"

	"github.com/google/uuid"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func TestRecoveryProtocolFencesExecutionAndInspection(t *testing.T) {
	r, app := protectedFixture()
	r.Command.Action, r.Guard.WorkloadUid = "upgrade", uuid.NewString()
	prior := appCenterOperationHash(r)
	r.Guard.SchemaVersion = 2
	if err := validateAppCenterRequest(r); err != nil || prior == appCenterOperationHash(r) {
		t.Fatal("recovery protocol was rejected or omitted from execution hash", err)
	}
	if _, err := bindAppCenterTarget(app, r.Command, r.Guard); err == nil {
		t.Fatal("recovery accepted a non-OCI target")
	}
	app.OCIChart = &OCIChartMeta{}
	if _, err := bindAppCenterTarget(app, r.Command, r.Guard); err != nil {
		t.Fatal("verified target rejected", err)
	}
	for _, action := range []string{"install", "start", "stop", "restart", "delete", "upgrade"} {
		for _, version := range []uint32{0, 1, 2, 3, 4} {
			want := version == 1 || (version == 2 || version == 3) && action == "upgrade" || (version == 4 && action == "install")
			if appCenterProtocolSupported(version, action) != want {
				t.Fatal("unexpected recovery protocol support", version, action)
			}
		}
	}
	bound := app
	bound.InstallationID = r.Command.InstallationId
	live := app.Deployment.DeepCopy()
	mark(&live.ObjectMeta, bound, r.Command.StationId, r.Command.OrganizationId)
	live.UID = types.UID(r.Guard.WorkloadUid)
	zero := int32(0)
	live.Spec.Replicas = &zero
	client := fake.NewSimpleClientset(live)
	svc := &Service{StationID: r.Command.StationId, Targets: map[string]Target{app.AppID + "@" + app.Version: app}, Driver: &Kubernetes{Client: client}}
	inspection := &pb.AppCenterInspection{SchemaVersion: 2, UserId: r.Command.UserId, OrganizationId: r.Command.OrganizationId, StationId: r.Command.StationId, AppId: app.AppID, AppVersion: app.Version, Action: "upgrade", InstallationId: r.Command.InstallationId, TemplateDigest: r.Guard.TemplateDigest}
	out, err := svc.InspectBound(context.Background(), inspection)
	if err != nil || out.SchemaVersion != 2 || out.WorkloadUid != r.Guard.WorkloadUid {
		t.Fatal("inspection lost the recovery fence", out, err)
	}
	assertAppCenterReadsOnly(t, client)
}
