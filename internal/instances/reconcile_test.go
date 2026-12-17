package instances

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestReconcileFence(t *testing.T) {
	s, in, start, client := accessFixture(t)
	ctx := context.Background()
	p := s.Profiles[start.ProfileID]
	api := client.CoreV1()
	node, err := api.Nodes().Get(ctx, p.NodeName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if node.UID == "" {
		node.UID = "node"
	}
	node.Status.NodeInfo.BootID = "boot"
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
	if _, err = api.Nodes().Update(ctx, node, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	in.Kind = "settle"
	if _, err = s.Reconcile(ctx, in); !errors.Is(err, ErrComputeUnknown) {
		t.Fatal("offline node must block settlement", err)
	}
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	if _, err = api.Nodes().Update(ctx, node, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	pods := api.Pods(p.Namespace)
	name := "blender-run-" + strings.ReplaceAll(in.StartOperationID, "-", "")
	pod, _ := pods.Get(ctx, name, metav1.GetOptions{})
	pod.Status.Phase = corev1.PodFailed
	old := pod.UID
	pod.UID = "foreign"
	pods.Update(ctx, pod, metav1.UpdateOptions{})
	in.Kind = "settle"
	if _, err = s.Reconcile(ctx, in); !errors.Is(err, ErrBinding) {
		t.Fatal(err)
	}
	pods.Delete(ctx, name, metav1.DeleteOptions{})
	if out, e := s.Reconcile(ctx, in); e != nil || out.Phase != "checking" {
		t.Fatal(out, e)
	}
	pod.UID = old
	if err = client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, p.Namespace); err != nil {
		t.Fatal(err)
	}
	client.ClearActions()
	in.Kind = "observe"
	if out, e := s.Reconcile(ctx, in); e != nil || out.Phase != "exited" {
		t.Fatal(out, e)
	}
	for _, a := range client.Actions() {
		if a.GetVerb() != "list" && a.GetVerb() != "get" || a.GetResource().Resource == "secrets" {
			t.Fatal(a.GetVerb())
		}
	}
	in.Kind = "settle"
	for _, phase := range []string{"removing", "removing", "released", "released"} {
		out, e := s.Reconcile(ctx, in)
		if e != nil || out.Phase != phase {
			t.Fatal(phase, out, e)
		}
	}
	receipt, e := s.Reconcile(ctx, in)
	if e != nil {
		t.Fatal(e)
	}
	check := in
	check.Kind = "workspace"
	check.StartOperationID = receipt.Stop
	if view, e := s.Reconcile(ctx, check); e != nil || view.Phase != "bound" || view.Claim != receipt.Claim {
		t.Fatal(view, e)
	}
	if _, err = api.PersistentVolumeClaims(p.Namespace).Get(ctx, p.Claims[0], metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestReconcileMissingPodAfterReboot(t *testing.T) {
	s, in, start, client := accessFixture(t)
	ctx := context.Background()
	p := s.Profiles[start.ProfileID]
	api := client.CoreV1()
	n, err := api.Nodes().Get(ctx, p.NodeName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if n.UID == "" {
		n.UID = "node"
	}
	n.Status.NodeInfo.BootID = "before"
	if _, err = api.Nodes().Update(ctx, n, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Pool.Exec(ctx, `UPDATE station.runtime_instance_executions SET state=state||jsonb_build_object('node_uid',$2::text,'boot_id','before') WHERE operation_id=$1`, in.StartOperationID, string(n.UID)); err != nil {
		t.Fatal(err)
	}
	name := "blender-run-" + strings.ReplaceAll(in.StartOperationID, "-", "")
	if err = api.Pods(p.Namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	in.Kind = "settle"
	if out, e := s.Reconcile(ctx, in); e != nil || out.Phase != "checking" {
		t.Fatal(out, e)
	}
	n.Status.NodeInfo.BootID = "after"
	if _, err = api.Nodes().Update(ctx, n, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"removing", "removing", "released"} {
		if out, e := s.Reconcile(ctx, in); e != nil || out.Phase != phase {
			t.Fatal(phase, out, e)
		}
	}
	start.OperationID = uuid.NewString()
	if result, e := s.Start(ctx, start); e != nil || result.Phase != "accepted" {
		t.Fatal(result, e)
	}
	if _, e := s.Reconcile(ctx, in); !errors.Is(e, ErrConflict) {
		t.Fatal("stale receipt accepted after new start", e)
	}
}
