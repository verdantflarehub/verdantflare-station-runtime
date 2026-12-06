package executor

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/gpucaller"
)

func gpuManifest(label bool) string {
	labels := "app: demo-gpu"
	if label {
		labels += "\n        verdantflare.io/gpu-scheduler-client: 'true'"
	}
	return `apiVersion: apps/v1
kind: Deployment
metadata:
  name: demo-gpu
  namespace: verdantflare-app
spec:
  template:
    metadata:
      labels:
        ` + labels + `
    spec:
      containers:
        - name: demo
          image: demo:1
`
}

func TestGPUCallerMintKeepRevoke(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	tgt := Target{AppID: "demo-gpu", Deployment: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "demo-gpu", Namespace: "verdantflare-app"}}}
	secrets := client.CoreV1().Secrets("verdantflare-app")
	name := gpucaller.SecretName("demo-gpu")

	if err := ensureGPUCaller(ctx, client, tgt, gpuManifest(true)); err != nil {
		t.Fatal(err)
	}
	first, err := secrets.Get(ctx, name, metav1.GetOptions{})
	if err != nil || len(first.Data[gpucaller.TokenKey]) != 64 || first.Labels[gpucaller.AppIDLabel] != "demo-gpu" {
		t.Fatalf("minted secret = %+v, %v", first, err)
	}
	// Upgrade keeps the token.
	if err := ensureGPUCaller(ctx, client, tgt, gpuManifest(true)); err != nil {
		t.Fatal(err)
	}
	again, _ := secrets.Get(ctx, name, metav1.GetOptions{})
	if string(again.Data[gpucaller.TokenKey]) != string(first.Data[gpucaller.TokenKey]) {
		t.Fatal("upgrade rotated the token")
	}
	// A version that no longer declares the label revokes it.
	if err := ensureGPUCaller(ctx, client, tgt, gpuManifest(false)); err != nil {
		t.Fatal(err)
	}
	if _, err := secrets.Get(ctx, name, metav1.GetOptions{}); err == nil {
		t.Fatal("token survived label removal")
	}
	// Uninstall revocation is idempotent.
	if err := revokeGPUCaller(ctx, client, tgt); err != nil {
		t.Fatal(err)
	}
}

func TestGPUCallerRefusesForeignOrReserved(t *testing.T) {
	ctx := context.Background()
	foreign := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: gpucaller.SecretName("demo-gpu"), Namespace: "verdantflare-app"}}
	client := fake.NewSimpleClientset(foreign)
	tgt := Target{AppID: "demo-gpu", Deployment: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "demo-gpu", Namespace: "verdantflare-app"}}}
	if err := ensureGPUCaller(ctx, client, tgt, gpuManifest(true)); err == nil {
		t.Fatal("adopted a Secret Runtime did not mint")
	}
	if err := revokeGPUCaller(ctx, client, tgt); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().Secrets("verdantflare-app").Get(ctx, foreign.Name, metav1.GetOptions{}); err != nil {
		t.Fatal("revoke deleted a foreign Secret")
	}
	core := Target{AppID: "station-core", Deployment: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "demo-gpu", Namespace: "verdantflare-app"}}}
	if err := ensureGPUCaller(ctx, fake.NewSimpleClientset(), core, gpuManifest(true)); err == nil {
		t.Fatal("reserved identity was minted")
	}
}
