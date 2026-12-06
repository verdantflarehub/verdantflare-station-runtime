package scheduler

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/gpucaller"
)

func mintedSecret(appID, token string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: gpucaller.SecretName(appID), Namespace: "verdantflare-app", Labels: map[string]string{
			gpucaller.CallerLabel: gpucaller.ConsumerKind, gpucaller.AppIDLabel: appID,
		}},
		Data: map[string][]byte{gpucaller.TokenKey: []byte(token)},
	}
}

func TestDynamicCallersAdmitAndRevokeWithoutRestart(t *testing.T) {
	ctx := context.Background()
	tok := strings.Repeat("a", 64)
	client := fake.NewSimpleClientset()
	clock := time.Unix(0, 0)
	adminTok := strings.Repeat("z", 64)
	src := &DynamicCallerSource{Kube: client, Namespace: "verdantflare-app", now: func() time.Time { return clock },
		Static: CallerRegistry{sha256.Sum256([]byte("Bearer " + adminTok)): {AppID: "station-admin", Kind: CallerAdmin}}}
	if _, err := src.Authenticate(ctx, "Bearer "+tok); err == nil {
		t.Fatal("unknown token admitted")
	}
	// Install: executor mints the Secret.
	if _, err := client.CoreV1().Secrets("verdantflare-app").Create(ctx, mintedSecret("new-gpu-app", tok), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(6 * time.Second)
	got, err := src.Authenticate(ctx, "Bearer "+tok)
	if err != nil || got.AppID != "new-gpu-app" || got.Kind != CallerConsumer {
		t.Fatalf("installed app = %+v, %v", got, err)
	}
	// Uninstall: Secret deleted, token rejected after refresh.
	if err := client.CoreV1().Secrets("verdantflare-app").Delete(ctx, gpucaller.SecretName("new-gpu-app"), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(6 * time.Second)
	if _, err := src.Authenticate(ctx, "Bearer "+tok); err == nil {
		t.Fatal("uninstalled app token still admitted")
	}
}

func TestDynamicCallersRejectPrivilegedAndMalformed(t *testing.T) {
	ctx := context.Background()
	adminTok := strings.Repeat("z", 64)
	bad := mintedSecret("other", strings.Repeat("c", 64))
	bad.Name = "wrong-name"
	client := fake.NewSimpleClientset(
		mintedSecret("station-admin", strings.Repeat("b", 64)),
		mintedSecret("station-core", strings.Repeat("d", 64)),
		mintedSecret("short", "tooshort"),
		mintedSecret("copy", adminTok),
		bad,
	)
	src := &DynamicCallerSource{Kube: client, Namespace: "verdantflare-app",
		Static: CallerRegistry{sha256.Sum256([]byte("Bearer " + adminTok)): {AppID: "station-admin", Kind: CallerAdmin}}}
	for _, tok := range []string{strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64), "tooshort", adminTok} {
		if c, err := src.Authenticate(ctx, "Bearer "+tok); err == nil {
			t.Fatalf("token %q admitted as %+v", tok[:4], c)
		}
	}
}
