package executor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/gpucaller"
)

// ensureGPUCaller mints the App's GPU scheduler token when its rendered
// Deployment declares the scheduler-client label, and revokes it when a later
// version stops declaring it. An existing token is never rotated, so pods keep
// authenticating across upgrades.
func ensureGPUCaller(ctx context.Context, client kubernetes.Interface, t Target, manifest string) error {
	if client == nil {
		return nil
	}
	rendered, err := renderedChartDeployment(manifest, t.Deployment.Name, t.Deployment.Namespace)
	if err != nil {
		return err
	}
	if rendered.Spec.Template.Labels[gpucaller.ClientLabel] != "true" {
		return revokeGPUCaller(ctx, client, t)
	}
	if gpucaller.Reserved(t.AppID) {
		return fmt.Errorf("App %s may not register as a GPU scheduler caller", t.AppID)
	}
	secrets := client.CoreV1().Secrets(t.Deployment.Namespace)
	name := gpucaller.SecretName(t.AppID)
	existing, err := secrets.Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		if !mintedFor(existing, t.AppID) {
			return fmt.Errorf("Secret %s exists but was not minted by Runtime for %s", name, t.AppID)
		}
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return err
	}
	_, err = secrets.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: t.Deployment.Namespace, Labels: map[string]string{
			gpucaller.CallerLabel: gpucaller.ConsumerKind, gpucaller.AppIDLabel: t.AppID,
			"app.kubernetes.io/managed-by": "station-runtime",
		}},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{gpucaller.TokenKey: []byte(hex.EncodeToString(raw))},
	}, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return errors.New("GPU caller Secret was created concurrently; retry")
	}
	return err
}

// revokeGPUCaller deletes the Runtime-minted token; the scheduler rejects it
// on its next registry refresh.
func revokeGPUCaller(ctx context.Context, client kubernetes.Interface, t Target) error {
	if client == nil {
		return nil
	}
	secrets := client.CoreV1().Secrets(t.Deployment.Namespace)
	name := gpucaller.SecretName(t.AppID)
	existing, err := secrets.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !mintedFor(existing, t.AppID) {
		return nil
	}
	err = secrets.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &existing.UID}})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func mintedFor(s *corev1.Secret, appID string) bool {
	return s.Labels[gpucaller.CallerLabel] == gpucaller.ConsumerKind && s.Labels[gpucaller.AppIDLabel] == appID
}
