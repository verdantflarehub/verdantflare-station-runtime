package scheduler

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/gpucaller"
)

// DynamicCallerSource admits consumer tokens that the executor minted for
// installed Apps, so a new GPU App needs no scheduler configuration change or
// restart. Deleting the Secret (App uninstall) revokes the token within MaxAge.
type DynamicCallerSource struct {
	Kube      kubernetes.Interface
	Namespace string
	// Static callers keep their identity; a minted token may only share an
	// App identity with a static consumer, never with a privileged caller.
	Static CallerRegistry
	MaxAge time.Duration
	now    func() time.Time

	mu     sync.Mutex
	loaded time.Time
	reg    CallerRegistry
}

func (d *DynamicCallerSource) Authenticate(ctx context.Context, authHeader string) (CallerIdentity, error) {
	if d == nil || d.Kube == nil || !strings.HasPrefix(authHeader, "Bearer ") {
		return CallerIdentity{}, ErrUnauthenticated
	}
	reg, err := d.registry(ctx)
	if err != nil {
		return CallerIdentity{}, ErrUnauthenticated
	}
	candidate := sha256.Sum256([]byte(authHeader))
	for digest, caller := range reg {
		if hmac.Equal(digest[:], candidate[:]) {
			return caller, nil
		}
	}
	return CallerIdentity{}, ErrUnauthenticated
}

func (d *DynamicCallerSource) registry(ctx context.Context) (CallerRegistry, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now
	if d.now != nil {
		now = d.now
	}
	maxAge := d.MaxAge
	if maxAge <= 0 {
		maxAge = 5 * time.Second
	}
	if d.reg != nil && now().Sub(d.loaded) < maxAge {
		return d.reg, nil
	}
	list, err := d.Kube.CoreV1().Secrets(d.Namespace).List(ctx, metav1.ListOptions{LabelSelector: gpucaller.CallerLabel + "=" + gpucaller.ConsumerKind})
	if err != nil {
		return nil, err
	}
	privileged := map[string]bool{}
	staticDigests := map[[32]byte]bool{}
	for digest, c := range d.Static {
		staticDigests[digest] = true
		if c.Kind != CallerConsumer {
			privileged[c.AppID] = true
		}
	}
	out := CallerRegistry{}
	seen := map[[32]byte]bool{}
	for _, s := range list.Items {
		appID := s.Labels[gpucaller.AppIDLabel]
		if appID == "" || len(appID) > 128 || s.Name != gpucaller.SecretName(appID) || gpucaller.Reserved(appID) || privileged[appID] {
			continue
		}
		tok := strings.TrimSpace(string(s.Data[gpucaller.TokenKey]))
		if len(tok) < 32 || len(tok) > 512 {
			continue
		}
		digest := sha256.Sum256([]byte("Bearer " + tok))
		if staticDigests[digest] || seen[digest] {
			// A reused token is ambiguous; admit neither copy.
			delete(out, digest)
			seen[digest] = true
			continue
		}
		seen[digest] = true
		out[digest] = CallerIdentity{AppID: appID, Kind: CallerConsumer}
	}
	d.reg, d.loaded = out, now()
	return out, nil
}
