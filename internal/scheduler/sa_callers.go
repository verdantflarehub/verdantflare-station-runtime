package scheduler

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/gpucaller"
)

// ServiceAccountAuthenticator verifies a projected operator ServiceAccount
// token (TokenReview + audience) and maps it to the installed operator app_id
// that owns the ServiceAccount. It is satisfied by the operator engine backend,
// so :5056 and /internal/v1/operator-engine share one identity chain.
type ServiceAccountAuthenticator interface {
	AuthenticateServiceAccount(ctx context.Context, token string) (appID string, err error)
}

const leasePathPrefix = "/internal/v1/gpu-scheduler/leases"

// serviceAccountCallers caches positive TokenReview results briefly so that
// heartbeat traffic does not issue one TokenReview per call. Failures are never
// cached; an uninstalled operator loses access within ttl.
type serviceAccountCallers struct {
	mu      sync.Mutex
	entries map[[32]byte]saCacheEntry
}

type saCacheEntry struct {
	appID   string
	expires time.Time
}

const saCacheTTL = 15 * time.Second

func (s *Service) authenticateServiceAccount(ctx context.Context, authHeader string) (CallerIdentity, error) {
	if s == nil || s.ServiceAccountCallers == nil || !strings.HasPrefix(authHeader, "Bearer ") {
		return CallerIdentity{}, ErrUnauthenticated
	}
	token := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
	// Projected SA tokens are JWTs (three dot-separated segments).
	if token == "" || len(token) > 8192 || strings.Count(token, ".") != 2 {
		return CallerIdentity{}, ErrUnauthenticated
	}
	digest := sha256.Sum256([]byte(token))
	now := s.now()
	s.saCache.mu.Lock()
	if e, ok := s.saCache.entries[digest]; ok && now.Before(e.expires) {
		s.saCache.mu.Unlock()
		return CallerIdentity{AppID: e.appID, Kind: CallerConsumer, ServiceAccount: true}, nil
	}
	s.saCache.mu.Unlock()

	appID, err := s.ServiceAccountCallers.AuthenticateServiceAccount(ctx, token)
	appID = strings.TrimSpace(appID)
	if err != nil || appID == "" || len(appID) > 128 || gpucaller.Reserved(appID) || s.privilegedAppID(appID) {
		return CallerIdentity{}, ErrUnauthenticated
	}
	s.saCache.mu.Lock()
	if s.saCache.entries == nil || len(s.saCache.entries) > 1024 {
		s.saCache.entries = map[[32]byte]saCacheEntry{}
	}
	s.saCache.entries[digest] = saCacheEntry{appID: appID, expires: now.Add(saCacheTTL)}
	s.saCache.mu.Unlock()
	return CallerIdentity{AppID: appID, Kind: CallerConsumer, ServiceAccount: true}, nil
}

// privilegedAppID reports whether a static non-consumer caller owns appID; an
// operator ServiceAccount must never inherit platform privileges.
func (s *Service) privilegedAppID(appID string) bool {
	for _, c := range s.Callers {
		if c.Kind != CallerConsumer && c.AppID == appID {
			return true
		}
	}
	return false
}

// ActiveLeaseCount returns the number of in-flight (GPU-holding, unexpired)
// leases held by appID. Queued leases hold no GPU and are failed by the
// operator control plane with APP_STOPPED, so they never block a stop.
func (s *Service) ActiveLeaseCount(ctx context.Context, appID string) (int, error) {
	if s == nil || s.Pool == nil || appID == "" {
		return 0, nil
	}
	var n int
	err := s.Pool.QueryRow(ctx, `
		SELECT count(*) FROM station.gpu_resource_leases
		 WHERE station_id = $1 AND holder_app_id = $2
		   AND state IN ('leased', 'running', 'legacy_acquired', 'reconciling')
		   AND expires_at > $3
	`, s.StationID, appID, s.now()).Scan(&n)
	return n, err
}

// PostReleaseFinalizationGrace holds AppCenter stop scaling for 5s after an
// in-flight GPU lease releases so the operator control plane can persist
// status="succeeded" and artifact metadata to PostgreSQL before SIGTERM (D-S7-10).
const PostReleaseFinalizationGrace = 5 * time.Second

// StopDrainLeaseCount returns ActiveLeaseCount plus any granted leases for
// appID still within PostReleaseFinalizationGrace of explicit release or
// terminal release verification. Stuck resident workers in reclaiming age out
// after 5s (preserving D-S7-6), and idle stops return 0 with zero delay.
func (s *Service) StopDrainLeaseCount(ctx context.Context, appID string) (int, error) {
	n, err := s.ActiveLeaseCount(ctx, appID)
	if err != nil || s == nil || s.Pool == nil || appID == "" {
		return n, err
	}
	now := s.now()
	graceCutoff := now.Add(-PostReleaseFinalizationGrace)
	rows, err := s.Pool.Query(ctx, `
		SELECT response_cache
		  FROM station.gpu_resource_leases
		 WHERE station_id = $1
		   AND holder_app_id = $2
		   AND state IN ('releasing', 'reclaiming', 'released')
		 ORDER BY updated_at DESC
		 LIMIT 32
	`, s.StationID, appID)
	if err != nil {
		return n, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return n, err
		}
		if len(raw) == 0 {
			continue
		}
		var m map[string]any
		if json.Unmarshal(raw, &m) != nil {
			continue
		}
		for _, key := range []string{"release_requested_at", "released_at"} {
			if tsStr, ok := m[key].(string); ok && tsStr != "" {
				if ts, pErr := time.Parse(time.RFC3339Nano, tsStr); pErr == nil && ts.After(graceCutoff) && !ts.After(now.Add(time.Minute)) {
					n++
					break
				}
			}
		}
	}
	return n, rows.Err()
}
