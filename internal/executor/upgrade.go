package executor

import (
	"context"
	"errors"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"helm.sh/helm/v3/pkg/release"
	"time"
)

type upgradePolicy struct {
	idle, stopped bool
	sameRelease   bool
	activity      *pb.UpgradeActivity
}

func (h *HelmLifecycle) previewActivity(ctx context.Context, t Target, station, org string) (*pb.UpgradeActivity, error) {
	cfg, err := h.configuration(t.Deployment.Namespace)
	if err != nil {
		return nil, err
	}
	current, err := cfg.Releases.Last(t.AppID)
	if err != nil || requireDeployedRelease(current, t.Deployment.Namespace) != nil || !releaseBoundToInstallation(current, t, station, org) {
		return nil, errors.New("upgrade source unavailable")
	}
	return upgradeActivity(ctx, current, t, h.channelProbe()), nil
}

func upgradeActivity(ctx context.Context, current *release.Release, t Target, probe channelActivityProbe) *pb.UpgradeActivity {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	a := &pb.UpgradeActivity{CheckedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	d, err := declaredChannelActivity(current)
	switch {
	case err != nil:
		a.Reason = "invalid_activity_declaration"
	case d == nil:
		a.Reason = "activity_not_declared"
	case probe.Ready == nil:
		a.Reason = "readiness_unknown"
	default:
		ready, e := probe.Ready(ctx, t.Deployment.Namespace, t.Deployment.Name)
		if e != nil || ready < 1 {
			a.Reason = "no_ready_replica"
			break
		}
		payload, e := readChannelActivity(ctx, d, t.AppID, t.Deployment.Namespace, probe)
		if e != nil {
			a.Reason = classifyActivityError(e)
			break
		}
		count := int64(payload.ActiveCount)
		a.ActiveCount = &count
	}
	if ctx.Err() != nil {
		a.ActiveCount = nil
		a.Reason = "probe_timeout"
	}
	return a
}

// A hold can take effect even if its response gets lost. Release with the
// same operation ID on every pre-mutation exit, including cancellation.
func runUpdate(ctx context.Context, current *release.Release, t Target, operation string, probe channelActivityProbe, apply func() error) error {
	policy := t.update
	ns := t.Deployment.Namespace
	image := t.AppID == "image-mcp"
	var held *channelActivityDeclaration
	var pauseErr error
	attempted := false
	if !policy.stopped {
		holdCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		if image {
			attempted = true
			pauseErr = imageUpgradeAdmission(holdCtx, ns, operation, "drain", probe)
		} else if d, e := declaredChannelActivity(current); e == nil && d != nil {
			attempted = true
			held = d
			_, pauseErr = channelUpgradeHandover(holdCtx, d, t.AppID, ns, operation, "hold", probe)
			if errors.Is(pauseErr, errForceHandoverAbsent) {
				held = nil
			}
		}
		cancel()
	}
	committed := false
	defer func() {
		if committed || !attempted {
			return
		}
		if image {
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if err := imageUpgradeAdmission(releaseCtx, ns, operation, "release", probe); err != nil {
				policy.activity.Admission = "release_unknown"
			}
		} else if releaseUpgradeHandover(ctx, held, t, operation, probe) != nil {
			policy.activity.Admission = "release_unknown"
		}
	}()
	readCtx, stop := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer stop()
	a := upgradeActivity(readCtx, current, t, probe)
	policy.activity = a
	a.Admission = "unavailable"
	if attempted && pauseErr == nil {
		a.Admission = "held"
	}
	if image && errors.Is(pauseErr, errImageUpgradeDraining) {
		a.Admission = "draining"
	}
	if policy.idle && (a.Admission != "held" || a.ActiveCount == nil || *a.ActiveCount != 0) {
		return errors.New("UPGRADE_DEFERRED: idle condition not confirmed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := apply(); err != nil {
		return err
	}
	committed = true
	if !image && !policy.stopped {
		forceHolds.Store(operation, held != nil)
	}
	return nil
}
