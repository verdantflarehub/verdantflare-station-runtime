package executor

import (
	"context"
	"crypto/sha256"
	"fmt"
	"helm.sh/helm/v3/pkg/release"
	"log/slog"
	"strings"
)

var errMidjourneyReleaseUnauthorized = fmt.Errorf("%w: Midjourney release returned HTTP 401", errOCIActivityUnavailable)

// Only this already deployed pair lacks a handover endpoint on both sides.
// The operation binding includes station, organization and installation.
func midjourneyRecoveryTarget(t Target, station, org, operation string) bool {
	c := t.OCIChart
	if t.update == nil || t.ForceUpgrade || t.AppID != "midjourney" || t.Version != "0.1.58" || t.Deployment == nil ||
		t.Deployment.Namespace != "verdantflare-app" || t.Deployment.Name != "midjourney-channel" ||
		c == nil || c.ChartName != t.AppID || c.ChartVersion != "0.1.60" || c.AppVersion != t.Version ||
		c.ManifestDigest != "sha256:258374ef77e35d9e730ea316a99cac75802f302373b51aff2e906c7025993b0f" ||
		c.PackageDigest != "sha256:f1f1094dbf9c3d2ad907aa55ddb6be91ce972b35071a5fadd5f23c184bbace1c" {
		return false
	}
	key := strings.Join([]string{station, org, t.InstallationID, operation}, "\n")
	return fmt.Sprintf("%x", sha256.Sum256([]byte(key))) == "9bed4bb8b7adcb3beaad2bc0da6171486d1572c7cc0bc11905c8d94d9044427e"
}

func (h *HelmLifecycle) confirmMidjourneyNoHold(ctx context.Context, t Target, station, org, operation string) bool {
	if !midjourneyRecoveryTarget(t, station, org, operation) {
		return false
	}
	ns := t.Deployment.Namespace
	cfg, err := h.configuration(ns)
	if err != nil {
		return false
	}
	matches := func(rel *release.Release, revision int, version, digest string) bool {
		return rel != nil && rel.Name == t.AppID && rel.Namespace == ns && rel.Version == revision && rel.Chart != nil &&
			rel.Chart.Metadata != nil && rel.Chart.Metadata.AppVersion == version && releaseBoundToInstallation(rel, t, station, org) && releasePackageDigest(rel) == digest
	}
	prior, err := cfg.Releases.Get(t.AppID, 48)
	if err != nil || !matches(prior, 48, "0.1.57", "sha256:73f152c0736fee264a0a906330f60554aa871eea199df20bc53bf2725dfcf77f") {
		return false
	}
	current, err := cfg.Releases.Last(t.AppID)
	if err != nil || !matches(current, 49, t.Version, t.OCIChart.PackageDigest) || requireDeployedRelease(current, ns) != nil {
		return false
	}
	d, err := declaredChannelActivity(current)
	if err != nil || d == nil {
		return false
	}
	activity, err := readChannelActivity(ctx, d, t.AppID, ns, h.channelProbe())
	if err != nil || activity == nil || activity.ActiveCount != 0 {
		return false
	}
	slog.Info("midjourney_handover_not_implemented", "app_id", t.AppID, "revision", current.Version)
	return true
}
