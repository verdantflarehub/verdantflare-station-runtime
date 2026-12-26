package executor

import (
	"encoding/json"
	"errors"
	"os"
)

// A site can opt in a specific verified package for an existing installation.
// This is not a generic values override. The package owns the Secret references,
// ports, and NetworkPolicies. Runtime never reads the bridge credentials.
type videoBridgeSite struct {
	StationID      string `json:"stationId"`
	OrganizationID string `json:"organizationId"`
	Targets        map[string]struct {
		InstallationID string `json:"installationId"`
		PackageDigest  string `json:"packageDigest"`
	} `json:"targets"`
}

func videoBridgePaths(app string) map[string][]string {
	switch app {
	case "video-mcp":
		return map[string][]string{"h3Bridge": {"enabled"}, "operatorArchives": {"lipsync", "motion", "charswap"}}
	case "video-engine-cluster":
		return map[string][]string{"h3Bridge": {"enabled"}}
	case "video-lipsync", "video-minimax-h3-motion-transfer", "video-minimax-h3-character-swap":
		return map[string][]string{"archiveBridge": {"enabled"}}
	}
	return nil
}

func applyVideoBridgeSite(t Target, station, org string, values map[string]any) {
	paths := videoBridgePaths(t.AppID)
	if len(paths) == 0 || station == "" || org == "" || t.InstallationID == "" || t.OCIChart == nil || t.OCIChart.PackageDigest == "" {
		return
	}
	raw := os.Getenv("STATION_VIDEO_BRIDGE_TARGETS")
	var site videoBridgeSite
	if raw == "" || json.Unmarshal([]byte(raw), &site) != nil || station != site.StationID || org != site.OrganizationID {
		return
	}
	target := site.Targets[t.AppID]
	if target.InstallationID != t.InstallationID || target.PackageDigest != t.OCIChart.PackageDigest {
		return
	}
	for section, keys := range paths {
		switches := map[string]any{}
		for _, key := range keys {
			switches[key] = true
		}
		values[section] = switches
	}
}

// A new package needs its own approval. Never drop active bindings implicitly.
func checkVideoBridgeUpgrade(app string, previous, next map[string]any) error {
	for section, keys := range videoBridgePaths(app) {
		before, _ := previous[section].(map[string]any)
		after, _ := next[section].(map[string]any)
		for _, key := range keys {
			if before[key] == true && after[key] != true {
				return errors.New("video bridge is active: configure the verified target package before upgrading")
			}
		}
	}
	return nil
}
