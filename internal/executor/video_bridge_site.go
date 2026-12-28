package executor

import (
	"encoding/json"
	"errors"
	"os"
)

// A site can opt in a specific verified package for an existing installation.
// This is not a generic values override. The package owns the Secret references,
// ports, and NetworkPolicies. Runtime never reads the bridge credentials.
type bridgeSite struct {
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

func matchesBridgeSite(t Target, station, org, env string) bool {
	if station == "" || org == "" || t.InstallationID == "" || t.OCIChart == nil || t.OCIChart.PackageDigest == "" {
		return false
	}
	raw := os.Getenv(env)
	var site bridgeSite
	if raw == "" || json.Unmarshal([]byte(raw), &site) != nil || station != site.StationID || org != site.OrganizationID {
		return false
	}
	target, ok := site.Targets[t.AppID]
	return ok && target.InstallationID == t.InstallationID && target.PackageDigest == t.OCIChart.PackageDigest
}

const tryonPhotos = "tryonPrivatePhotosEnabled"

func applyVideoBridgeSite(t Target, station, org string, values map[string]any) {
	paths := videoBridgePaths(t.AppID)
	if len(paths) == 0 || !matchesBridgeSite(t, station, org, "STATION_VIDEO_BRIDGE_TARGETS") {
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

func applyImagePhotoSite(t Target, station, org string, values map[string]any) {
	if matchesBridgeSite(t, station, org, "STATION_PHOTOCRAFT_SPEC_TARGETS") {
		switch t.AppID {
		case "image-mcp":
			values["photoCraftSpecEnabled"] = true
		case "photocraft":
			values["operationSpec"] = map[string]any{"enabled": true}
		}
	}
	if t.AppID == "image-mcp" && matchesBridgeSite(t, station, org, "STATION_IMAGE_TRYON_TARGETS") {
		values[tryonPhotos] = true
	}
}

func photoCraftSpecEnabled(app string, values map[string]any) bool {
	switch app {
	case "image-mcp":
		return values["photoCraftSpecEnabled"] == true
	case "photocraft":
		settings, _ := values["operationSpec"].(map[string]any)
		return settings["enabled"] == true
	}
	return false
}

func checkImagePhotoUpgrade(app string, previous, next map[string]any) error {
	if photoCraftSpecEnabled(app, previous) && !photoCraftSpecEnabled(app, next) {
		return errors.New("PhotoCraft operation metadata is active: configure the verified target package before upgrading")
	}
	if app == "image-mcp" && previous[tryonPhotos] == true && next[tryonPhotos] != true {
		return errors.New("Image private photo access is active: configure the verified target package before upgrading")
	}
	return nil
}
