package executor

import (
	"encoding/json"
	"errors"
	"os"
	"regexp"
)

const (
	musicControl = "music-minimax-music3"
	musicReader  = "music-mcp"
	handoffKey   = "music3HandoffClaim"
	handoffName  = "music3-handoff"
)

var musicPackage = regexp.MustCompile("^sha256:[0-9a-f]{64}$")

// The site supplies two package pins, never a path or claim name.
func applyMusicHandoffSite(t Target, station, org string, values map[string]any) {
	if t.AppID != musicControl && t.AppID != musicReader {
		return
	}
	if station == "" || org == "" || t.OCIChart == nil {
		return
	}
	var site bridgeSite
	if json.Unmarshal([]byte(os.Getenv("STATION_MUSIC3_HANDOFF_TARGETS")), &site) != nil ||
		site.StationID != station || site.OrganizationID != org || len(site.Targets) != 2 {
		return
	}
	w, r := site.Targets[musicControl], site.Targets[musicReader]
	if w.InstallationID == "" || r.InstallationID == "" || w.InstallationID == r.InstallationID ||
		!musicPackage.MatchString(w.PackageDigest) || !musicPackage.MatchString(r.PackageDigest) || w.PackageDigest == r.PackageDigest {
		return
	}
	pin := site.Targets[t.AppID]
	if pin.InstallationID == t.InstallationID && pin.PackageDigest == t.OCIChart.PackageDigest {
		values[handoffKey] = handoffName
	}
}

func checkMusicHandoffUpgrade(app string, previous, next map[string]any) error {
	if app != musicReader && app != musicControl {
		return nil
	}
	if old := previous[handoffKey]; old != nil && old != "" && (old != handoffName || next[handoffKey] != handoffName) {
		return errors.New("Music3 handoff binding changed: verify both installation and package pins")
	}
	return nil
}
