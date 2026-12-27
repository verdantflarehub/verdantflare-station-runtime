package executor

import (
	"fmt"
	"strings"
	"testing"
)

func TestMusicHandoffSite(t *testing.T) {
	a, b := "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64)
	raw := fmt.Sprintf(`{"stationId":"s","organizationId":"o","targets":{"music-mcp":{"installationId":"r","packageDigest":"%s"},"music-minimax-music3":{"installationId":"w","packageDigest":"%s"}}}`, a, b)
	for _, c := range []struct {
		app, id, station, org, digest, config string
		want                                  bool
	}{
		{musicReader, "r", "s", "o", a, raw, true}, {musicControl, "w", "s", "o", b, raw, true},
		{musicReader, "w", "s", "o", a, raw, false}, {musicReader, "r", "x", "o", a, raw, false},
		{musicReader, "r", "s", "x", a, raw, false}, {musicReader, "r", "s", "o", b, raw, false},
		{musicReader, "r", "s", "o", a, strings.Replace(raw, b, "", 1), false},
		{musicControl, "w", "s", "o", b, "", false}, {"other", "r", "s", "o", a, raw, false},
	} {
		t.Setenv("STATION_MUSIC3_HANDOFF_TARGETS", c.config)
		v := map[string]any{}
		applyMusicHandoffSite(Target{AppID: c.app, InstallationID: c.id, OCIChart: &OCIChartMeta{PackageDigest: c.digest}}, c.station, c.org, v)
		if (v[handoffKey] == handoffName) != c.want {
			t.Fatal(c.app, c.id, c.want)
		}
		if c.app != "other" && (checkMusicHandoffUpgrade(c.app, map[string]any{handoffKey: handoffName}, v) == nil) != c.want {
			t.Fatal("drift", c.app)
		}
	}
}
