package executor

import "testing"

func TestImagePhotoSite(t *testing.T) {
	const env = "STATION_IMAGE_TRYON_TARGETS"
	t.Setenv(env, `{"stationId":"s","organizationId":"o","targets":{"image-mcp":{"installationId":"i","packageDigest":"verified"}}}`)
	for _, c := range []struct {
		app, station, org, installation, digest string
		enabled                                 bool
	}{
		{"image-mcp", "s", "o", "i", "verified", true},
		{"image-mcp", "other", "o", "i", "verified", false},
		{"image-mcp", "s", "other", "i", "verified", false},
		{"image-mcp", "s", "o", "other", "verified", false},
		{"image-mcp", "s", "o", "i", "other", false},
		{"video-mcp", "s", "o", "i", "verified", false},
	} {
		vals := map[string]any{}
		applyImagePhotoSite(Target{AppID: c.app, InstallationID: c.installation, OCIChart: &OCIChartMeta{PackageDigest: c.digest}}, c.station, c.org, vals)
		if (vals[tryonPhotos] == true) != c.enabled || (!c.enabled && len(vals) != 0) {
			t.Fatal(c)
		}
		err := checkImagePhotoUpgrade(c.app, map[string]any{tryonPhotos: true}, vals)
		if (err != nil) != (c.app == "image-mcp" && !c.enabled) {
			t.Fatal(c)
		}
	}
}
