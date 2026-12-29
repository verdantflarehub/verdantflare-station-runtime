package executor

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
)

func TestMuseAccountSite(t *testing.T) {
	const env = "STATION_MUSE_ACCOUNT_TARGETS"
	for _, app := range []string{"muse", "image-mcp", "video-mcp", "other"} {
		t.Run(app, func(t *testing.T) {
			site := `{"stationId":"s","organizationId":"o","targets":{"` + app + `":{"installationId":"i","packageDigest":"verified"}}}`
			for _, c := range []struct {
				site, station, org, id, digest string
				flag                           any
				ok                             bool
			}{
				{site, "s", "o", "i", "verified", false, true},
				{site, "s", "o", "i", "verified", nil, false},
				{site, "s", "o", "i", "verified", true, false},
				{site, "s", "o", "i", "verified", "false", false},
				{site, "a", "o", "i", "verified", false, false},
				{site, "s", "a", "i", "verified", false, false},
				{site, "s", "o", "a", "verified", false, false},
				{site, "s", "o", "i", "different", false, false},
				{"", "s", "o", "i", "verified", false, false},
				{"{", "s", "o", "i", "verified", false, false},
			} {
				t.Setenv(env, c.site)
				target := Target{AppID: app, InstallationID: c.id, Deployment: &appsv1.Deployment{}, OCIChart: &OCIChartMeta{PackageDigest: c.digest, Values: map[string]any{museAccountFlag: c.flag}}}
				vals := chartValues(target, c.station, c.org)
				enabled := app != "other" && c.ok
				if _, exists := vals[museAccountFlag]; exists != enabled || enabled && vals[museAccountFlag] != true {
					t.Fatal("wrong account selection")
				}
				if checkMuseAccountUpgrade(app, nil, vals) != nil {
					t.Fatal("blocked default upgrade")
				}
				if err := checkMuseAccountUpgrade(app, map[string]any{museAccountFlag: true}, vals); (err != nil) != (app != "other" && !enabled) {
					t.Fatal("lost enabled binding")
				}
			}
		})
	}
}

// Supply the three local Helm archives to exercise the actual Station renderer.
// No Kubernetes connection or installation credentials are required.
func TestMuseAccountPackages(t *testing.T) {
	root := os.Getenv("MUSE_TEST_CHART_DIR")
	if root == "" {
		t.Skip("requires packaged Muse and media charts")
	}
	const id = "00000000-0000-4000-8000-000000000001"
	for _, app := range []string{"muse", "image-mcp", "video-mcp"} {
		t.Run(app, func(t *testing.T) {
			files, err := filepath.Glob(filepath.Join(root, app+"-*.tgz"))
			if err != nil || len(files) != 1 {
				t.Fatal("expected one package")
			}
			raw, err := os.ReadFile(files[0])
			if err != nil {
				t.Fatal(err)
			}
			digest := fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
			meta, err := parseChartArchive(raw, app, "", digest)
			if err != nil {
				t.Fatal(err)
			}
			target, err := buildTargetFromOCIChart(meta, nil, app, meta.AppVersion, make([]byte, 32))
			if err != nil {
				t.Fatal(err)
			}
			target.InstallationID = id
			const env = "STATION_MUSE_ACCOUNT_TARGETS"
			site := fmt.Sprintf(`{"stationId":%q,"organizationId":%q,"targets":{%q:{"installationId":%q,"packageDigest":%q}}}`, id, id, app, id, digest)
			for _, cfg := range []string{"", site} {
				t.Setenv(env, cfg)
				values := chartValues(target, id, id)
				manifest, err := renderChart(target, values, "install")
				if err != nil {
					t.Fatal(err)
				}
				want := 0
				if cfg != "" {
					want = 1
					if app == "muse" {
						want = 2
					}
				}
				if strings.Count(manifest, "muse-installation-account") != want {
					t.Fatal("wrong account references")
				}
			}
		})
	}
}
