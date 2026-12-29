package executor

import (
	"context"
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
	t.Setenv("STATION_MUSE_TRANSPORT_TARGETS", "")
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
	t.Setenv("STATION_MUSE_TRANSPORT_TARGETS", "")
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
			testMuseTransportPackage(t, meta, id, site)
		})
	}
}

func testMuseTransportPackage(t *testing.T, meta *OCIChartMeta, id, config string) {
	app, version, digest := meta.ChartName, meta.AppVersion, meta.PackageDigest
	key := app + "@" + version
	source := &OCIChartSource{cache: map[string]*OCIChartMeta{key + "@@" + digest: meta}}
	scope := museSite{id, id, id}
	resolve := func(base map[string]Target, site museSite) (Target, bool) {
		return source.resolve(context.Background(), base, app, version, "", digest, false, site)
	}
	const env = "STATION_MUSE_TRANSPORT_TARGETS"
	const imageEnv = "STATION_MUSE_IMAGE_COLLECTION_TARGETS"
	const videoEnv = "STATION_MUSE_VIDEO_COLLECTION_TARGETS"
	t.Setenv(imageEnv, "")
	t.Setenv(videoEnv, "")
	t.Setenv(env, config)
	t.Setenv("STATION_MUSE_ACCOUNT_TARGETS", "")
	if _, ok := resolve(nil, scope); ok {
		t.Fatal("transport without account")
	}
	t.Setenv("STATION_MUSE_ACCOUNT_TARGETS", config)
	for _, wrong := range []museSite{{"other", id, id}, {id, "other", id}, {id, id, "other"}} {
		if got, ok := resolve(nil, wrong); !ok || got.museTransport {
			t.Fatal("site isolation")
		}
	}
	t.Setenv(env, strings.ReplaceAll(config, digest, "sha256:"+strings.Repeat("f", 64)))
	if got, ok := resolve(nil, scope); !ok || got.museTransport {
		t.Fatal("wrong package")
	}
	t.Setenv(env, config)
	for _, choice := range []museCollection{{image: true}, {video: true}, {image: true, video: true}} {
		t.Setenv(imageEnv, "")
		t.Setenv(videoEnv, "")
		if choice.image {
			t.Setenv(imageEnv, config)
		}
		if choice.video {
			t.Setenv(videoEnv, config)
		}
		want := museCollection{image: choice.image && app != "video-mcp", video: choice.video && app != "image-mcp"}
		if want != (museCollection{}) {
			t.Setenv(env, "")
			if _, ok := resolve(nil, scope); ok {
				t.Fatal("collection without private transport")
			}
			t.Setenv(env, config)
		}
		selected, ok := resolve(nil, scope)
		if !ok || selected.museCollect != want {
			t.Fatal("wrong collection target", app, choice)
		}
		selected.InstallationID = id
		vals := chartValues(selected, id, id)
		output, err := renderChart(selected, vals, "install")
		if err != nil {
			t.Fatal(err)
		}
		for domain, enabled := range map[string]bool{"IMAGE": want.image, "VIDEO": want.video} {
			if strings.Contains(output, "MUSE_"+domain+"_COLLECT_TOKEN") != enabled {
				t.Fatal("unexpected collection role", domain)
			}
		}
		if strings.Contains(output, "MUSE_PROXY_COLLECT_PORT") != (app != "muse" && want != (museCollection{})) {
			t.Fatal("wrong proxy selection")
		}
		if want != (museCollection{}) && checkMuseAccountUpgrade(app, vals, map[string]any{museAccountFlag: true, museTransportFlag: true}) == nil {
			t.Fatal("lost collection")
		}
	}
	target, ok := resolve(nil, scope)
	if !ok || !target.museTransport || len(target.Deployment.Spec.Template.Spec.Containers) != map[string]int{"muse": 2, "image-mcp": 5, "video-mcp": 4}[app] {
		t.Fatal("transport target", app)
	}
	target.InstallationID = id
	values := chartValues(target, id, id)
	manifest, err := renderChart(target, values, "install")
	if err != nil {
		t.Fatal(err)
	}
	if checkMuseAccountUpgrade(app, values, map[string]any{museAccountFlag: true}) == nil {
		t.Fatal("lost transport")
	}
	bad := cloneTarget(target)
	bad.Services[0].Name = "other"
	if checkChartManifest(bad, manifest, values) == nil {
		t.Fatal("changed service")
	}
	bad = cloneTarget(target)
	for i, p := range bad.Services[0].Spec.Ports {
		if p.Name == "orders" || p.Name == "muse-tls" {
			bad.Services[0].Spec.Ports[i].Port = 9999
		}
	}
	if validMuseService(app, bad.Services[0]) {
		t.Fatal("changed service port")
	}
	bad = cloneTarget(target)
	bad.Deployment.Spec.Template.Spec.Containers[0].Image = "other"
	if checkChartManifest(bad, manifest, values) == nil {
		t.Fatal("changed image")
	}
	raw, err := encodeAppCenterTarget(target)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := decodeAppCenterTarget(raw, app, version, target.Hash[:])
	if err != nil || !stored.museTransport || stored.museCollect != target.museCollect {
		t.Fatal("lost binding", err)
	}
	restored, ok := resolve(map[string]Target{key: stored}, scope)
	if !ok || !restored.museTransport || restored.museCollect != stored.museCollect {
		t.Fatal("restore")
	}
	restored.InstallationID = id
	if _, err := renderChart(restored, chartValues(restored, id, id), "upgrade"); err != nil {
		t.Fatal(err)
	}
	base, ok := resolve(nil, museSite{})
	if !ok || base.museTransport {
		t.Fatal("cache contamination")
	}
	if app != "muse" {
		if _, ok := resolve(map[string]Target{key: base}, scope); ok {
			t.Fatal("added containers without a version advance")
		}
	}
	old := base.Deployment.Spec.Template.Spec.Containers
	for i := range old {
		family, _, valid := stableImageVersion(strings.Split(old[i].Image, "@")[0])
		if !valid {
			t.Fatal("invalid image family")
		}
		old[i].Image = family + "0.0.1@sha256:" + strings.Repeat("a", 64)
	}
	renamed := cloneTarget(base)
	renamed.Services[0].Name = "other"
	if _, ok := resolve(map[string]Target{key: renamed}, scope); ok {
		t.Fatal("accepted a different Service")
	}
	upgraded, ok := resolve(map[string]Target{key: base}, scope)
	if !ok || !sameImages(upgraded.Deployment, target.Deployment) {
		t.Fatal("upgrade from old image", old[0].Image)
	}
}
