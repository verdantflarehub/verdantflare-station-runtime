package executor

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart/loader"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

type OCIChartMeta struct {
	OCIRef         string
	ChartName      string
	ChartVersion   string
	AppVersion     string
	ManifestDigest string
	PackageDigest  string
	Description    string
	Values         map[string]any
	Package        []byte
	// ImageMigrations are approved image family changes declared by the
	// fixed package (Chart annotation verdantflare.com/image-migrations).
	ImageMigrations []ImageMigration
}

type OCIChartSource struct {
	RegistryURLs []string
	HTTPClient   *http.Client

	mu    sync.Mutex
	cache map[string]*OCIChartMeta
}

func NewOCIChartSourceFromEnv() *OCIChartSource {
	raw := strings.TrimSpace(os.Getenv("STATION_CHART_REGISTRY_URL"))
	var urls []string
	for _, part := range strings.Split(raw, ",") {
		u := strings.TrimRight(strings.TrimSpace(part), "/")
		if u != "" {
			urls = append(urls, u)
		}
	}
	for _, fallback := range []string{"https://registry.verdantflare.ai", "https://registry.verdantflarehub.com"} {
		if !containsString(urls, fallback) {
			urls = append(urls, fallback)
		}
	}
	return &OCIChartSource{
		RegistryURLs: urls,
		HTTPClient:   &http.Client{Timeout: 15 * time.Second},
	}
}

func containsString(list []string, target string) bool {
	for _, item := range list {
		if item == target {
			return true
		}
	}
	return false
}

func (s *OCIChartSource) Resolve(ctx context.Context, baseTargets map[string]Target, appID, appVersion, releaseDigest, templateDigest string) (Target, bool) {
	return s.resolve(ctx, baseTargets, appID, appVersion, releaseDigest, templateDigest, false, museSite{})
}

// Only package data is reusable. Installation bindings and workloads are
// derived from the current base on every resolution.
func cloneChartMeta(meta *OCIChartMeta) *OCIChartMeta {
	out := *meta
	out.Package = bytes.Clone(meta.Package)
	out.Values = runtime.DeepCopyJSON(meta.Values)
	out.ImageMigrations = slices.Clone(meta.ImageMigrations)
	return &out
}

func (s *OCIChartSource) resolve(ctx context.Context, baseTargets map[string]Target, appID, appVersion, releaseDigest, templateDigest string, fresh bool, site museSite) (Target, bool) {
	if s == nil || !validName(appID) || !versionPattern.MatchString(appVersion) || !appCenterDigest.MatchString(templateDigest) {
		return Target{}, false
	}
	if releaseDigest != "" && !appCenterDigest.MatchString(releaseDigest) {
		return Target{}, false
	}

	// Inspection can resolve a package without its release manifest. Execution
	// must verify the supplied manifest before reusing the package.
	cacheKey := appID + "@" + appVersion + "@" + releaseDigest + "@" + templateDigest
	var meta *OCIChartMeta
	if !fresh {
		s.mu.Lock()
		cached := s.cache[cacheKey]
		s.mu.Unlock()
		if cached != nil {
			meta = cloneChartMeta(cached)
		}
	}
	hit := meta != nil
	if !hit {
		var err error
		meta, err = s.fetchAndVerifyChart(ctx, appID, releaseDigest, templateDigest)
		if err != nil {
			return Target{}, false
		}
	}
	transport, valid := site.transport(appID, meta)
	if !valid {
		return Target{}, false
	}
	collect, ok := site.collection(appID, meta, transport)
	if !ok {
		return Target{}, false
	}
	base, hasBase := findBaseTarget(baseTargets, appID, appVersion)
	hashBytes, err := hex.DecodeString(strings.TrimPrefix(templateDigest, "sha256:"))
	if err != nil || len(hashBytes) != 32 {
		return Target{}, false
	}

	var out Target
	if hasBase {
		out = cloneTarget(base)
		out.museTransport = transport
		out.museCollect = collect
		out.AppID = appID
		out.Version = appVersion
		out.DiskBytes = 0
		out.Models = nil
		out.OCIChart = meta
		copy(out.Hash[:], hashBytes)

		image, _ := meta.Values["image"].(map[string]any)
		// An operator conversion may rename the old monolithic target. Resolve its
		// explicit control-plane Deployment from the verified package as well.
		candidate, candidateErr := buildScopedTarget(meta, baseTargets, appID, appVersion, hashBytes, transport, collect)
		if transport {
			// Check the same pin and service identity for managed and regular workloads.
			if candidateErr != nil || len(out.SubordinateDeployments) != 0 || len(candidate.SubordinateDeployments) != 0 ||
				len(base.Services) != 1 || len(candidate.Services) != 1 || !serviceCompatible(out, base.Services[0], candidate.Services[0]) ||
				!applyVerifiedImagePin(out.Deployment, candidate.Deployment, image) {
				return Target{}, false
			}
			out.Services = candidate.Services
		}
		if candidateErr == nil && candidate.Deployment.Labels[appCenterServiceLabel] == "true" {
			if base.Hash == candidate.Hash {
				preserveInstalledReplicaExpectations(&candidate, base)
			}
			out = candidate
		} else if digest, present := image["digest"]; present && digest != "" && !transport {
			if candidateErr != nil || len(out.SubordinateDeployments) != 0 ||
				!applyVerifiedImagePin(out.Deployment, candidate.Deployment, image) {
				return Target{}, false
			}
		} else if tag := extractChartImageTag(meta.Values); !transport && tag != "" {
			retagTargetImages(out.Deployment, tag)
		}
	} else {
		out, err = buildScopedTarget(meta, baseTargets, appID, appVersion, hashBytes, transport, collect)
		if err != nil {
			return Target{}, false
		}
	}

	if fresh || hit {
		return out, true
	}
	s.mu.Lock()
	if s.cache == nil {
		s.cache = map[string]*OCIChartMeta{}
	}
	s.cache[cacheKey] = cloneChartMeta(meta)
	s.mu.Unlock()

	return out, true
}

func buildTargetFromOCIChart(meta *OCIChartMeta, baseTargets map[string]Target, appID, appVersion string, hashBytes []byte) (Target, error) {
	return buildScopedTarget(meta, baseTargets, appID, appVersion, hashBytes, false, museCollection{})
}

func buildScopedTarget(meta *OCIChartMeta, baseTargets map[string]Target, appID, appVersion string, hashBytes []byte, transport bool, collect museCollection) (Target, error) {
	if meta == nil || len(meta.Package) == 0 || meta.ChartName != appID || meta.AppVersion != appVersion {
		return Target{}, errors.New("verified Chart metadata mismatch")
	}
	ns, _ := meta.Values["namespace"].(string)
	ns = strings.TrimSpace(ns)
	if !validName(ns) || ns == "default" || ns == "kube-system" || ns == "kube-public" || ns == "kube-node-lease" {
		return Target{}, errors.New("Chart namespace is missing or disallowed")
	}
	controlled := map[string]bool{}
	for _, t := range baseTargets {
		if t.Deployment != nil && validName(t.Deployment.Namespace) && t.Deployment.Namespace != "default" {
			controlled[t.Deployment.Namespace] = true
		}
	}
	if len(controlled) > 0 && !controlled[ns] {
		return Target{}, errors.New("Chart namespace is outside controlled namespaces")
	}

	ch, err := loader.LoadArchive(bytes.NewReader(meta.Package))
	if err != nil {
		return Target{}, err
	}
	if ch.Metadata == nil || ch.Metadata.Name != appID || ch.Metadata.Version != meta.ChartVersion {
		return Target{}, errors.New("verified Chart identity changed")
	}
	const placeholderID = "00000000-0000-0000-0000-000000000000"
	// Some Chart schemas reject the nil UUID as an installation ID. Use a
	// non-nil value for both client-only renders, never for the returned binding.
	const probeInstallation = "00000000-0000-4000-8000-000000000000"
	dryVals := map[string]interface{}{
		"appId":      appID,
		"appVersion": appVersion,
		"namespace":  ns,
		"station": map[string]interface{}{
			"stationId":      placeholderID,
			"organizationId": placeholderID,
			"installationId": probeInstallation,
			"templateHash":   hex.EncodeToString(hashBytes),
			"packageDigest":  meta.PackageDigest,
		},
	}
	if transport {
		dryVals[museAccountFlag] = true
		dryVals[museTransportFlag] = true
		collect.apply(dryVals)
	}
	install := action.NewInstall(new(action.Configuration))
	install.ClientOnly = true
	install.DryRun = true
	install.DisableHooks = true
	install.ReleaseName = appID
	install.Namespace = ns
	rel, err := install.Run(ch, dryVals)
	if err != nil {
		return Target{}, err
	}
	if len(rel.Hooks) != 0 {
		return Target{}, errors.New("Chart contains unsupported Helm hooks")
	}

	allowedKinds := map[string]bool{
		"Deployment":            true,
		"ServiceAccount":        true,
		"Service":               true,
		"ConfigMap":             true,
		"NetworkPolicy":         true,
		"PersistentVolumeClaim": true,
	}
	var deployments []*appsv1.Deployment
	var services []*corev1.Service
	decoder := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(rel.Manifest), 4096)
	for {
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			if err == io.EOF {
				break
			}
			return Target{}, err
		}
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		var head struct {
			Kind       string `json:"kind"`
			APIVersion string `json:"apiVersion"`
			Metadata   struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
		}
		if err := json.Unmarshal(raw, &head); err != nil {
			return Target{}, err
		}
		if !allowedKinds[head.Kind] || !validName(head.Metadata.Name) {
			return Target{}, fmt.Errorf("Chart contains unsupported resource %s/%s", head.Kind, head.Metadata.Name)
		}
		if head.Metadata.Namespace != "" && head.Metadata.Namespace != ns {
			return Target{}, fmt.Errorf("Chart resource %s is outside namespace %s", head.Metadata.Name, ns)
		}
		switch head.Kind {
		case "ServiceAccount":
			if head.APIVersion != "v1" {
				return Target{}, errors.New("invalid ServiceAccount apiVersion")
			}
		case "Deployment":
			if head.APIVersion != "apps/v1" {
				return Target{}, errors.New("Chart must render exactly one apps/v1 Deployment")
			}
			var d appsv1.Deployment
			if err := json.Unmarshal(raw, &d); err != nil {
				return Target{}, err
			}
			if d.Namespace == "" {
				d.Namespace = ns
			}
			if d.Spec.Replicas == nil {
				one := int32(1)
				d.Spec.Replicas = &one
			}
			if len(d.Spec.Template.Spec.Containers) == 0 {
				return Target{}, errors.New("Chart Deployment has no containers")
			}
			for _, c := range append(append([]corev1.Container{}, d.Spec.Template.Spec.Containers...), d.Spec.Template.Spec.InitContainers...) {
				if strings.TrimSpace(c.Name) == "" || !imagePattern.MatchString(c.Image) {
					return Target{}, fmt.Errorf("Chart container %q has invalid image %q", c.Name, c.Image)
				}
			}
			deployments = append(deployments, &d)
		case "Service":
			if head.APIVersion != "v1" || len(services) >= 32 {
				return Target{}, errors.New("Chart Service is invalid or exceeds limit")
			}
			var svc corev1.Service
			if err := json.Unmarshal(raw, &svc); err != nil {
				return Target{}, err
			}
			if svc.Namespace == "" {
				svc.Namespace = ns
			}
			services = append(services, &svc)
		}
	}
	deploy, err := chartPrimary(deployments)
	if err != nil {
		return Target{}, err
	}
	if len(deployments) > 1 || deploy.Labels[appCenterServiceLabel] == "true" {
		for _, d := range deployments {
			if err := checkOperatorDeployment(d); err != nil {
				return Target{}, err
			}
		}
	}
	if err := checkPVCRetention(rel.Manifest); err != nil {
		return Target{}, err
	}

	var subordinates []*appsv1.Deployment
	for _, d := range deployments {
		if d.Name != deploy.Name {
			subordinates = append(subordinates, d)
		}
	}

	out := Target{
		museTransport:          transport,
		museCollect:            collect,
		AppID:                  appID,
		Version:                appVersion,
		Deployment:             deploy,
		SubordinateDeployments: subordinates,
		Services:               services,
		OCIChart:               meta,
	}
	copy(out.Hash[:], hashBytes)

	if transport {
		image, _ := meta.Values["image"].(map[string]any)
		if len(subordinates) != 0 || !applyVerifiedImagePin(deploy.DeepCopy(), deploy, image) {
			return Target{}, errors.New("Muse transport requires a pinned application image")
		}
	}
	// Re-verify through HelmLifecycle's dry-run renderer and post-renderer.
	probe := cloneTarget(out)
	probe.InstallationID = probeInstallation
	if _, err := renderChart(probe, chartValues(probe, placeholderID, placeholderID), "dry-run"); err != nil {
		return Target{}, err
	}
	return out, nil
}

func findBaseTarget(baseTargets map[string]Target, appID, appVersion string) (Target, bool) {
	if exact, ok := baseTargets[appID+"@"+appVersion]; ok && exact.Deployment != nil {
		return exact, true
	}
	var best Target
	found := false
	for _, candidate := range baseTargets {
		if candidate.AppID == appID && candidate.Deployment != nil {
			if !found || candidate.Version > best.Version {
				best = candidate
				found = true
			}
		}
	}
	return best, found
}

func preserveInstalledReplicaExpectations(dst *Target, installedBase Target) {
	if dst == nil {
		return
	}
	if dst.Deployment != nil && installedBase.Deployment != nil &&
		dst.Deployment.Name == installedBase.Deployment.Name && installedBase.Deployment.Spec.Replicas != nil {
		r := *installedBase.Deployment.Spec.Replicas
		dst.Deployment.Spec.Replicas = &r
	}
	if len(installedBase.SubordinateDeployments) == 0 || len(dst.SubordinateDeployments) == 0 {
		return
	}
	byName := make(map[string]int32, len(installedBase.SubordinateDeployments))
	for _, sub := range installedBase.SubordinateDeployments {
		if sub != nil && sub.Spec.Replicas != nil {
			byName[sub.Name] = *sub.Spec.Replicas
		}
	}
	for _, sub := range dst.SubordinateDeployments {
		if sub == nil {
			continue
		}
		if r, ok := byName[sub.Name]; ok {
			val := r
			sub.Spec.Replicas = &val
		}
	}
}

func cloneTarget(t Target) Target {
	out := t
	if t.Deployment != nil {
		out.Deployment = t.Deployment.DeepCopy()
	}
	if len(t.SubordinateDeployments) > 0 {
		out.SubordinateDeployments = make([]*appsv1.Deployment, len(t.SubordinateDeployments))
		for i, d := range t.SubordinateDeployments {
			if d != nil {
				out.SubordinateDeployments[i] = d.DeepCopy()
			}
		}
	}
	if len(t.Services) > 0 {
		out.Services = make([]*corev1.Service, len(t.Services))
		for i, svc := range t.Services {
			if svc != nil {
				out.Services[i] = svc.DeepCopy()
			}
		}
	}
	if len(t.InstallationBindings) > 0 {
		out.InstallationBindings = append([]InstallationBinding(nil), t.InstallationBindings...)
	}
	return out
}

func extractChartImageTag(values map[string]any) string {
	if values == nil {
		return ""
	}
	img, ok := values["image"].(map[string]any)
	if !ok {
		return ""
	}
	tag, _ := img["tag"].(string)
	return strings.TrimSpace(tag)
}

func (s *OCIChartSource) fetchAndVerifyChart(ctx context.Context, appID, releaseDigest, packageDigest string) (*OCIChartMeta, error) {
	client := s.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	var lastErr error
	for _, baseURL := range s.RegistryURLs {
		meta, err := fetchChartFromRegistry(ctx, client, baseURL, appID, releaseDigest, packageDigest)
		if err == nil {
			return meta, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("no registry URLs configured")
	}
	return nil, lastErr
}

func fetchChartFromRegistry(ctx context.Context, client *http.Client, baseURL, appID, releaseDigest, packageDigest string) (*OCIChartMeta, error) {
	baseURL = strings.TrimRight(baseURL, "/")
	if releaseDigest != "" {
		manifestURL := fmt.Sprintf("%s/v2/charts/%s/manifests/%s", baseURL, appID, releaseDigest)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/vnd.oci.image.manifest.v1+json")
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		rawManifest, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("manifest status %d", resp.StatusCode)
		}
		sum := sha256.Sum256(rawManifest)
		if "sha256:"+hex.EncodeToString(sum[:]) != releaseDigest {
			return nil, errors.New("manifest digest mismatch")
		}
		var parsed struct {
			Layers []struct {
				Digest string `json:"digest"`
			} `json:"layers"`
		}
		if err := json.Unmarshal(rawManifest, &parsed); err != nil {
			return nil, err
		}
		layerFound := false
		for _, layer := range parsed.Layers {
			if layer.Digest == packageDigest {
				layerFound = true
				break
			}
		}
		if !layerFound {
			return nil, errors.New("package digest not found in manifest layers")
		}
	}

	blobURL := fmt.Sprintf("%s/v2/charts/%s/blobs/%s", baseURL, appID, packageDigest)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, blobURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	rawBlob, readErr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	resp.Body.Close()
	if readErr != nil {
		return nil, readErr
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("blob status %d", resp.StatusCode)
	}
	blobSum := sha256.Sum256(rawBlob)
	if "sha256:"+hex.EncodeToString(blobSum[:]) != packageDigest {
		return nil, errors.New("package digest mismatch")
	}

	return parseChartArchive(rawBlob, appID, releaseDigest, packageDigest)
}

func parseChartArchive(rawTGZ []byte, appID, releaseDigest, packageDigest string) (*OCIChartMeta, error) {
	gz, err := gzip.NewReader(bytes.NewReader(rawTGZ))
	if err != nil {
		return nil, err
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	var chartYAML, valuesYAML []byte
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		clean := path.Clean(strings.TrimPrefix(hdr.Name, "./"))
		parts := strings.SplitN(clean, "/", 2)
		if len(parts) != 2 {
			continue
		}
		rel := parts[1]
		data, err := io.ReadAll(io.LimitReader(tr, 2<<20))
		if err != nil {
			return nil, err
		}
		switch {
		case rel == "Chart.yaml":
			chartYAML = data
		case rel == "values.yaml":
			valuesYAML = data
		}
	}
	if len(chartYAML) == 0 {
		return nil, errors.New("Chart.yaml missing from archive")
	}
	var chartMeta map[string]any
	if err := yaml.Unmarshal(chartYAML, &chartMeta); err != nil {
		return nil, err
	}
	name, _ := chartMeta["name"].(string)
	ver, _ := chartMeta["version"].(string)
	appVer, _ := chartMeta["appVersion"].(string)
	desc, _ := chartMeta["description"].(string)
	if strings.TrimSpace(name) != appID || strings.TrimSpace(ver) == "" {
		return nil, errors.New("chart identity mismatch")
	}
	migrations, err := chartImageMigrations(chartMeta)
	if err != nil {
		return nil, err
	}
	var values map[string]any
	if len(valuesYAML) > 0 {
		_ = yaml.Unmarshal(valuesYAML, &values)
	}
	if values == nil {
		values = map[string]any{}
	}
	return &OCIChartMeta{
		OCIRef:          "oci://registry.verdantflare.ai/charts/" + appID,
		ChartName:       strings.TrimSpace(name),
		ChartVersion:    strings.TrimSpace(ver),
		AppVersion:      strings.TrimSpace(appVer),
		ManifestDigest:  releaseDigest,
		PackageDigest:   packageDigest,
		Description:     strings.TrimSpace(desc),
		Values:          values,
		Package:         append([]byte(nil), rawTGZ...),
		ImageMigrations: migrations,
	}, nil
}

// For a single-service package, keep the installed workload and copy only
// the exact app image proved by both the Chart values and the dry run.
func applyVerifiedImagePin(base, rendered *appsv1.Deployment, image map[string]any) bool {
	repo, _ := image["repository"].(string)
	tag, _ := image["tag"].(string)
	digest, _ := image["digest"].(string)
	if repo == "" || tag == "" || !appCenterDigest.MatchString(digest) ||
		base == nil || rendered == nil || base.Namespace != rendered.Namespace || base.Name != rendered.Name ||
		!compareUpgradeContainerPairs(base, rendered, true, nil, true) {
		return false
	}
	want := repo + ":" + tag + "@" + digest
	current, next := &base.Spec.Template.Spec, &rendered.Spec.Template.Spec
	var updates []*corev1.Container
	var additions [2][]corev1.Container
	for group, pair := range [][2][]corev1.Container{
		{current.Containers, next.Containers},
		{current.InitContainers, next.InitContainers},
	} {
		refs := make(map[string]string, len(pair[1]))
		for _, c := range pair[1] {
			refs[c.Name] = c.Image
		}
		for i := range pair[0] {
			c := &pair[0][i]
			ref := refs[c.Name]
			delete(refs, c.Name)
			if ref == want {
				updates = append(updates, c)
			} else if ref != c.Image {
				return false
			}
		}
		// Keep the installed settings. Helm supplies the new container spec
		// from the verified package, only its identity is needed here.
		for _, c := range pair[1] {
			if _, added := refs[c.Name]; added {
				if c.Image != want {
					return false
				}
				additions[group] = append(additions[group], corev1.Container{Name: c.Name, Image: want})
			}
		}
		if group == 0 && len(updates) == 0 {
			return false
		}
	}
	for _, c := range updates {
		c.Image = want
	}
	current.Containers = append(current.Containers, additions[0]...)
	current.InitContainers = append(current.InitContainers, additions[1]...)
	return true
}

// retagTargetImages moves the application containers to the Chart image tag.
// Init containers that reuse an application image (for example a
// state-directory preparer) follow the same tag; any other init image keeps its
// own fixed reference.
func retagTargetImages(d *appsv1.Deployment, tag string) {
	retag := func(image string) string {
		if colon := strings.LastIndexByte(image, ':'); colon > strings.LastIndexByte(image, '/') {
			return image[:colon+1] + tag
		}
		return image
	}
	appImages := map[string]bool{}
	for i := range d.Spec.Template.Spec.Containers {
		c := &d.Spec.Template.Spec.Containers[i]
		appImages[c.Image] = true
		c.Image = retag(c.Image)
	}
	for i := range d.Spec.Template.Spec.InitContainers {
		c := &d.Spec.Template.Spec.InitContainers[i]
		if appImages[c.Image] {
			c.Image = retag(c.Image)
		}
	}
}
