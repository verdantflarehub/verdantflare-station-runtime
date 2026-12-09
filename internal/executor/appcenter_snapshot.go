package executor

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/google/uuid"
	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	appSnapshotNamespace      = "verdantflare-app"
	appSnapshotSchemaVersion  = 1
	maxSnapshotJSONBytes      = 1 << 20 // 1 MiB
	maxHelmReleaseDecodeBytes = 16 << 20
	defaultSnapshotEtcdURL    = "http://etcd.verdantflare-station.svc.cluster.local:2379"
	etcdChannelPrefix         = "/verdantflare/channels/v1/"
	etcdMCPServicesPrefix     = "/verdantflare/mcp/services/"
	maxEtcdHTTPResponseBytes  = 2 << 20
)

var (
	snapshotAppIDPattern  = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	snapshotHex64Pattern  = regexp.MustCompile(`^[a-f0-9]{64}$`)
	manifestDocSplitRe    = regexp.MustCompile(`(?m)^---\s*$`)
	manifestKindRe        = regexp.MustCompile(`(?m)^kind:\s*["']?([^\s"']+)["']?\s*$`)
	manifestMetadataRe    = regexp.MustCompile(`(?m)^metadata:\s*\n((?:[ \t]+.*\n?)*)`)
	manifestMetaNameRe    = regexp.MustCompile(`(?m)^[ \t]+name:\s*["']?([^\s"']+)["']?\s*$`)
	validSnapshotCategory = map[string]bool{
		"":        true,
		"channel": true,
		"mcp":     true,
		"system":  true,
		"model":   true,
	}
)

// SnapshotKubernetesReader is a strictly narrowed read-only Kubernetes surface
// for SnapshotApp. It exposes only Get/List methods and never holds Helm write
// clients, mutating verbs, or Pod exec capability.
type SnapshotKubernetesReader interface {
	ListSecrets(ctx context.Context, namespace, labelSelector string) (*corev1.SecretList, error)
	GetDeployment(ctx context.Context, namespace, name string) (*appsv1.Deployment, error)
	ListPods(ctx context.Context, namespace, labelSelector string) (*corev1.PodList, error)
	GetPVC(ctx context.Context, namespace, name string) (*corev1.PersistentVolumeClaim, error)
}

type kubernetesSnapshotReader struct {
	client kubernetes.Interface
}

func NewSnapshotKubernetesReader(client kubernetes.Interface) SnapshotKubernetesReader {
	if client == nil {
		return nil
	}
	return kubernetesSnapshotReader{client: client}
}

func (r kubernetesSnapshotReader) ListSecrets(ctx context.Context, namespace, labelSelector string) (*corev1.SecretList, error) {
	return r.client.CoreV1().Secrets(namespace).List(ctx, metav1.ListOptions{LabelSelector: labelSelector})
}

func (r kubernetesSnapshotReader) GetDeployment(ctx context.Context, namespace, name string) (*appsv1.Deployment, error) {
	return r.client.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
}

func (r kubernetesSnapshotReader) ListPods(ctx context.Context, namespace, labelSelector string) (*corev1.PodList, error) {
	return r.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: labelSelector})
}

func (r kubernetesSnapshotReader) GetPVC(ctx context.Context, namespace, name string) (*corev1.PersistentVolumeClaim, error) {
	return r.client.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
}

func (k *Kubernetes) SnapshotReader() SnapshotKubernetesReader {
	if k == nil || k.Client == nil {
		return nil
	}
	return NewSnapshotKubernetesReader(k.Client)
}

// SnapshotApp collects a controlled, sanitized, read-only snapshot of an
// installed application in the managed verdantflare-app namespace.
func (s *Service) SnapshotApp(ctx context.Context, in *pb.AppSnapshotRequest) (*pb.AppSnapshotResponse, error) {
	if err := s.validateSnapshotRequest(in); err != nil {
		return nil, err
	}
	reader := s.resolveSnapshotReader()
	if reader == nil {
		return nil, status.Error(codes.Unavailable, "Snapshot reader unavailable")
	}
	probe := defaultChannelActivityProbe()
	if s.SnapshotProbe != nil {
		probe = *s.SnapshotProbe
	}
	etcdClient := s.SnapshotEtcd
	if etcdClient == nil {
		etcdClient = defaultEtcdSnapshotClient()
	}
	nowFn := s.SnapshotNow
	if nowFn == nil {
		nowFn = time.Now
	}

	takenAt := nowFn().UTC().Format(time.RFC3339)
	payload, err := collectAppSnapshot(ctx, reader, probe, etcdClient, in, takenAt)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, status.Error(codes.Internal, "Failed to encode application snapshot")
	}
	if len(raw) > maxSnapshotJSONBytes {
		return nil, status.Error(codes.ResourceExhausted, "Application snapshot exceeds size limit")
	}
	return &pb.AppSnapshotResponse{
		SchemaVersion: appSnapshotSchemaVersion,
		TakenAt:       takenAt,
		SnapshotJson:  raw,
	}, nil
}

func (s *Service) resolveSnapshotReader() SnapshotKubernetesReader {
	if s.SnapshotReader != nil {
		return s.SnapshotReader
	}
	if k, ok := s.Driver.(*Kubernetes); ok && k != nil {
		return k.SnapshotReader()
	}
	return nil
}

func (s *Service) validateSnapshotRequest(in *pb.AppSnapshotRequest) error {
	invalid := status.Error(codes.InvalidArgument, "Invalid snapshot request")
	if in == nil || proto.Size(in) > 4096 || len(in.ProtoReflect().GetUnknown()) != 0 ||
		in.SchemaVersion != appSnapshotSchemaVersion || !snapshotAppIDPattern.MatchString(in.AppId) ||
		!validSnapshotCategory[in.CategoryHint] || len(in.AppVersion) > 64 {
		return invalid
	}
	for _, value := range []string{in.OrganizationId, in.StationId, in.InstallationId} {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil || id.String() != value {
			return invalid
		}
	}
	if in.StationId != s.StationID {
		return status.Error(codes.PermissionDenied, "Station mismatch")
	}
	if in.TemplateDigest != "" {
		if _, ok := normalizeSnapshotDigest(in.TemplateDigest); !ok {
			return invalid
		}
	}
	return nil
}

func normalizeSnapshotDigest(raw string) (string, bool) {
	trimmed := strings.TrimSpace(strings.ToLower(raw))
	if trimmed == "" {
		return "", false
	}
	if strings.HasPrefix(trimmed, "sha256:") {
		hexPart := trimmed[len("sha256:"):]
		if snapshotHex64Pattern.MatchString(hexPart) {
			return "sha256:" + hexPart, true
		}
		return "", false
	}
	if snapshotHex64Pattern.MatchString(trimmed) {
		return "sha256:" + trimmed, true
	}
	return "", false
}

// ---------- snapshot payload types ----------

type appSnapshotDocument struct {
	SchemaVersion  int                     `json:"schemaVersion"`
	App            string                  `json:"app"`
	InstallationID string                  `json:"installationId"`
	Category       string                  `json:"category"`
	Namespace      string                  `json:"namespace"`
	Workload       string                  `json:"workload"`
	Replicas       int                     `json:"replicas"`
	Deployment     *snapshotDeployment     `json:"deployment"`
	TakenAt        string                  `json:"takenAt"`
	Helm           *snapshotHelmState      `json:"helm"`
	Pods           []snapshotPodState      `json:"pods"`
	WorkloadRefs   snapshotWorkloadRefs    `json:"workloadRefs"`
	Activity       map[string]any          `json:"activity"`
	Registry       map[string]any          `json:"registry"`
}

type snapshotDeployment struct {
	Name          string  `json:"name"`
	Replicas      int     `json:"replicas"`
	ReadyReplicas int     `json:"readyReplicas"`
	Image         *string `json:"image"`
}

type snapshotPodState struct {
	Name        string  `json:"name"`
	Image       string  `json:"image"`
	ImageDigest *string `json:"imageDigest"`
	Ready       bool    `json:"ready"`
	Restarts    int32   `json:"restarts"`
}

type snapshotWorkloadRefs struct {
	PVCs    []snapshotPVCRef `json:"pvcs"`
	Secrets []string         `json:"secrets"`
}

type snapshotPVCRef struct {
	Name     string  `json:"name"`
	Phase    *string `json:"phase"`
	Capacity *string `json:"capacity"`
}

type snapshotStudioDeclarations struct {
	Dashboard           bool    `json:"dashboard"`
	Navigation          bool    `json:"navigation"`
	DashboardAppVersion *string `json:"dashboardAppVersion,omitempty"`
	NavigationEntry     *string `json:"navigationEntry,omitempty"`
	NavigationChildren  *int    `json:"navigationChildren,omitempty"`
}

type snapshotHelmRevision struct {
	Revision      int     `json:"revision"`
	Status        string  `json:"status"`
	Chart         *string `json:"chart"`
	AppVersion    *string `json:"appVersion"`
	Updated       *string `json:"updated"`
	StationBound  bool    `json:"stationBound"`
	PackageDigest *string `json:"packageDigest"`
}

type snapshotHelmState struct {
	Revision             int                         `json:"revision"`
	Status               string                      `json:"status"`
	Chart                *string                     `json:"chart"`
	AppVersion           *string                     `json:"appVersion"`
	Updated              *string                     `json:"updated"`
	StationBound         bool                        `json:"stationBound"`
	PackageDigest        *string                     `json:"packageDigest"`
	Deployment           *string                     `json:"deployment"`
	Studio               *snapshotStudioDeclarations `json:"studio"`
	ActivityDeclared     bool                        `json:"activityDeclared"`
	DeclaredCapabilities *int                        `json:"declaredCapabilities"`
	ValuesSha256         string                      `json:"valuesSha256"`
	History              []snapshotHelmRevision      `json:"history"`
}

// ---------- Helm release decoding ----------

type decodedHelmRelease struct {
	Name     string          `json:"name"`
	Version  int             `json:"version"`
	Manifest string          `json:"manifest"`
	Config   json.RawMessage `json:"config"`
	Info     *struct {
		LastDeployed string `json:"last_deployed"`
	} `json:"info"`
	Chart *struct {
		Metadata *struct {
			Version    string `json:"version"`
			AppVersion string `json:"appVersion"`
		} `json:"metadata"`
		Files []struct {
			Name string `json:"name"`
			Data []byte `json:"data"`
		} `json:"files"`
	} `json:"chart"`
}

type helmStationBinding struct {
	StationID      string `json:"stationId"`
	OrganizationID string `json:"organizationId"`
	InstallationID string `json:"installationId"`
	TemplateHash   string `json:"templateHash"`
	PackageDigest  string `json:"packageDigest"`
}

type helmSecretEntry struct {
	revision int
	status   string
	secret   corev1.Secret
	rel      *decodedHelmRelease
	binding  helmStationBinding
}

func decodeHelmReleaseSecret(secret corev1.Secret) (*decodedHelmRelease, helmStationBinding, error) {
	rawField, ok := secret.Data["release"]
	if !ok || len(rawField) == 0 {
		return nil, helmStationBinding{}, errors.New("helm secret missing release field")
	}
	decoded, err := base64.StdEncoding.DecodeString(string(rawField))
	if err != nil {
		return nil, helmStationBinding{}, errors.New("helm secret base64 decode failed")
	}
	var jsonBytes []byte
	if len(decoded) >= 3 && decoded[0] == 0x1f && decoded[1] == 0x8b && decoded[2] == 0x08 {
		gz, err := gzip.NewReader(bytes.NewReader(decoded))
		if err != nil {
			return nil, helmStationBinding{}, errors.New("helm secret gzip header invalid")
		}
		defer gz.Close()
		jsonBytes, err = io.ReadAll(io.LimitReader(gz, maxHelmReleaseDecodeBytes+1))
		if err != nil || len(jsonBytes) > maxHelmReleaseDecodeBytes {
			return nil, helmStationBinding{}, errors.New("helm secret gzip payload unreadable")
		}
	} else {
		if len(decoded) > maxHelmReleaseDecodeBytes {
			return nil, helmStationBinding{}, errors.New("helm secret payload exceeds limit")
		}
		jsonBytes = decoded
	}
	var rel decodedHelmRelease
	if err := json.Unmarshal(jsonBytes, &rel); err != nil {
		return nil, helmStationBinding{}, errors.New("helm release JSON invalid")
	}
	var configWrapper struct {
		Station helmStationBinding `json:"station"`
	}
	if len(rel.Config) > 0 && string(bytes.TrimSpace(rel.Config)) != "null" {
		_ = json.Unmarshal(rel.Config, &configWrapper)
	}
	return &rel, configWrapper.Station, nil
}

func collectAppSnapshot(
	ctx context.Context,
	reader SnapshotKubernetesReader,
	probe channelActivityProbe,
	etcdClient *etcdSnapshotClient,
	in *pb.AppSnapshotRequest,
	takenAt string,
) (*appSnapshotDocument, error) {
	secretList, err := reader.ListSecrets(ctx, appSnapshotNamespace, fmt.Sprintf("owner=helm,name=%s", in.AppId))
	if err != nil {
		return nil, status.Error(codes.Unavailable, "Helm release observation unavailable")
	}
	entries := make([]helmSecretEntry, 0, len(secretList.Items))
	seenRevisions := map[int]bool{}
	duplicateRevision := false
	for _, secret := range secretList.Items {
		if secret.Labels["name"] != in.AppId {
			continue
		}
		rev, convErr := strconv.Atoi(secret.Labels["version"])
		if convErr != nil || rev <= 0 {
			continue
		}
		if seenRevisions[rev] {
			duplicateRevision = true
		}
		seenRevisions[rev] = true
		rel, binding, decErr := decodeHelmReleaseSecret(secret)
		if decErr != nil {
			return nil, status.Error(codes.FailedPrecondition, "Helm release metadata is unreadable")
		}
		entries = append(entries, helmSecretEntry{
			revision: rev,
			status:   secret.Labels["status"],
			secret:   secret,
			rel:      rel,
			binding:  binding,
		})
	}
	if len(entries) == 0 {
		return nil, status.Error(codes.NotFound, "Application Helm release not found")
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].revision != entries[j].revision {
			return entries[i].revision < entries[j].revision
		}
		return entries[i].secret.Name < entries[j].secret.Name
	})
	latest := entries[len(entries)-1]

	// Verify installation ownership and template digest binding (4 branches).
	if err := verifySnapshotBinding(in, latest, duplicateRevision); err != nil {
		return nil, err
	}

	helmState, actDecl, actDeclErr, err := buildSnapshotHelmState(in.AppId, entries)
	if err != nil {
		return nil, status.Error(codes.Internal, "Failed to summarize Helm release state")
	}

	category := inferSnapshotCategory(in.AppId, helmState, in.CategoryHint)
	workload := defaultSnapshotWorkload(in.AppId, category, helmState)

	deploySummary, deployObj, err := collectSnapshotDeployment(ctx, reader, appSnapshotNamespace, workload)
	if err != nil {
		return nil, err
	}
	pods, rawPods, err := collectSnapshotPods(ctx, reader, appSnapshotNamespace, workload, deployObj)
	if err != nil {
		return nil, err
	}
	replicas := len(pods)
	if deploySummary != nil {
		replicas = deploySummary.Replicas
	}
	refs, err := collectSnapshotWorkloadRefs(ctx, reader, appSnapshotNamespace, rawPods, deployObj)
	if err != nil {
		return nil, err
	}
	activity := collectSnapshotActivity(ctx, in.AppId, appSnapshotNamespace, actDecl, actDeclErr, replicas, pods, probe)
	registry := collectSnapshotRegistry(ctx, in.AppId, category, helmState, etcdClient)

	return &appSnapshotDocument{
		SchemaVersion:  appSnapshotSchemaVersion,
		App:            in.AppId,
		InstallationID: in.InstallationId,
		Category:       category,
		Namespace:      appSnapshotNamespace,
		Workload:       workload,
		Replicas:       replicas,
		Deployment:     deploySummary,
		TakenAt:        takenAt,
		Helm:           helmState,
		Pods:           pods,
		WorkloadRefs:   refs,
		Activity:       activity,
		Registry:       registry,
	}, nil
}

func verifySnapshotBinding(in *pb.AppSnapshotRequest, latest helmSecretEntry, duplicateRevision bool) error {
	b := latest.binding
	hasBinding := b.OrganizationID != "" || b.StationID != "" || b.InstallationID != ""
	reqDigest, hasReqDigest := normalizeSnapshotDigest(in.TemplateDigest)

	if hasBinding {
		if b.OrganizationID != in.OrganizationId || b.StationID != in.StationId || b.InstallationID != in.InstallationId {
			return status.Error(codes.FailedPrecondition, "Snapshot installation binding mismatch")
		}
		if hasReqDigest {
			pkgDigest, hasPkg := normalizeSnapshotDigest(b.PackageDigest)
			tplDigest, hasTpl := normalizeSnapshotDigest(b.TemplateHash)
			if (!hasPkg || pkgDigest != reqDigest) && (!hasTpl || tplDigest != reqDigest) {
				return status.Error(codes.FailedPrecondition, "Snapshot template digest binding mismatch")
			}
		}
		return nil
	}
	if hasReqDigest {
		return status.Error(codes.FailedPrecondition, "Unbound Helm release cannot satisfy template digest binding")
	}
	if duplicateRevision || (latest.rel.Name != "" && latest.rel.Name != in.AppId) {
		return status.Error(codes.FailedPrecondition, "Ambiguous unbound Helm release")
	}
	return nil
}

func buildSnapshotHelmState(appID string, entries []helmSecretEntry) (*snapshotHelmState, *channelActivityDeclaration, error, error) {
	latest := entries[len(entries)-1]
	latestSummary := summarizeHelmEntry(latest)

	startIdx := 0
	if len(entries) > 5 {
		startIdx = len(entries) - 5
	}
	history := make([]snapshotHelmRevision, 0, len(entries)-startIdx)
	for _, e := range entries[startIdx:] {
		history = append(history, summarizeHelmEntry(e))
	}

	channelYAML := extractChartFile(latest.rel, "channel.yaml")
	actDecl, actDeclErr := parseChannelActivityYAML(channelYAML)

	deployments := extractRenderedDeployments(latest.rel.Manifest)
	chosenDeploy := extractPrimaryRenderedDeployment(latest.rel.Manifest)
	if chosenDeploy == nil {
		for _, d := range deployments {
			if strings.Contains(d, appID) {
				name := d
				chosenDeploy = &name
				break
			}
		}
	}
	if chosenDeploy == nil && len(deployments) > 0 {
		name := deployments[0]
		chosenDeploy = &name
	}

	var declaredCaps *int
	if channelYAML != nil {
		c := strings.Count(string(channelYAML), "- capability_id:")
		declaredCaps = &c
	}

	valuesHash, err := pythonValuesSHA256(latest.rel.Config)
	if err != nil {
		return nil, nil, nil, err
	}

	state := &snapshotHelmState{
		Revision:             latestSummary.Revision,
		Status:               latestSummary.Status,
		Chart:                latestSummary.Chart,
		AppVersion:           latestSummary.AppVersion,
		Updated:              latestSummary.Updated,
		StationBound:         latestSummary.StationBound,
		PackageDigest:        latestSummary.PackageDigest,
		Deployment:           chosenDeploy,
		Studio:               extractStudioDeclarations(latest.rel),
		ActivityDeclared:     actDecl != nil,
		DeclaredCapabilities: declaredCaps,
		ValuesSha256:         valuesHash,
		History:              history,
	}
	return state, actDecl, actDeclErr, nil
}

func summarizeHelmEntry(e helmSecretEntry) snapshotHelmRevision {
	var chartVer, appVer, updated, pkgDigest *string
	if e.rel != nil && e.rel.Chart != nil && e.rel.Chart.Metadata != nil {
		if e.rel.Chart.Metadata.Version != "" {
			v := e.rel.Chart.Metadata.Version
			chartVer = &v
		}
		if e.rel.Chart.Metadata.AppVersion != "" {
			v := e.rel.Chart.Metadata.AppVersion
			appVer = &v
		}
	}
	if e.rel != nil && e.rel.Info != nil && e.rel.Info.LastDeployed != "" {
		v := e.rel.Info.LastDeployed
		updated = &v
	}
	if e.binding.PackageDigest != "" {
		v := e.binding.PackageDigest
		pkgDigest = &v
	}
	return snapshotHelmRevision{
		Revision:      e.revision,
		Status:        e.status,
		Chart:         chartVer,
		AppVersion:    appVer,
		Updated:       updated,
		StationBound:  e.binding.InstallationID != "",
		PackageDigest: pkgDigest,
	}
}

func extractChartFile(rel *decodedHelmRelease, name string) []byte {
	if rel == nil || rel.Chart == nil {
		return nil
	}
	for _, f := range rel.Chart.Files {
		if f.Name == name {
			return f.Data
		}
	}
	return nil
}

func extractRenderedDeployments(manifest string) []string {
	if manifest == "" {
		return nil
	}
	var names []string
	seen := map[string]bool{}
	for _, doc := range manifestDocSplitRe.Split(manifest, -1) {
		km := manifestKindRe.FindStringSubmatch(doc)
		if len(km) < 2 || km[1] != "Deployment" {
			continue
		}
		meta := manifestMetadataRe.FindStringSubmatch(doc)
		if len(meta) < 2 {
			continue
		}
		nm := manifestMetaNameRe.FindStringSubmatch(meta[1])
		if len(nm) < 2 {
			continue
		}
		name := strings.TrimSpace(nm[1])
		if name != "" && !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	return names
}

func extractPrimaryRenderedDeployment(manifest string) *string {
	if manifest == "" {
		return nil
	}
	for _, doc := range manifestDocSplitRe.Split(manifest, -1) {
		km := manifestKindRe.FindStringSubmatch(doc)
		if len(km) < 2 || km[1] != "Deployment" {
			continue
		}
		meta := manifestMetadataRe.FindStringSubmatch(doc)
		if len(meta) < 2 || !strings.Contains(meta[1], "verdantflare.ai/appcenter-service") {
			continue
		}
		if !regexp.MustCompile(`(?m)verdantflare\.ai/appcenter-service:\s*["']?true["']?\s*$`).MatchString(meta[1]) {
			continue
		}
		nm := manifestMetaNameRe.FindStringSubmatch(meta[1])
		if len(nm) >= 2 {
			name := strings.TrimSpace(nm[1])
			if name != "" {
				return &name
			}
		}
	}
	return nil
}

func extractStudioDeclarations(rel *decodedHelmRelease) *snapshotStudioDeclarations {
	dashRaw := extractChartFile(rel, "studio/dashboard-declaration.json")
	navRaw := extractChartFile(rel, "studio/navigation-declaration.json")
	if dashRaw == nil && navRaw == nil {
		return nil
	}
	info := &snapshotStudioDeclarations{
		Dashboard:  dashRaw != nil,
		Navigation: navRaw != nil,
	}
	if len(dashRaw) > 0 {
		var dash struct {
			AppVersion *string `json:"appVersion"`
		}
		if json.Unmarshal(dashRaw, &dash) == nil {
			info.DashboardAppVersion = dash.AppVersion
		}
	}
	if len(navRaw) > 0 {
		var nav struct {
			Entry *struct {
				EntryID  *string           `json:"entryId"`
				Children []json.RawMessage `json:"children"`
			} `json:"entry"`
		}
		if json.Unmarshal(navRaw, &nav) == nil && nav.Entry != nil {
			info.NavigationEntry = nav.Entry.EntryID
			n := len(nav.Entry.Children)
			info.NavigationChildren = &n
		}
	}
	return info
}

func inferSnapshotCategory(app string, helm *snapshotHelmState, categoryHint string) string {
	targetWL := ""
	if helm != nil && helm.Deployment != nil {
		targetWL = *helm.Deployment
	}
	if (helm != nil && (helm.DeclaredCapabilities != nil || helm.ActivityDeclared)) ||
		categoryHint == "channel" || strings.HasSuffix(targetWL, "-channel") {
		return "channel"
	}
	if strings.HasSuffix(app, "-mcp") || strings.HasSuffix(targetWL, "-mcp-server") {
		return "mcp"
	}
	if (helm != nil && helm.Studio != nil && helm.Studio.Navigation) || strings.HasPrefix(targetWL, "app-") {
		return "system"
	}
	if categoryHint == "system" && helm != nil && helm.Studio != nil && helm.Studio.Dashboard {
		return "system"
	}
	return "model"
}

func defaultSnapshotWorkload(app, category string, helm *snapshotHelmState) string {
	if helm != nil && helm.Deployment != nil && *helm.Deployment != "" {
		return *helm.Deployment
	}
	switch category {
	case "channel":
		return app + "-channel"
	case "mcp":
		if strings.HasSuffix(app, "-mcp") {
			return app + "-server"
		}
		return app + "-mcp-server"
	case "system":
		return "app-" + app
	default:
		return app
	}
}

func snapshotImageTag(imageRef string) string {
	if imageRef == "" {
		return ""
	}
	withoutDigest := imageRef
	if idx := strings.IndexByte(withoutDigest, '@'); idx >= 0 {
		withoutDigest = withoutDigest[:idx]
	}
	if idx := strings.LastIndexByte(withoutDigest, ':'); idx >= 0 {
		return withoutDigest[idx+1:]
	}
	return withoutDigest
}

func snapshotSelectorExpr(workload string, deployObj *appsv1.Deployment) string {
	if deployObj != nil && deployObj.Spec.Selector != nil && len(deployObj.Spec.Selector.MatchLabels) > 0 {
		keys := make([]string, 0, len(deployObj.Spec.Selector.MatchLabels))
		for k := range deployObj.Spec.Selector.MatchLabels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, k+"="+deployObj.Spec.Selector.MatchLabels[k])
		}
		return strings.Join(parts, ",")
	}
	return "app.kubernetes.io/name=" + workload
}

func collectSnapshotDeployment(ctx context.Context, reader SnapshotKubernetesReader, namespace, workload string) (*snapshotDeployment, *appsv1.Deployment, error) {
	obj, err := reader.GetDeployment(ctx, namespace, workload)
	if apierrors.IsNotFound(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, status.Error(codes.Unavailable, "Deployment observation unavailable")
	}
	replicas := 1
	if obj.Spec.Replicas != nil {
		replicas = int(*obj.Spec.Replicas)
	}
	var img *string
	if len(obj.Spec.Template.Spec.Containers) > 0 {
		t := snapshotImageTag(obj.Spec.Template.Spec.Containers[0].Image)
		img = &t
	}
	return &snapshotDeployment{
		Name:          workload,
		Replicas:      replicas,
		ReadyReplicas: int(obj.Status.ReadyReplicas),
		Image:         img,
	}, obj, nil
}

func collectSnapshotPods(ctx context.Context, reader SnapshotKubernetesReader, namespace, workload string, deployObj *appsv1.Deployment) ([]snapshotPodState, []corev1.Pod, error) {
	sel := snapshotSelectorExpr(workload, deployObj)
	list, err := reader.ListPods(ctx, namespace, sel)
	if err != nil {
		return nil, nil, status.Error(codes.Unavailable, "Pod observation unavailable")
	}
	pods := make([]snapshotPodState, 0, len(list.Items))
	for _, p := range list.Items {
		primaryName := ""
		primaryImg := ""
		if len(p.Spec.Containers) > 0 {
			primaryName = p.Spec.Containers[0].Name
			primaryImg = snapshotImageTag(p.Spec.Containers[0].Image)
		}
		var digest *string
		allReady := true
		var restarts int32
		for _, cs := range p.Status.ContainerStatuses {
			if !cs.Ready {
				allReady = false
			}
			restarts += cs.RestartCount
			if cs.Name == primaryName && cs.ImageID != "" {
				d := cs.ImageID
				if idx := strings.LastIndexByte(d, '@'); idx >= 0 {
					d = d[idx+1:]
				}
				digest = &d
			}
		}
		pods = append(pods, snapshotPodState{
			Name:        p.Name,
			Image:       primaryImg,
			ImageDigest: digest,
			Ready:       allReady,
			Restarts:    restarts,
		})
	}
	return pods, list.Items, nil
}

func collectSnapshotWorkloadRefs(ctx context.Context, reader SnapshotKubernetesReader, namespace string, rawPods []corev1.Pod, deployObj *appsv1.Deployment) (snapshotWorkloadRefs, error) {
	var spec *corev1.PodSpec
	if len(rawPods) > 0 {
		spec = &rawPods[0].Spec
	} else if deployObj != nil {
		spec = &deployObj.Spec.Template.Spec
	}
	if spec == nil {
		return snapshotWorkloadRefs{PVCs: []snapshotPVCRef{}, Secrets: []string{}}, nil
	}
	claimSet := map[string]bool{}
	secretSet := map[string]bool{}
	for _, v := range spec.Volumes {
		if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName != "" {
			claimSet[v.PersistentVolumeClaim.ClaimName] = true
		}
		if v.Secret != nil && v.Secret.SecretName != "" {
			secretSet[v.Secret.SecretName] = true
		}
	}
	for _, containers := range [][]corev1.Container{spec.Containers, spec.InitContainers} {
		for _, c := range containers {
			for _, ef := range c.EnvFrom {
				if ef.SecretRef != nil && ef.SecretRef.Name != "" {
					secretSet[ef.SecretRef.Name] = true
				}
			}
			for _, env := range c.Env {
				if env.ValueFrom != nil && env.ValueFrom.SecretKeyRef != nil && env.ValueFrom.SecretKeyRef.Name != "" {
					secretSet[env.ValueFrom.SecretKeyRef.Name] = true
				}
			}
		}
	}
	claims := make([]string, 0, len(claimSet))
	for c := range claimSet {
		claims = append(claims, c)
	}
	sort.Strings(claims)

	secrets := make([]string, 0, len(secretSet))
	for s := range secretSet {
		secrets = append(secrets, s)
	}
	sort.Strings(secrets)

	pvcs := make([]snapshotPVCRef, 0, len(claims))
	for _, claim := range claims {
		ref := snapshotPVCRef{Name: claim}
		pvc, err := reader.GetPVC(ctx, namespace, claim)
		if err == nil && pvc != nil {
			if pvc.Status.Phase != "" {
				ph := string(pvc.Status.Phase)
				ref.Phase = &ph
			}
			if qty, ok := pvc.Status.Capacity[corev1.ResourceStorage]; ok {
				capStr := qty.String()
				ref.Capacity = &capStr
			}
		} else if err != nil && !apierrors.IsNotFound(err) {
			return snapshotWorkloadRefs{}, status.Error(codes.Unavailable, "PVC observation unavailable")
		}
		pvcs = append(pvcs, ref)
	}
	return snapshotWorkloadRefs{PVCs: pvcs, Secrets: secrets}, nil
}

func collectSnapshotActivity(
	ctx context.Context,
	appID, namespace string,
	decl *channelActivityDeclaration,
	declErr error,
	replicas int,
	pods []snapshotPodState,
	probe channelActivityProbe,
) map[string]any {
	if declErr != nil {
		return map[string]any{"status": "probe_unavailable", "reason": "invalid_activity_declaration"}
	}
	if decl == nil {
		return map[string]any{"status": "not_applicable", "reason": "activity_not_declared"}
	}
	if replicas == 0 {
		return map[string]any{"status": "skipped", "reason": "zero_replicas", "replicas": 0}
	}
	if len(pods) == 0 {
		return map[string]any{"status": "skipped", "reason": "no_running_pods", "replicas": replicas}
	}
	payload, err := readChannelActivity(ctx, decl, appID, namespace, probe)
	if err != nil {
		return map[string]any{"status": "probe_unavailable", "reason": classifyActivityError(err)}
	}
	return map[string]any{
		"schema_version":  payload.SchemaVersion,
		"scope":           payload.Scope,
		"active_count":    payload.ActiveCount,
		"submitted_count": payload.SubmittedCount,
	}
}

func classifyActivityError(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "is not configured"):
		return "token_not_configured"
	case strings.Contains(msg, "unreachable"):
		return "endpoint_unreachable"
	case strings.Contains(msg, "returned HTTP"):
		return "endpoint_http_error"
	case strings.Contains(msg, "unreadable"):
		return "response_unreadable"
	case strings.Contains(msg, "does not match the channel contract"):
		return "invalid_activity_response"
	default:
		return "activity_probe_failed"
	}
}

// ---------- Python-compatible canonical JSON for valuesSha256 ----------

// pythonValuesSHA256 computes SHA-256 over the exact byte sequence that Python
// `json.dumps(values, sort_keys=True)` produces (separators ", " and ": ",
// ensure_ascii=True with lowercase \uXXXX, no HTML escaping, Python repr(float)).
func pythonValuesSHA256(rawConfig json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(rawConfig)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		trimmed = []byte("{}")
	}
	canonical, err := pythonCanonicalJSON(trimmed)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

func pythonCanonicalJSON(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := writePythonJSONValue(&buf, val); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writePythonJSONValue(buf *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if x {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case json.Number:
		s, err := formatPythonJSONNumber(x.String())
		if err != nil {
			return err
		}
		buf.WriteString(s)
	case string:
		writePythonJSONString(buf, x)
	case []any:
		buf.WriteByte('[')
		for i, item := range x {
			if i > 0 {
				buf.WriteString(", ")
			}
			if err := writePythonJSONValue(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteString(", ")
			}
			writePythonJSONString(buf, k)
			buf.WriteString(": ")
			if err := writePythonJSONValue(buf, x[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("unsupported JSON value type %T", v)
	}
	return nil
}

func formatPythonJSONNumber(raw string) (string, error) {
	if !strings.ContainsAny(raw, ".eE") {
		bi, ok := new(big.Int).SetString(raw, 10)
		if !ok {
			return "", fmt.Errorf("invalid JSON integer %q", raw)
		}
		return bi.String(), nil
	}
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return "", fmt.Errorf("invalid JSON float %q", raw)
	}
	if f == 0 {
		if math.Signbit(f) {
			return "-0.0", nil
		}
		return "0.0", nil
	}
	sci := strconv.FormatFloat(f, 'e', -1, 64)
	eIdx := strings.IndexByte(sci, 'e')
	exp, err := strconv.Atoi(sci[eIdx+1:])
	if err != nil {
		return "", err
	}
	if exp < -4 || exp >= 16 {
		return sci, nil
	}
	fixed := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.ContainsRune(fixed, '.') {
		fixed += ".0"
	}
	return fixed, nil
}

func writePythonJSONString(buf *bytes.Buffer, s string) {
	buf.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			buf.WriteString(`\"`)
		case '\\':
			buf.WriteString(`\\`)
		case '\b':
			buf.WriteString(`\b`)
		case '\f':
			buf.WriteString(`\f`)
		case '\n':
			buf.WriteString(`\n`)
		case '\r':
			buf.WriteString(`\r`)
		case '\t':
			buf.WriteString(`\t`)
		default:
			if r < 0x20 {
				fmt.Fprintf(buf, `\u%04x`, r)
			} else if r <= 0x7f {
				buf.WriteByte(byte(r))
			} else if r <= 0xffff {
				fmt.Fprintf(buf, `\u%04x`, r)
			} else {
				r1, r2 := utf16.EncodeRune(r)
				fmt.Fprintf(buf, `\u%04x\u%04x`, r1, r2)
			}
		}
	}
	buf.WriteByte('"')
}

// ---------- etcd v3 HTTP JSON Gateway reader (stdlib net/http) ----------

type etcdSnapshotClient struct {
	Endpoint string
	Username string
	Password string
	Do       func(*http.Request) (*http.Response, error)
}

func readEnvOrFile(envKey, fileEnvKey string) string {
	if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
		return v
	}
	if p := strings.TrimSpace(os.Getenv(fileEnvKey)); p != "" {
		if raw, err := os.ReadFile(p); err == nil {
			return strings.TrimSpace(string(raw))
		}
	}
	return ""
}

func defaultEtcdSnapshotClient() *etcdSnapshotClient {
	endpoint := strings.TrimRight(strings.TrimSpace(os.Getenv("STATION_SNAPSHOT_ETCD_URL")), "/")
	if endpoint == "" {
		endpoint = defaultSnapshotEtcdURL
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	httpClient := &http.Client{
		Transport:     transport,
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &etcdSnapshotClient{
		Endpoint: endpoint,
		Username: readEnvOrFile("STATION_SNAPSHOT_ETCD_USERNAME", "STATION_SNAPSHOT_ETCD_USERNAME_FILE"),
		Password: readEnvOrFile("STATION_SNAPSHOT_ETCD_PASSWORD", "STATION_SNAPSHOT_ETCD_PASSWORD_FILE"),
		Do:       httpClient.Do,
	}
}

type etcdKV struct {
	Key   string
	Value map[string]any
}

func (c *etcdSnapshotClient) rangeQuery(ctx context.Context, key string, prefix bool) ([]etcdKV, string) {
	if c == nil || c.Endpoint == "" || c.Do == nil {
		return nil, "etcd_not_configured"
	}
	if c.Username == "" || c.Password == "" {
		return nil, "etcd_credentials_missing"
	}
	token, errCode := c.authenticate(ctx)
	if errCode != "" {
		return nil, errCode
	}
	reqBody := map[string]string{
		"key": base64.StdEncoding.EncodeToString([]byte(key)),
	}
	if prefix {
		reqBody["range_end"] = base64.StdEncoding.EncodeToString(etcdPrefixEnd([]byte(key)))
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, "etcd_request_invalid"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.Endpoint, "/")+"/v3/kv/range", bytes.NewReader(payload))
	if err != nil {
		return nil, "etcd_request_invalid"
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", token)
	res, err := c.Do(req)
	if err != nil {
		return nil, "etcd_unreachable"
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, "etcd_http_error"
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxEtcdHTTPResponseBytes+1))
	if err != nil || len(body) > maxEtcdHTTPResponseBytes {
		return nil, "etcd_response_unreadable"
	}
	var parsed struct {
		Header *json.RawMessage `json:"header"`
		KVs    []struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		} `json:"kvs"`
	}
	if json.Unmarshal(body, &parsed) != nil || parsed.Header == nil {
		return nil, "etcd_invalid_response"
	}
	out := make([]etcdKV, 0, len(parsed.KVs))
	for _, kv := range parsed.KVs {
		kBytes, kErr := base64.StdEncoding.DecodeString(kv.Key)
		if kErr != nil {
			continue
		}
		var vMap map[string]any
		if vBytes, vErr := base64.StdEncoding.DecodeString(kv.Value); vErr == nil {
			_ = json.Unmarshal(vBytes, &vMap)
		}
		out = append(out, etcdKV{Key: string(kBytes), Value: vMap})
	}
	return out, ""
}

func (c *etcdSnapshotClient) authenticate(ctx context.Context) (string, string) {
	payload, err := json.Marshal(map[string]string{
		"name":     c.Username,
		"password": c.Password,
	})
	if err != nil {
		return "", "etcd_auth_failed"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.Endpoint, "/")+"/v3/auth/authenticate", bytes.NewReader(payload))
	if err != nil {
		return "", "etcd_auth_failed"
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.Do(req)
	if err != nil {
		return "", "etcd_unreachable"
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return "", "etcd_auth_failed"
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, 16<<10))
	if err != nil {
		return "", "etcd_auth_failed"
	}
	var authRes struct {
		Token string `json:"token"`
	}
	if json.Unmarshal(body, &authRes) != nil || authRes.Token == "" {
		return "", "etcd_auth_failed"
	}
	return authRes.Token, ""
}

func etcdPrefixEnd(key []byte) []byte {
	end := make([]byte, len(key))
	copy(end, key)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return []byte{0}
}

func sanitizeRegistryURL(raw any) any {
	s, ok := raw.(string)
	if !ok || s == "" {
		return raw
	}
	u, err := url.Parse(s)
	if err != nil {
		return ""
	}
	if u.User != nil {
		u.User = nil
	}
	return u.String()
}

func collectSnapshotRegistry(ctx context.Context, appID, category string, helm *snapshotHelmState, etcdClient *etcdSnapshotClient) map[string]any {
	switch category {
	case "model":
		return map[string]any{
			"kind":   "model",
			"status": "not_applicable",
			"reason": "model_app_no_direct_registry",
		}
	case "channel":
		kvs, errCode := etcdClient.rangeQuery(ctx, etcdChannelPrefix, true)
		if errCode != "" {
			return map[string]any{
				"kind":   "channel",
				"status": "probe_unavailable",
				"reason": errCode,
			}
		}
		instances := []map[string]any{}
		var statusObj map[string]any
		instMarker := "/" + appID + "/instances/"
		statusSuffix := "/" + appID + "/status"
		for _, kv := range kvs {
			if kv.Value == nil {
				continue
			}
			if strings.Contains(kv.Key, instMarker) {
				capsCount := 0
				if caps, ok := kv.Value["capabilities"].([]any); ok {
					capsCount = len(caps)
				}
				instances = append(instances, map[string]any{
					"generation":     kv.Value["generation"],
					"execution_url":  sanitizeRegistryURL(kv.Value["execution_url"]),
					"version":        kv.Value["version"],
					"schema_version": kv.Value["schema_version"],
					"capabilities":   capsCount,
				})
			} else if strings.HasSuffix(kv.Key, statusSuffix) {
				statusObj = map[string]any{
					"state":       kv.Value["state"],
					"reason_code": kv.Value["reason_code"],
					"revision":    kv.Value["revision"],
				}
			}
		}
		if len(instances) > 0 || statusObj != nil {
			return map[string]any{
				"kind":      "channel",
				"source":    "etcd_readonly",
				"instances": instances,
				"status":    statusObj,
			}
		}
		return map[string]any{
			"kind":      "channel",
			"source":    "etcd_readonly",
			"status":    "not_found",
			"instances": []map[string]any{},
		}
	case "mcp":
		candidates := []string{etcdMCPServicesPrefix + appID}
		if strings.HasSuffix(appID, "-mcp") && len(appID) > 4 {
			candidates = append(candidates, etcdMCPServicesPrefix+appID[:len(appID)-4])
		}
		for _, key := range candidates {
			kvs, errCode := etcdClient.rangeQuery(ctx, key, false)
			if errCode != "" {
				return map[string]any{
					"kind":   "mcp",
					"status": "probe_unavailable",
					"reason": errCode,
				}
			}
			if len(kvs) > 0 && kvs[0].Value != nil {
				return buildMCPRegistryEntry(kvs[0].Key, kvs[0].Value)
			}
		}
		return map[string]any{
			"kind":   "mcp",
			"source": "etcd_readonly",
			"status": "not_found",
			"key":    candidates[0],
		}
	default: // system
		var studioDecl any
		if helm != nil {
			studioDecl = helm.Studio
		}
		kvs, errCode := etcdClient.rangeQuery(ctx, etcdMCPServicesPrefix+appID, false)
		if errCode != "" {
			return map[string]any{
				"kind":   "system",
				"status": "probe_unavailable",
				"reason": errCode,
				"studio": studioDecl,
			}
		}
		if len(kvs) > 0 && kvs[0].Value != nil {
			entry := buildMCPRegistryEntry(kvs[0].Key, kvs[0].Value)
			entry["studio"] = studioDecl
			return entry
		}
		return map[string]any{
			"kind":   "system",
			"status": "not_applicable",
			"reason": "no_mcp_service_registration",
			"studio": studioDecl,
		}
	}
}

func buildMCPRegistryEntry(key string, v map[string]any) map[string]any {
	appID := v["appId"]
	if appID == nil {
		appID = v["app_id"]
	}
	instID := v["installationId"]
	if instID == nil {
		instID = v["installation_id"]
	}
	toolsCount := 0
	if tools, ok := v["tools"].([]any); ok {
		toolsCount = len(tools)
	}
	return map[string]any{
		"kind":           "mcp",
		"source":         "etcd_readonly",
		"key":            key,
		"domain":         v["domain"],
		"appId":          appID,
		"installationId": instID,
		"endpoint":       sanitizeRegistryURL(v["endpoint"]),
		"healthEndpoint": sanitizeRegistryURL(v["health_endpoint"]),
		"version":        v["version"],
		"updatedAt":      v["updated_at"],
		"toolsCount":     toolsCount,
	}
}
