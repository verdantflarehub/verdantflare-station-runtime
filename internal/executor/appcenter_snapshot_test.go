package executor

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	pb "github.com/verdantflarehub/verdantflare-station-runtime/api/runtimev1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

const (
	testSnapshotOrgID     = "11111111-1111-4111-8111-111111111111"
	testSnapshotStationID = "22222222-2222-4222-8222-222222222222"
	testSnapshotInstID    = "01950000-0000-7000-8000-000000000001"
	testSnapshotPkgHex    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testSnapshotTplHex    = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func makeHelmReleaseSecret(t *testing.T, name string, revision int, statusLabel string, rel map[string]any) *corev1.Secret {
	t.Helper()
	rawJSON, err := json.Marshal(rel)
	if err != nil {
		t.Fatalf("marshal release: %v", err)
	}
	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	if _, err := gz.Write(rawJSON); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	encoded := base64.StdEncoding.EncodeToString(gzBuf.Bytes())
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sh.helm.release.v1." + name + ".v" + string(rune('0'+revision)),
			Namespace: appSnapshotNamespace,
			Labels: map[string]string{
				"owner":   "helm",
				"name":    name,
				"version": jsonNumberString(revision),
				"status":  statusLabel,
			},
		},
		Data: map[string][]byte{
			"release": []byte(encoded),
		},
	}
}

func jsonNumberString(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func makeMockEtcdClient(t *testing.T, kvs map[string]map[string]any) *etcdSnapshotClient {
	t.Helper()
	return &etcdSnapshotClient{
		Endpoint: "http://etcd.test:2379",
		Username: "runtime-snapshot-reader",
		Password: "SYNTHETIC_ETCD_PASSWORD_NEVER_LEAK",
		Do: func(req *http.Request) (*http.Response, error) {
			if strings.HasSuffix(req.URL.Path, "/v3/auth/authenticate") {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader(`{"token":"SYNTHETIC_ETCD_TOKEN_NEVER_LEAK"}`)),
					Header:     http.Header{},
				}, nil
			}
			if strings.HasSuffix(req.URL.Path, "/v3/kv/range") {
				if req.Header.Get("Authorization") != "SYNTHETIC_ETCD_TOKEN_NEVER_LEAK" {
					return &http.Response{
						StatusCode: http.StatusUnauthorized,
						Body:       io.NopCloser(strings.NewReader(`{"error":"unauthorized"}`)),
						Header:     http.Header{},
					}, nil
				}
				var body struct {
					Key      string `json:"key"`
					RangeEnd string `json:"range_end"`
				}
				raw, _ := io.ReadAll(req.Body)
				_ = json.Unmarshal(raw, &body)
				keyBytes, _ := base64.StdEncoding.DecodeString(body.Key)
				key := string(keyBytes)
				isPrefix := body.RangeEnd != ""
				var respKVs []map[string]string
				for k, v := range kvs {
					if (isPrefix && strings.HasPrefix(k, key)) || (!isPrefix && k == key) {
						vb, _ := json.Marshal(v)
						respKVs = append(respKVs, map[string]string{
							"key":   base64.StdEncoding.EncodeToString([]byte(k)),
							"value": base64.StdEncoding.EncodeToString(vb),
						})
					}
				}
				respRaw, _ := json.Marshal(map[string]any{
					"header": map[string]any{"revision": "42"},
					"kvs":    respKVs,
				})
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewReader(respRaw)),
					Header:     http.Header{},
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     http.Header{},
			}, nil
		},
	}
}

func TestPythonCanonicalJSONAndValuesSHA256(t *testing.T) {
	a1Hash, err := pythonValuesSHA256(json.RawMessage(`{"a": 1}`))
	if err != nil {
		t.Fatalf("pythonValuesSHA256({a:1}): %v", err)
	}
	if a1Hash != "f9d86028c6e0d64e225186f96acb69338b2c59764df79162107f5c4bb34d1310" {
		t.Fatalf("unexpected {a:1} sha256: %s", a1Hash)
	}

	raw := `{"z": [1, -0, 9007199254740993, 1e3, 1.0, 1e15, 1e16, 1e20, 1e-4, 1e-5, -0.0], "a": "<html>&中文\u2028\u2029😀"}`
	canonical, err := pythonCanonicalJSON([]byte(raw))
	if err != nil {
		t.Fatalf("pythonCanonicalJSON: %v", err)
	}
	wantDump := `{"a": "<html>&\u4e2d\u6587\u2028\u2029\ud83d\ude00", "z": [1, 0, 9007199254740993, 1000.0, 1.0, 1000000000000000.0, 1e+16, 1e+20, 0.0001, 1e-05, -0.0]}`
	if string(canonical) != wantDump {
		t.Fatalf("canonical mismatch:\ngot:  %s\nwant: %s", string(canonical), wantDump)
	}
	hash, err := pythonValuesSHA256(json.RawMessage(raw))
	if err != nil {
		t.Fatalf("pythonValuesSHA256: %v", err)
	}
	wantHash := "894ed99f67a82b3d4fa0c210f16d4a766dae022cd01a3abfd50fba2a425d7cfc"
	if hash != wantHash {
		t.Fatalf("sha256 mismatch: got %s want %s", hash, wantHash)
	}
}

func TestSnapshotAppReadOnlyVerbsChannelAndSanitization(t *testing.T) {
	channelYAML := []byte("channel_id: chatgpt\nactivity:\n  service: chatgpt-channel\n  port: 8000\n  path: /v1/activity\ncapabilities:\n  - capability_id: image.gen\n  - capability_id: image.edit\n")
	relSecret := makeHelmReleaseSecret(t, "chatgpt", 3, "deployed", map[string]any{
		"name":     "chatgpt",
		"version":  3,
		"manifest": "---\nkind: Deployment\nmetadata:\n  name: chatgpt-channel\n",
		"info":     map[string]any{"last_deployed": "2026-12-06T12:00:00Z"},
		"config": map[string]any{
			"station": map[string]any{
				"organizationId": testSnapshotOrgID,
				"stationId":      testSnapshotStationID,
				"installationId": testSnapshotInstID,
				"templateHash":   testSnapshotTplHex,
				"packageDigest":  "sha256:" + testSnapshotPkgHex,
			},
		},
		"chart": map[string]any{
			"metadata": map[string]any{"version": "0.1.6", "appVersion": "0.1.24"},
			"files": []map[string]any{
				{"name": "channel.yaml", "data": base64.StdEncoding.EncodeToString(channelYAML)},
			},
		},
	})
	sensitiveSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "chatgpt-credentials", Namespace: appSnapshotNamespace},
		Data:       map[string][]byte{"API_KEY": []byte("SYNTHETIC_SECRET_VALUE_999")},
	}
	replicas := int32(1)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "chatgpt-channel", Namespace: appSnapshotNamespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "chatgpt-channel"}},
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "channel", Image: "registry.verdantflare.ai/apps/chatgpt:0.1.24"}},
				},
			},
		},
		Status: appsv1.DeploymentStatus{ReadyReplicas: 1},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "chatgpt-channel-abc123",
			Namespace: appSnapshotNamespace,
			Labels:    map[string]string{"app.kubernetes.io/name": "chatgpt-channel"},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "chatgpt-data"}}},
				{Name: "creds", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "chatgpt-credentials"}}},
			},
			Containers: []corev1.Container{{
				Name:  "channel",
				Image: "registry.verdantflare.ai/apps/chatgpt:0.1.24",
				Env: []corev1.EnvVar{{
					Name:      "API_KEY",
					ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "chatgpt-credentials"}, Key: "API_KEY"}},
				}},
			}},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:         "channel",
				Ready:        true,
				RestartCount: 0,
				ImageID:      "docker-pullable://registry.verdantflare.ai/apps/chatgpt@sha256:1234567890abcdef",
			}},
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "chatgpt-data", Namespace: appSnapshotNamespace},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase:    corev1.ClaimBound,
			Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
		},
	}

	fakeClient := fake.NewSimpleClientset(relSecret, sensitiveSecret, deploy, pod, pvc)
	probe := channelActivityProbe{
		Getenv: func(k string) string {
			if k == "STATION_APP_CHATGPT_TOKEN" {
				return "1234567890abcdef1234567890abcdef"
			}
			return ""
		},
		Do: func(req *http.Request) (*http.Response, error) {
			// Verify non-zero active_count is returned normally without failing.
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"schema_version":1,"scope":"installation","active_count":2,"submitted_count":9}`)),
				Header:     http.Header{},
			}, nil
		},
	}
	etcdMock := makeMockEtcdClient(t, map[string]map[string]any{
		"/verdantflare/channels/v1/scope1/chatgpt/instances/inst1": {
			"generation":     float64(7),
			"execution_url":  "http://secretuser:secretpass@chatgpt-channel.verdantflare-app.svc:8000/v1/execute",
			"version":        "0.1.24",
			"schema_version": float64(1),
			"capabilities":   []any{"a", "b"},
		},
		"/verdantflare/channels/v1/scope1/chatgpt/status": {
			"state":       "enabled",
			"reason_code": "ok",
			"revision":    float64(12),
		},
	})

	svc := &Service{
		StationID:      testSnapshotStationID,
		SnapshotReader: NewSnapshotKubernetesReader(fakeClient),
		SnapshotProbe:  &probe,
		SnapshotEtcd:   etcdMock,
		SnapshotNow:    func() time.Time { return time.Date(2026, 12, 6, 15, 0, 0, 0, time.UTC) },
	}

	resp, err := svc.SnapshotApp(context.Background(), &pb.AppSnapshotRequest{
		SchemaVersion:  1,
		OrganizationId: testSnapshotOrgID,
		StationId:      testSnapshotStationID,
		InstallationId: testSnapshotInstID,
		AppId:          "chatgpt",
		AppVersion:     "0.1.24",
		TemplateDigest: testSnapshotPkgHex, // bare hex normalized to sha256:...
		CategoryHint:   "channel",
	})
	if err != nil {
		t.Fatalf("SnapshotApp failed: %v", err)
	}
	if resp.SchemaVersion != 1 || resp.TakenAt != "2026-12-06T15:00:00Z" {
		t.Fatalf("unexpected response header: %+v", resp)
	}

	// Assert strictly get/list verbs only (A2).
	if len(fakeClient.Actions()) == 0 {
		t.Fatalf("expected kubernetes read actions")
	}
	for _, action := range fakeClient.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "list" {
			t.Fatalf("forbidden K8s verb in SnapshotApp: %s on %s", action.GetVerb(), action.GetResource().Resource)
		}
	}

	// Assert zero secret/token/userinfo leakage.
	rawText := string(resp.SnapshotJson)
	for _, forbidden := range []string{
		"SYNTHETIC_SECRET_VALUE_999",
		"SYNTHETIC_ETCD_PASSWORD_NEVER_LEAK",
		"SYNTHETIC_ETCD_TOKEN_NEVER_LEAK",
		"secretuser",
		"secretpass",
		"1234567890abcdef1234567890abcdef",
	} {
		if strings.Contains(rawText, forbidden) {
			t.Fatalf("sensitive string %q leaked in snapshot JSON", forbidden)
		}
	}

	var doc map[string]any
	if err := json.Unmarshal(resp.SnapshotJson, &doc); err != nil {
		t.Fatalf("unmarshal snapshot json: %v", err)
	}
	if doc["category"] != "channel" || doc["workload"] != "chatgpt-channel" {
		t.Fatalf("unexpected category/workload: %v / %v", doc["category"], doc["workload"])
	}
	act := doc["activity"].(map[string]any)
	if act["active_count"] != float64(2) || act["submitted_count"] != float64(9) {
		t.Fatalf("unexpected activity: %+v", act)
	}
	reg := doc["registry"].(map[string]any)
	insts := reg["instances"].([]any)
	inst0 := insts[0].(map[string]any)
	if inst0["execution_url"] != "http://chatgpt-channel.verdantflare-app.svc:8000/v1/execute" {
		t.Fatalf("execution_url userinfo not stripped: %v", inst0["execution_url"])
	}
}

func TestSnapshotAppBindingBranches(t *testing.T) {
	boundSecret := makeHelmReleaseSecret(t, "image-mcp", 1, "deployed", map[string]any{
		"name": "image-mcp",
		"config": map[string]any{
			"station": map[string]any{
				"organizationId": testSnapshotOrgID,
				"stationId":      testSnapshotStationID,
				"installationId": testSnapshotInstID,
				"templateHash":   testSnapshotTplHex,
				"packageDigest":  "sha256:" + testSnapshotPkgHex,
			},
		},
		"chart": map[string]any{"metadata": map[string]any{"version": "0.1.1", "appVersion": "0.2.86"}},
	})
	unboundSecret := makeHelmReleaseSecret(t, "legacy-app", 1, "deployed", map[string]any{
		"name":   "legacy-app",
		"config": map[string]any{},
		"chart":  map[string]any{"metadata": map[string]any{"version": "0.1.0", "appVersion": "1.0.0"}},
	})

	fakeClient := fake.NewSimpleClientset(boundSecret, unboundSecret)
	svc := &Service{
		StationID:      testSnapshotStationID,
		SnapshotReader: NewSnapshotKubernetesReader(fakeClient),
		SnapshotEtcd:   makeMockEtcdClient(t, map[string]map[string]any{}),
	}

	// 1. Bound + matching templateHash (without sha256: prefix) -> OK
	if _, err := svc.SnapshotApp(context.Background(), &pb.AppSnapshotRequest{
		SchemaVersion:  1,
		OrganizationId: testSnapshotOrgID,
		StationId:      testSnapshotStationID,
		InstallationId: testSnapshotInstID,
		AppId:          "image-mcp",
		TemplateDigest: "sha256:" + testSnapshotTplHex,
	}); err != nil {
		t.Fatalf("expected bound match to succeed, got: %v", err)
	}

	// 2. Bound + mismatched installationId -> FailedPrecondition
	if _, err := svc.SnapshotApp(context.Background(), &pb.AppSnapshotRequest{
		SchemaVersion:  1,
		OrganizationId: testSnapshotOrgID,
		StationId:      testSnapshotStationID,
		InstallationId: "01950000-0000-7000-8000-000000000999",
		AppId:          "image-mcp",
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on binding mismatch, got: %v", err)
	}

	// 3. Bound + mismatched templateDigest -> FailedPrecondition
	if _, err := svc.SnapshotApp(context.Background(), &pb.AppSnapshotRequest{
		SchemaVersion:  1,
		OrganizationId: testSnapshotOrgID,
		StationId:      testSnapshotStationID,
		InstallationId: testSnapshotInstID,
		AppId:          "image-mcp",
		TemplateDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on digest mismatch, got: %v", err)
	}

	// 4. Unbound + non-empty templateDigest -> FailedPrecondition
	if _, err := svc.SnapshotApp(context.Background(), &pb.AppSnapshotRequest{
		SchemaVersion:  1,
		OrganizationId: testSnapshotOrgID,
		StationId:      testSnapshotStationID,
		InstallationId: testSnapshotInstID,
		AppId:          "legacy-app",
		TemplateDigest: "sha256:" + testSnapshotPkgHex,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on unbound+digest, got: %v", err)
	}

	// 5. Legacy unbound + empty templateDigest -> OK with stationBound=false
	resp, err := svc.SnapshotApp(context.Background(), &pb.AppSnapshotRequest{
		SchemaVersion:  1,
		OrganizationId: testSnapshotOrgID,
		StationId:      testSnapshotStationID,
		InstallationId: testSnapshotInstID,
		AppId:          "legacy-app",
	})
	if err != nil {
		t.Fatalf("expected legacy unbound with empty digest to succeed, got: %v", err)
	}
	var doc map[string]any
	_ = json.Unmarshal(resp.SnapshotJson, &doc)
	if doc["helm"].(map[string]any)["stationBound"] != false {
		t.Fatalf("expected stationBound=false for legacy unbound release")
	}
}

func TestSnapshotActivityPriorityAndRegistryCategories(t *testing.T) {
	decl := &channelActivityDeclaration{Service: "ch", Port: 8000, Path: "/v1/activity"}
	act1 := collectSnapshotActivity(context.Background(), "ch", appSnapshotNamespace, nil, nil, 0, nil, channelActivityProbe{})
	if act1["status"] != "not_applicable" || act1["reason"] != "activity_not_declared" {
		t.Fatalf("expected activity_not_declared first, got: %+v", act1)
	}
	act2 := collectSnapshotActivity(context.Background(), "ch", appSnapshotNamespace, decl, nil, 0, nil, channelActivityProbe{})
	if act2["status"] != "skipped" || act2["reason"] != "zero_replicas" {
		t.Fatalf("expected zero_replicas, got: %+v", act2)
	}
	act3 := collectSnapshotActivity(context.Background(), "ch", appSnapshotNamespace, decl, nil, 1, nil, channelActivityProbe{})
	if act3["status"] != "skipped" || act3["reason"] != "no_running_pods" || act3["replicas"] != 1 {
		t.Fatalf("expected no_running_pods, got: %+v", act3)
	}

	etcdMock := makeMockEtcdClient(t, map[string]map[string]any{
		"/verdantflare/mcp/services/image": {
			"domain":          "image",
			"app_id":          "image-mcp",
			"endpoint":        "http://image-mcp-server:8080/mcp",
			"health_endpoint": "http://image-mcp-server:8080/healthz",
			"version":         "0.2.86",
			"tools":           []any{"t1", "t2"},
		},
	})
	mcpReg := collectSnapshotRegistry(context.Background(), "image-mcp", "mcp", nil, etcdMock)
	if mcpReg["kind"] != "mcp" || mcpReg["key"] != "/verdantflare/mcp/services/image" || mcpReg["toolsCount"] != 2 {
		t.Fatalf("unexpected mcp registry: %+v", mcpReg)
	}
	sysReg := collectSnapshotRegistry(context.Background(), "world", "system", &snapshotHelmState{
		Studio: &snapshotStudioDeclarations{Dashboard: true, Navigation: true},
	}, etcdMock)
	if sysReg["kind"] != "system" || sysReg["status"] != "not_applicable" || sysReg["reason"] != "no_mcp_service_registration" {
		t.Fatalf("unexpected system registry: %+v", sysReg)
	}
	modelReg := collectSnapshotRegistry(context.Background(), "world-mirror", "model", nil, etcdMock)
	if modelReg["kind"] != "model" || modelReg["status"] != "not_applicable" || modelReg["reason"] != "model_app_no_direct_registry" {
		t.Fatalf("unexpected model registry: %+v", modelReg)
	}
}
