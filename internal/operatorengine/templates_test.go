package operatorengine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
)

const samplePhotoCraftTemplate = `{
  "name": "retouch",
  "image": "registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app:photocraft-v0.1.9",
  "maxConcurrency": 1,
  "requiresGPU": false,
  "activeDeadlineSeconds": 600,
  "ttlSecondsAfterFinished": 300,
  "modelsReadOnlyMount": "/models",
  "params": {
    "project_id": {
      "type": "string",
      "required": true,
      "maxLen": 128,
      "envName": "PHOTOCRAFT_PROJECT_ID"
    },
    "input_artifact": {
      "type": "artifact_id",
      "required": true,
      "envName": "PHOTOCRAFT_INPUT_ARTIFACT"
    },
    "operation": {
      "type": "string",
      "required": true,
      "enum": ["portrait_retouch", "color_grade", "apply_sfx_makeup", "add_atmosphere", "composite_patch", "export_review"],
      "envName": "PHOTOCRAFT_OPERATION"
    },
    "output_format": {
      "type": "string",
      "required": false,
      "enum": ["png", "psd", "webp"],
      "envName": "PHOTOCRAFT_OUTPUT_FORMAT"
    }
  }
}`

func TestParsePhotoCraftJobTemplateManifest(t *testing.T) {
	tmpl, err := ParseJobTemplate([]byte(samplePhotoCraftTemplate))
	if err != nil {
		t.Fatalf("ParseJobTemplate failed: %v", err)
	}
	if tmpl.Name != "retouch" || !strings.HasPrefix(tmpl.Digest, "sha256:") || tmpl.MaxConcurrency != 1 || tmpl.RequiresGPU {
		t.Fatalf("unexpected parsed template: %+v", tmpl)
	}
	// Valid params succeed; unknown/disallowed enum rejected.
	env, err := validateJobParams(tmpl, map[string]any{
		"project_id":     "prj_demo",
		"input_artifact": "art_001",
		"operation":      "portrait_retouch",
		"output_format":  "psd",
	})
	if err != nil || env["PHOTOCRAFT_OPERATION"] != "portrait_retouch" {
		t.Fatalf("valid photocraft params rejected: %v env=%v", err, env)
	}
	if _, err := validateJobParams(tmpl, map[string]any{
		"project_id":     "prj_demo",
		"input_artifact": "art_001",
		"operation":      "shell_exec",
	}); err == nil {
		t.Fatal("disallowed enum value was accepted")
	}
}

func TestParseJobTemplateRejectsNegativeTTLAndPreservesDigest(t *testing.T) {
	// Negative ttlSecondsAfterFinished must be rejected at parse time.
	for _, neg := range []string{
		`{"name":"retouch","image":"registry.example.com/worker:1.0.0","ttlSecondsAfterFinished":-1,"params":{}}`,
		`{"name":"retouch","image":"registry.example.com/worker:1.0.0","ttlSecondsAfterFinished":-3600,"params":{}}`,
	} {
		if _, err := ParseJobTemplate([]byte(neg)); err == nil {
			t.Fatalf("expected negative ttlSecondsAfterFinished to be rejected for %s", neg)
		}
	}

	// Verify ParseJobTemplate does not mutate raw fields before computing Digest,
	// preserving 100% compatibility with PhotoCraft DefaultRetouchTemplateDigest.
	const retouchV0117 = `{
  "name": "retouch",
  "image": "registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app:photocraft-v0.1.17",
  "maxConcurrency": 1,
  "requiresGPU": false,
  "activeDeadlineSeconds": 600,
  "ttlSecondsAfterFinished": 300,
  "modelsReadOnlyMount": "/models",
  "params": {
    "project_id": {
      "type": "string",
      "required": true,
      "maxLen": 128,
      "envName": "PHOTOCRAFT_PROJECT_ID"
    },
    "input_artifact": {
      "type": "artifact_id",
      "required": true,
      "envName": "PHOTOCRAFT_INPUT_ARTIFACT"
    },
    "operation": {
      "type": "string",
      "required": true,
      "enum": ["portrait_retouch", "color_grade", "apply_sfx_makeup", "add_atmosphere", "composite_patch", "export_review"],
      "envName": "PHOTOCRAFT_OPERATION"
    },
    "output_format": {
      "type": "string",
      "required": false,
      "enum": ["png", "psd", "webp"],
      "envName": "PHOTOCRAFT_OUTPUT_FORMAT"
    }
  }
}`
	tmpl, err := ParseJobTemplate([]byte(retouchV0117))
	if err != nil {
		t.Fatalf("ParseJobTemplate(retouchV0117) failed: %v", err)
	}
	canon, err := json.Marshal(tmpl.Manifest)
	if err != nil {
		t.Fatalf("json.Marshal(Manifest) failed: %v", err)
	}
	sum := sha256.Sum256(canon)
	wantDigest := "sha256:" + hex.EncodeToString(sum[:])
	if tmpl.Digest != wantDigest || tmpl.Manifest.TTLSecondsAfterFinished != 300 {
		t.Fatalf("digest mismatch: got %s (ttl=%d), want %s", tmpl.Digest, tmpl.Manifest.TTLSecondsAfterFinished, wantDigest)
	}

	// Even when ttlSecondsAfterFinished is omitted/0, 1, or 3601 (clamped later at CreateJob),
	// ParseJobTemplate must leave Manifest.TTLSecondsAfterFinished unmutated for digest verification.
	for _, tc := range []struct {
		raw     string
		wantTTL int32
	}{
		{raw: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","maxConcurrency":1,"params":{}}`, wantTTL: 0},
		{raw: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","maxConcurrency":1,"ttlSecondsAfterFinished":0,"params":{}}`, wantTTL: 0},
		{raw: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","maxConcurrency":1,"ttlSecondsAfterFinished":1,"params":{}}`, wantTTL: 1},
		{raw: `{"name":"retouch","image":"registry.example.com/worker:1.0.0","maxConcurrency":1,"ttlSecondsAfterFinished":3601,"params":{}}`, wantTTL: 3601},
	} {
		parsed, err := ParseJobTemplate([]byte(tc.raw))
		if err != nil {
			t.Fatalf("ParseJobTemplate(%s) unexpected error: %v", tc.raw, err)
		}
		if parsed.Manifest.TTLSecondsAfterFinished != tc.wantTTL {
			t.Fatalf("ParseJobTemplate mutated Manifest.TTLSecondsAfterFinished: got %d, want %d", parsed.Manifest.TTLSecondsAfterFinished, tc.wantTTL)
		}
	}
}
