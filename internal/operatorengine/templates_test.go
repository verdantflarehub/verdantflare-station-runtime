package operatorengine

import (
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
