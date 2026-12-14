package operatorengine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

// JobTemplateManifest is the Chart-declared JSON file under operator/job-templates/*.json.
type JobTemplateManifest struct {
	Name                    string               `json:"name"`
	Image                   string               `json:"image"`
	MaxConcurrency          int                  `json:"maxConcurrency"`
	RequiresGPU             bool                 `json:"requiresGPU"`
	ActiveDeadlineSeconds   int64                `json:"activeDeadlineSeconds"`
	TTLSecondsAfterFinished int32                `json:"ttlSecondsAfterFinished"`
	ModelsReadOnlyMount     string               `json:"modelsReadOnlyMount"`
	Params                  map[string]ParamRule `json:"params"`
}

// ParseJobTemplate parses a Chart-declared Job template manifest and computes its
// canonical sha256 digest for runtime verification (A05).
func ParseJobTemplate(raw []byte) (JobTemplate, error) {
	var m JobTemplateManifest
	if err := decodeStrictJSON(strings.NewReader(string(raw)), MaxJobBodyBytes, &m); err != nil {
		return JobTemplate{}, errors.New("invalid job template manifest")
	}
	if strings.TrimSpace(m.Name) == "" || strings.TrimSpace(m.Image) == "" {
		return JobTemplate{}, errors.New("job template requires name and image")
	}
	if m.TTLSecondsAfterFinished < 0 {
		return JobTemplate{}, errors.New("job template ttlSecondsAfterFinished must be non-negative")
	}
	if m.MaxConcurrency <= 0 {
		m.MaxConcurrency = 1
	}
	canon, err := json.Marshal(m)
	if err != nil {
		return JobTemplate{}, err
	}
	sum := sha256.Sum256(canon)
	return JobTemplate{
		Manifest:       m,
		Name:           m.Name,
		Digest:         "sha256:" + hex.EncodeToString(sum[:]),
		MaxConcurrency: m.MaxConcurrency,
		RequiresGPU:    m.RequiresGPU,
		Params:         m.Params,
	}, nil
}
