package executor

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// imageMigrationsAnnotation lets a fixed OCI Chart declare an approved image
// family change (repository + tag prefix) for exactly one container. Without a
// matching declaration an upgrade must keep each container's image family and
// may only move its semantic version forward.
const imageMigrationsAnnotation = "verdantflare.com/image-migrations"

// ImageMigration is one approved family change. From and To are family strings
// as returned by stableImageVersion (for example
// "registry.example/ns/repo:component-v"), never a full image reference.
type ImageMigration struct {
	Deployment string `json:"deployment"`
	Container  string `json:"container"`
	From       string `json:"from"`
	To         string `json:"to"`
	Approval   string `json:"approval"`
}

// parseImageMigrations validates the annotation strictly; any defect rejects
// the whole Chart instead of silently relaxing the upgrade rule.
func parseImageMigrations(raw string) ([]ImageMigration, error) {
	dec := json.NewDecoder(bytes.NewReader([]byte(raw)))
	dec.DisallowUnknownFields()
	var out []ImageMigration
	if err := dec.Decode(&out); err != nil || dec.More() {
		return nil, errors.New("invalid image-migrations annotation")
	}
	if len(out) == 0 {
		return nil, errors.New("empty image-migrations annotation")
	}
	seen := map[string]bool{}
	for i, m := range out {
		if !validName(m.Deployment) || strings.TrimSpace(m.Container) == "" || strings.TrimSpace(m.Approval) == "" {
			return nil, fmt.Errorf("image-migrations[%d]: deployment, container and approval are required", i)
		}
		if !imageFamilyValid(m.From) || !imageFamilyValid(m.To) || m.From == m.To {
			return nil, fmt.Errorf("image-migrations[%d]: from/to must be distinct image families", i)
		}
		key := m.Deployment + "/" + m.Container
		if seen[key] {
			return nil, fmt.Errorf("image-migrations[%d]: duplicate container %s", i, key)
		}
		seen[key] = true
	}
	return out, nil
}

// imageFamilyValid reports whether family is exactly what stableImageVersion
// returns for some semantic-version image of that family.
func imageFamilyValid(family string) bool {
	if family == "" || strings.ContainsAny(family, "@ \t\r\n") {
		return false
	}
	got, _, ok := stableImageVersion(family + "1.0.0")
	return ok && got == family
}

func findImageMigration(migrations []ImageMigration, deployment, container string) *ImageMigration {
	for i := range migrations {
		if migrations[i].Deployment == deployment && migrations[i].Container == container {
			return &migrations[i]
		}
	}
	return nil
}

func chartImageMigrations(chartMeta map[string]any) ([]ImageMigration, error) {
	annotations, _ := chartMeta["annotations"].(map[string]any)
	raw, present := annotations[imageMigrationsAnnotation]
	if !present {
		return nil, nil
	}
	text, ok := raw.(string)
	if !ok {
		return nil, errors.New("invalid image-migrations annotation")
	}
	return parseImageMigrations(text)
}
