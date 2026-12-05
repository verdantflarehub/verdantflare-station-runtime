// Package recoverybaseline reads operator-controlled, expiring repair evidence.
// It confers no user permission and is never populated from a lifecycle request.
package recoverybaseline

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"regexp"
	"time"

	"github.com/google/uuid"
)

const Env = "STATION_APP_RECOVERY_BASELINES_FILE"
const AdoptionEnv = "STATION_APP_ADOPTION_BASELINES_FILE"

var digestPattern = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
var identifierPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

type Resource struct {
	UID    string `json:"uid"`
	Digest string `json:"digest"`
}
type Claim struct {
	UID        string `json:"uid"`
	VolumeName string `json:"volumeName"`
}

type Adoption struct {
	ManifestDigest string           `json:"manifestDigest"`
	LeaseHolder    string           `json:"leaseHolder,omitempty"`
	LeaseStage     string           `json:"leaseStage,omitempty"`
	Claims         map[string]Claim `json:"claims"`
}

type Baseline struct {
	ID                  string              `json:"id"`
	StationID           string              `json:"stationId"`
	OrganizationID      string              `json:"organizationId"`
	AppID               string              `json:"appId"`
	InstallationID      string              `json:"installationId"`
	WorkloadUID         string              `json:"workloadUID"`
	Namespace           string              `json:"namespace"`
	WorkloadName        string              `json:"workloadName"`
	HelmRevision        int                 `json:"helmRevision"`
	ManifestDigest      string              `json:"manifestDigest"`
	ConfigDigest        string              `json:"configDigest"`
	TemplateHash        string              `json:"templateHash"`
	TargetVersion       string              `json:"targetVersion"`
	TargetPackageDigest string              `json:"targetPackageDigest"`
	CreatedAt           time.Time           `json:"createdAt"`
	ExpiresAt           time.Time           `json:"expiresAt"`
	Resources           map[string]Resource `json:"resources"`
	Adoption            *Adoption           `json:"adoption,omitempty"`
	Digest              string              `json:"-"`
}

func Hash(v any) string         { b, _ := json.Marshal(v); return BytesHash(b) }
func BytesHash(b []byte) string { h := sha256.Sum256(b); return "sha256:" + hex.EncodeToString(h[:]) }

func Load(path string) ([]Baseline, error) {
	if path == "" {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("recovery evidence unavailable")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, (64<<10)+1))
	if err != nil || len(raw) > 64<<10 {
		return nil, errors.New("recovery evidence exceeds limit")
	}
	var cfg struct {
		SchemaVersion int               `json:"schemaVersion"`
		Baselines     []json.RawMessage `json:"baselines"`
	}
	decode := func(b []byte, v any) error {
		d := json.NewDecoder(bytes.NewReader(b))
		d.DisallowUnknownFields()
		if err := d.Decode(v); err != nil {
			return err
		}
		if d.Decode(new(any)) != io.EOF {
			return errors.New("trailing recovery evidence")
		}
		return nil
	}
	if decode(raw, &cfg) != nil || cfg.SchemaVersion != 1 || len(cfg.Baselines) > 16 {
		return nil, errors.New("invalid recovery evidence")
	}
	var out []Baseline
	seen := map[string]bool{}
	for _, raw := range cfg.Baselines {
		var b Baseline
		if decode(raw, &b) != nil || !identifierPattern.MatchString(b.ID) || seen[b.ID] || b.StationID == "" || b.OrganizationID == "" || b.InstallationID == "" || b.WorkloadUID == "" || !identifierPattern.MatchString(b.AppID) || !identifierPattern.MatchString(b.Namespace) || !identifierPattern.MatchString(b.WorkloadName) || b.HelmRevision < 1 || !digestPattern.MatchString(b.ManifestDigest) || !digestPattern.MatchString(b.ConfigDigest) || !digestPattern.MatchString(b.TargetPackageDigest) || b.TargetVersion == "" || len(b.Resources) == 0 || len(b.Resources) > 32 || b.CreatedAt.IsZero() || !b.ExpiresAt.After(b.CreatedAt) || b.ExpiresAt.Sub(b.CreatedAt) > 48*time.Hour || (b.TemplateHash != "" && !digestPattern.MatchString("sha256:"+b.TemplateHash)) {
			return nil, errors.New("invalid recovery snapshot")
		}
		if b.Adoption != nil && !validAdoption(b) {
			return nil, errors.New("invalid adoption snapshot")
		}
		for key, r := range b.Resources {
			if key == "" || r.UID == "" || !digestPattern.MatchString(r.Digest) {
				return nil, errors.New("invalid recovery resource")
			}
		}
		var canonical any
		if json.Unmarshal(raw, &canonical) != nil {
			return nil, errors.New("invalid recovery JSON")
		}
		b.Digest = Hash(canonical)
		seen[b.ID] = true
		out = append(out, b)
	}
	return out, nil
}
func (b Baseline) Current(now time.Time) bool {
	return !now.Before(b.CreatedAt) && now.Before(b.ExpiresAt)
}
func Find(path, id, digest string, now time.Time) (Baseline, error) {
	all, err := Load(path)
	if err != nil {
		return Baseline{}, err
	}
	for _, b := range all {
		if b.ID == id && b.Digest == digest && b.Current(now) {
			return b, nil
		}
	}
	return Baseline{}, errors.New("recovery snapshot changed, expired or missing")
}

func validAdoption(b Baseline) bool {
	id, err := uuid.Parse(b.InstallationID)
	if err != nil || id.Version() != 7 || id.String() != b.InstallationID ||
		b.TemplateHash != "" || !digestPattern.MatchString(b.Adoption.ManifestDigest) ||
		len(b.Adoption.Claims) == 0 || len(b.Adoption.Claims) > 16 {
		return false
	}
	if (b.Adoption.LeaseHolder != "" || b.Adoption.LeaseStage != "") &&
		(!identifierPattern.MatchString(b.Adoption.LeaseHolder) || !identifierPattern.MatchString(b.Adoption.LeaseStage)) {
		return false
	}
	for name, claim := range b.Adoption.Claims {
		uid, err := uuid.Parse(claim.UID)
		if !identifierPattern.MatchString(name) || !identifierPattern.MatchString(claim.VolumeName) ||
			err != nil || uid == uuid.Nil || uid.String() != claim.UID {
			return false
		}
	}
	return true
}
