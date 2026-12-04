package executor

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/jackc/pgx/v5/pgxpool"
	"io"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

// This operation-private base is saved before writes and is never a registry
// entry. The accepted request/guard still supplies installation identity and OCI
// digests. No package bytes or credential values are added to the wire API.
type appCenterTargetBinding struct {
	SchemaVersion        int                   `json:"schemaVersion"`
	AppID                string                `json:"appId"`
	AppVersion           string                `json:"appVersion"`
	TemplateDigest       string                `json:"templateDigest"`
	Deployment           *appsv1.Deployment    `json:"deployment"`
	Services             []*corev1.Service     `json:"services"`
	InstallationBindings []InstallationBinding `json:"installationBindings,omitempty"`
}

func encodeAppCenterTarget(t Target) ([]byte, error) {
	if t.OCIChart == nil {
		return nil, nil
	}
	d := t.Deployment.DeepCopy()
	d.Status = appsv1.DeploymentStatus{}
	d.ManagedFields = nil
	d.ResourceVersion = ""
	d.UID = ""
	delete(d.Annotations, "kubectl.kubernetes.io/last-applied-configuration")
	raw, err := json.Marshal(appCenterTargetBinding{SchemaVersion: 1, AppID: t.AppID, AppVersion: t.Version, TemplateDigest: "sha256:" + hex.EncodeToString(t.Hash[:]), Deployment: d, Services: t.Services, InstallationBindings: t.InstallationBindings})
	if err != nil || len(raw) > 512<<10 {
		return nil, errors.New("accepted OCI binding exceeds limit")
	}
	return raw, nil
}
func decodeAppCenterTarget(raw []byte, app, version string, hash []byte) (Target, error) {
	var in appCenterTargetBinding
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if len(raw) > 512<<10 || decoder.Decode(&in) != nil || decoder.Decode(new(any)) != io.EOF || in.SchemaVersion != 1 || in.AppID != app || in.AppVersion != version || len(hash) != 32 || in.TemplateDigest != "sha256:"+hex.EncodeToString(hash) || in.Deployment == nil || !validName(in.Deployment.Namespace) || in.Deployment.Namespace == "default" || !validName(in.Deployment.Name) || len(in.Services) > 32 {
		return Target{}, errors.New("accepted OCI binding changed")
	}
	out := Target{AppID: app, Version: version, Deployment: in.Deployment, Services: in.Services, InstallationBindings: in.InstallationBindings}
	copy(out.Hash[:], hash)
	for _, service := range out.Services {
		if service == nil || service.Namespace != out.Deployment.Namespace || !validName(service.Name) {
			return Target{}, errors.New("accepted OCI service binding changed")
		}
	}
	if !validInstallationBindings(out) {
		return Target{}, errors.New("accepted installation inputs changed")
	}
	return out, nil
}

// Startup and readiness share this check before any lifecycle SELECT uses the
// new column. An old schema must never advertise a ready new executor.
func CheckAppCenterBindingSchema(ctx context.Context, pool *pgxpool.Pool) error {
	var exists bool
	if pool == nil {
		return errors.New("execution binding database unavailable")
	}
	err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('station.runtime_app_executions') AND attname='target_binding' AND atttypid='jsonb'::regtype AND attnum>0 AND NOT attisdropped)`).Scan(&exists)
	if err != nil || !exists {
		return errors.New("execution binding migration not ready")
	}
	return nil
}
