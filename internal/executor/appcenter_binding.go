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
	MuseImageOriginal      bool                  `json:"museImageOriginal,omitempty"`
	MuseImageCreation      bool                  `json:"museImageCreation,omitempty"`
	MuseVideoCreation      bool                  `json:"museVideoCreation,omitempty"`
	MuseImageCollection    bool                  `json:"museImageCollection,omitempty"`
	MuseVideoCollection    bool                  `json:"museVideoCollection,omitempty"`
	MuseTransport          bool                  `json:"museTransport,omitempty"`
	UpgradeActivity        json.RawMessage       `json:"upgradeActivity,omitempty"`
	SchemaVersion          int                   `json:"schemaVersion"`
	AppID                  string                `json:"appId"`
	AppVersion             string                `json:"appVersion"`
	TemplateDigest         string                `json:"templateDigest"`
	Deployment             *appsv1.Deployment    `json:"deployment"`
	SubordinateDeployments []*appsv1.Deployment  `json:"subordinateDeployments,omitempty"`
	Services               []*corev1.Service     `json:"services"`
	InstallationBindings   []InstallationBinding `json:"installationBindings,omitempty"`
}

func sanitizeBoundDeployment(src *appsv1.Deployment) *appsv1.Deployment {
	if src == nil {
		return nil
	}
	d := src.DeepCopy()
	d.Status = appsv1.DeploymentStatus{}
	d.ManagedFields = nil
	d.ResourceVersion = ""
	d.UID = ""
	delete(d.Annotations, "kubectl.kubernetes.io/last-applied-configuration")
	return d
}

func encodeAppCenterTarget(t Target) ([]byte, error) {
	if t.OCIChart == nil {
		return nil, nil
	}
	d := sanitizeBoundDeployment(t.Deployment)
	var subs []*appsv1.Deployment
	if len(t.SubordinateDeployments) > 0 {
		subs = make([]*appsv1.Deployment, 0, len(t.SubordinateDeployments))
		for _, sub := range t.SubordinateDeployments {
			if sub != nil {
				subs = append(subs, sanitizeBoundDeployment(sub))
			}
		}
	}
	raw, err := json.Marshal(appCenterTargetBinding{MuseImageOriginal: t.museDomains.original, MuseImageCreation: t.museDomains.createImage, MuseVideoCreation: t.museDomains.createVideo, MuseImageCollection: t.museDomains.image, MuseVideoCollection: t.museDomains.video, MuseTransport: t.museTransport, SchemaVersion: 1, AppID: t.AppID, AppVersion: t.Version, TemplateDigest: "sha256:" + hex.EncodeToString(t.Hash[:]), Deployment: d, SubordinateDeployments: subs, Services: t.Services, InstallationBindings: t.InstallationBindings})
	if err != nil || len(raw) > 512<<10 {
		return nil, errors.New("accepted OCI binding exceeds limit")
	}
	return raw, nil
}
func decodeAppCenterTarget(raw []byte, app, version string, hash []byte) (Target, error) {
	var in appCenterTargetBinding
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if len(raw) > 512<<10 || decoder.Decode(&in) != nil || decoder.Decode(new(any)) != io.EOF || in.SchemaVersion != 1 || in.AppID != app || in.AppVersion != version || len(hash) != 32 || in.TemplateDigest != "sha256:"+hex.EncodeToString(hash) || in.Deployment == nil || !validName(in.Deployment.Namespace) || in.Deployment.Namespace == "default" || !validName(in.Deployment.Name) || len(in.SubordinateDeployments) > 32 || len(in.Services) > 32 {
		return Target{}, errors.New("accepted OCI binding changed")
	}
	out := Target{museDomains: museDomains{original: in.MuseImageOriginal, createImage: in.MuseImageCreation, createVideo: in.MuseVideoCreation, image: in.MuseImageCollection, video: in.MuseVideoCollection}, museTransport: in.MuseTransport, AppID: app, Version: version, Deployment: in.Deployment, SubordinateDeployments: in.SubordinateDeployments, Services: in.Services, InstallationBindings: in.InstallationBindings}
	copy(out.Hash[:], hash)
	seenSub := map[string]bool{out.Deployment.Name: true}
	for _, sub := range out.SubordinateDeployments {
		if sub == nil || sub.Namespace != out.Deployment.Namespace || !validName(sub.Name) || seenSub[sub.Name] {
			return Target{}, errors.New("accepted OCI subordinate workload binding changed")
		}
		seenSub[sub.Name] = true
	}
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
