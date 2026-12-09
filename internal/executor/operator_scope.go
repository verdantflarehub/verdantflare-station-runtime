package executor

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/verdantflarehub/verdantflare-station-runtime/internal/operatorengine"
	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/release"
	"io"
	appsv1 "k8s.io/api/apps/v1"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"strings"
)

func operatorTemplates(ch *chart.Chart) (map[string]operatorengine.JobTemplate, error) {
	out := map[string]operatorengine.JobTemplate{}
	for _, f := range ch.Files {
		if !strings.HasPrefix(f.Name, "operator/job-templates/") || !strings.HasSuffix(f.Name, ".json") {
			continue
		}
		t, err := operatorengine.ParseJobTemplate(f.Data)
		if err != nil {
			return nil, err
		}
		if _, ok := out[t.Name]; ok {
			return nil, errors.New("duplicate operator job template")
		}
		out[t.Name] = t
	}
	return out, nil
}

// Resolve from the installed Helm release, not an in-memory candidate: this
// survives Runtime restarts and never activates templates from a failed upgrade.
func (h *HelmLifecycle) OperatorScope(ctx context.Context, namespace, appID, station string) (operatorengine.AppScope, bool, error) {
	var scope operatorengine.AppScope
	if err := ctx.Err(); err != nil {
		return scope, false, err
	}
	cfg, err := h.configuration(namespace)
	if err != nil {
		return scope, false, err
	}
	rel, err := cfg.Releases.Last(appID)
	if err != nil {
		return scope, false, err
	}
	if rel.Info == nil || rel.Info.Status != release.StatusDeployed || rel.Chart == nil || rel.Namespace != namespace {
		return scope, false, nil
	}
	decoder := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(rel.Manifest), 4096)
	var ds []*appsv1.Deployment
	for {
		var raw json.RawMessage
		err := decoder.Decode(&raw)
		if err == io.EOF {
			break
		}
		if err != nil {
			return scope, false, err
		}
		var d appsv1.Deployment
		if json.Unmarshal(raw, &d) != nil || d.Kind != "Deployment" {
			continue
		}
		ds = append(ds, &d)
	}
	primary, err := chartPrimary(ds)
	if err != nil {
		return scope, false, err
	}
	if primary.Labels[appCenterServiceLabel] != "true" || primary.Spec.Template.Spec.ServiceAccountName == "" {
		return scope, false, nil
	}
	id := primary.Annotations[installationKey]
	for _, d := range ds {
		if d.Namespace != namespace || d.Annotations[ownerKey] != station || d.Annotations[appKey] != appID || id == "" || d.Annotations[installationKey] != id {
			return scope, false, errors.New("operator installation ownership mismatch")
		}
	}
	templates, err := operatorTemplates(rel.Chart)
	if err != nil {
		return scope, false, err
	}
	scope = operatorengine.AppScope{AppID: appID, Namespace: namespace, InstallationID: id, ServiceAccount: primary.Spec.Template.Spec.ServiceAccountName, ControlDeployment: primary.Name, JobTemplates: templates}
	for _, d := range ds {
		if d.Name != primary.Name {
			scope.InferenceDeployments = append(scope.InferenceDeployments, d.Name)
		}
	}
	if len(scope.InferenceDeployments) > 0 {
		scope.InferenceDeployment = scope.InferenceDeployments[0]
	}
	return scope, true, nil
}
