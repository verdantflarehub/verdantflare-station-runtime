package executor

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"strings"

	"helm.sh/helm/v3/pkg/release"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	h3Destination = "sha256:9522fb3bcd0145a80ca0150f8a4ad5a31e7fb13dc48c21b58c95c29b849e891c"
	h3Source      = "sha256:1952370d70c386666917fdded81c6f8444e5a5cacb6490926dfd2ff95ef15d2c"
	h3Identity    = "e49655b90a1122361d06b8d3414d1be4c4c023b234a26a86dddd090888e8fad8"
	h3Image       = "registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app:video-engine-cluster-control-v"
)

func h3Controller(d *appsv1.Deployment, version string) bool {
	if d == nil || d.Name != "video-engine-cluster-control" || d.Namespace != "verdantflare-app" {
		return false
	}
	p := d.Spec.Template.Spec
	return len(p.InitContainers) == 0 && len(p.Containers) == 1 && p.Containers[0].Name == "control" && p.Containers[0].Image == h3Image+version
}

// This proof expires on the first Helm revision change. Compare copies only.
// The actual Deployment and the signed target must never be rewritten.
func h3Original(rel *release.Release, t Target, station, org, digest string, live *appsv1.Deployment) bool {
	if digest != h3Destination || t.AppID != "video-engine-cluster" || t.Version != "0.1.21" || t.ForceUpgrade ||
		rel == nil || rel.Name != t.AppID || rel.Namespace != "verdantflare-app" || rel.Version != 13 || releasePackageDigest(rel) != h3Source ||
		!h3Controller(live, "0.1.20-dev.51111246135") || live.DeletionTimestamp != nil || string(live.UID) != t.ExpectedUID {
		return false
	}
	a := live.Annotations
	if a[ownerKey] != station || a[orgKey] != org || a[installationKey] != t.InstallationID || a[appKey] != t.AppID || "sha256:"+a[hashKey] != h3Source {
		return false
	}
	id := sha256.Sum256([]byte(strings.Join([]string{station, org, t.InstallationID, a[hashKey], t.ExpectedUID}, "\n")))
	if hex.EncodeToString(id[:]) != h3Identity {
		return false
	}
	t.OCIChart = &OCIChartMeta{PackageDigest: digest}
	values := map[string]any{}
	applyVideoBridgeSite(t, station, org, values)
	if values["h3Bridge"] == nil {
		return false
	}
	old, err := renderedChartDeployment(rel.Manifest, live.Name, live.Namespace)
	return err == nil && h3Controller(old, "0.1.18")
}

func h3Observed(obj runtime.Object) *appsv1.Deployment {
	fields, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return nil
	}
	var live appsv1.Deployment
	if runtime.DefaultUnstructuredConverter.FromUnstructured(fields, &live) != nil {
		return nil
	}
	return &live
}

func h3RecordedCopy(obj runtime.Object) (runtime.Object, error) {
	data, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj.DeepCopyObject())
	if err != nil {
		return nil, err
	}
	list, _, err := unstructured.NestedSlice(data, "spec", "template", "spec", "containers")
	if err != nil || len(list) != 1 {
		return nil, errors.New("H3 source container changed")
	}
	c, ok := list[0].(map[string]interface{})
	if !ok || c["name"] != "control" || c["image"] != h3Image+"0.1.20-dev.51111246135" {
		return nil, errors.New("invalid H3 source container")
	}
	c["image"] = h3Image + "0.1.18"
	if err := unstructured.SetNestedSlice(data, list, "spec", "template", "spec", "containers"); err != nil {
		return nil, err
	}
	return &unstructured.Unstructured{Object: data}, nil
}
