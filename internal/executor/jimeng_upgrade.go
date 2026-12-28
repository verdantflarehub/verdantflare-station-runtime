package executor

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"helm.sh/helm/v3/pkg/release"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	jimengSource      = "sha256:f785ef4cbc3b3f257ac8941990b7187948e7aa4f6dbdaec4e44fb12327cebf6d"
	jimengDestination = "sha256:b3fa0c47f97f45a8e37640fb2113941f0baa4193f1b9ac6596be9bca10f967d3"
	jimengIdentity    = "5d853891d97f4039d8be2fceb590b9551a18f74829074cacecd6edd7cda68198"
	jimengRecorded    = "5fc9437067bda459416e99906f6340394300669bef92f36d9911afc478f110ad"
	jimengObserved    = "c54ea6b3f658c5700e2e91af130e3543279b9cd61eb35f854684610839681609"
)

func jimengSum(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

// Only the original revision and the approved target may compare the pre-applied
// display name against its recorded value. Never mutate either Kubernetes object.
func jimengComparison(rel *release.Release, t Target, station, org, digest string, expected, live runtime.Object) runtime.Object {
	if t.AppID != "jimeng" || t.Version != "0.1.16" || digest != jimengDestination ||
		rel == nil || rel.Name != t.AppID || rel.Namespace != "verdantflare-app" || rel.Version != 7 ||
		releasePackageDigest(rel) != jimengSource || !releaseBoundToInstallation(rel, t, station, org) {
		return live
	}
	want, err := runtime.DefaultUnstructuredConverter.ToUnstructured(expected)
	if err != nil {
		return live
	}
	got, err := runtime.DefaultUnstructuredConverter.ToUnstructured(live.DeepCopyObject())
	if err != nil {
		return live
	}
	cm := &unstructured.Unstructured{Object: got}
	if cm.GetName() != "jimeng-channel-metadata" || cm.GetNamespace() != rel.Namespace || cm.GetDeletionTimestamp() != nil ||
		jimengSum(strings.Join([]string{station, org, t.InstallationID, t.ExpectedUID, string(cm.GetUID())}, "\n")) != jimengIdentity {
		return live
	}
	a, _, err := unstructured.NestedStringMap(want, "data")
	if err != nil || len(a) != 1 || jimengSum(a["channel.yaml"]) != jimengRecorded {
		return live
	}
	b, _, err := unstructured.NestedStringMap(got, "data")
	if err != nil || len(b) != 1 || jimengSum(b["channel.yaml"]) != jimengObserved || got["immutable"] != nil || got["binaryData"] != nil {
		return live
	}
	if err := unstructured.SetNestedStringMap(got, a, "data"); err != nil {
		return live
	}
	return cm
}
