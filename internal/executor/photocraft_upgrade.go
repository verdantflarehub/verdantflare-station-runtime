package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/release"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	pcSource      = "sha256:d80f959e1384c5bb4843d11b059230bea9923ac6a57202f1ce39be0d9c0277d9"
	pcDestination = "sha256:1f68afcb610fa9d0e1ff9b6ffdd4303c082f30fcdd2b1103ebb4a84225945108"
	pcIdentity    = "f49307777694d2a082233daddd15b46c41f164484db6ad576e00e1d6d26a5cab"
	pcRepository  = "registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app:photocraft"
	pcRecorded    = pcRepository + "-control-v0.2.3"
	pcObserved    = pcRepository + "-control-v0.2.5"
	pcEngine      = pcRepository + "-v0.1.18"
)

func pcDeployment(d *appsv1.Deployment, control, engine string) bool {
	if d == nil || d.Name != "photocraft-control" || d.Namespace != "verdantflare-app" || d.DeletionTimestamp != nil {
		return false
	}
	p := d.Spec.Template.Spec
	return len(p.InitContainers) == 0 && len(p.Containers) == 2 && p.Containers[0].Name == "control" && p.Containers[0].Image == control && p.Containers[1].Name == "engine" && p.Containers[1].Image == engine
}

// Only the already running revision 3 pair may be compared with the recorded
// control image. Bind the actual Pod through its ReplicaSet on every check.
func pcOriginal(cfg *action.Configuration, rel *release.Release, t Target, station, org, digest string, live *appsv1.Deployment) bool {
	if digest != pcDestination || t.AppID != "photocraft" || t.Version != "0.2.13" || t.ForceUpgrade ||
		rel == nil || rel.Name != t.AppID || rel.Version != 3 || rel.Namespace != "verdantflare-app" || releasePackageDigest(rel) != pcSource ||
		!pcDeployment(live, pcObserved, pcEngine) || string(live.UID) != t.ExpectedUID || live.Status.ReadyReplicas != 1 || live.Status.UpdatedReplicas != 1 || live.Status.ObservedGeneration != live.Generation {
		return false
	}
	a := live.Annotations
	if a[ownerKey] != station || a[orgKey] != org || a[installationKey] != t.InstallationID || a[appKey] != t.AppID || "sha256:"+a[hashKey] != pcSource {
		return false
	}
	id := sha256.Sum256([]byte(strings.Join([]string{station, org, t.InstallationID, a[hashKey], t.ExpectedUID}, "\n")))
	if hex.EncodeToString(id[:]) != pcIdentity {
		return false
	}
	t.OCIChart = &OCIChartMeta{PackageDigest: digest}
	if !matchesBridgeSite(t, station, org, "STATION_PHOTOCRAFT_SPEC_TARGETS") {
		return false
	}
	old, err := renderedChartDeployment(rel.Manifest, live.Name, live.Namespace)
	if err != nil || !pcDeployment(old, pcRecorded, pcEngine) || cfg == nil || cfg.RESTClientGetter == nil {
		return false
	}
	client, err := cfg.KubernetesClientSet()
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	pods, err := client.CoreV1().Pods(live.Namespace).List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/name=photocraft-control"})
	if err != nil || len(pods.Items) != 1 {
		return false
	}
	pod := &pods.Items[0]
	owner := metav1.GetControllerOf(pod)
	if owner == nil || owner.Kind != "ReplicaSet" || pod.DeletionTimestamp != nil || len(pod.Status.ContainerStatuses) != 2 {
		return false
	}
	rs, err := client.AppsV1().ReplicaSets(live.Namespace).Get(ctx, owner.Name, metav1.GetOptions{})
	if err != nil || rs.UID != owner.UID || !metav1.IsControlledBy(rs, live) || rs.DeletionTimestamp != nil {
		return false
	}
	digests := map[string]string{"control": "a089cd18efa8f65153070a5827f59353022a356a2cce815eda5f60481149f4e8", "engine": "443f2d4c40b2483645d46d17c39434b12c1b8e78847b85468c54a265ed2c3e62"}
	for _, c := range pod.Status.ContainerStatuses {
		want, ok := digests[c.Name]
		if !ok || !c.Ready || !strings.HasSuffix(c.ImageID, "sha256:"+want) {
			return false
		}
		delete(digests, c.Name)
	}
	return len(digests) == 0
}

func pcRecordedCopy(obj runtime.Object) (runtime.Object, error) {
	if !pcDeployment(h3Observed(obj), pcObserved, pcEngine) {
		return nil, errors.New("PhotoCraft source changed")
	}
	data, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj.DeepCopyObject())
	if err != nil {
		return nil, err
	}
	list, _, err := unstructured.NestedSlice(data, "spec", "template", "spec", "containers")
	if err != nil || len(list) != 2 {
		return nil, errors.New("PhotoCraft container set changed")
	}
	c, ok := list[0].(map[string]any)
	if !ok || c["name"] != "control" || c["image"] != pcObserved {
		return nil, errors.New("PhotoCraft controller changed")
	}
	c["image"] = pcRecorded
	if err := unstructured.SetNestedSlice(data, list, "spec", "template", "spec", "containers"); err != nil {
		return nil, err
	}
	return &unstructured.Unstructured{Object: data}, nil
}
