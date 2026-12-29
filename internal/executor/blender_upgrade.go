package executor

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/instances"
	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/release"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
)

const (
	blenderFrom     = "sha256:896378b503b1bd583c7394db85be224531a5e3bcdd9f645b7c682a75801cb329"
	blenderTo       = "sha256:916062fe1e63143799702428ceabd81827201ba3f10d3213bbd08036f80980e9"
	blenderManifest = "sha256:2d54129848b5a8e856411185a8957ab01c793358fb5e0d67df89bafa8e60509c"
	blenderImage    = "registry.cn-qingdao.aliyuncs.com/wod/verdantflare-app:blender-v0.1."
	blenderNS       = "verdantflare-app"
	blenderRead     = `import os,sqlite3,hashlib,json
db=sqlite3.connect("file:"+os.environ["BLENDER_DATABASE"]+"?mode=ro",uri=True)
db.execute("PRAGMA query_only=on")
db.execute("BEGIN")
rows=db.execute("select o.id,o.subject,o.instance,o.key,o.digest,o.state,o.result,s.details from operations o left join saves s on s.operation=o.id where o.state in ('unknown','retryable') order by o.id").fetchall()

def require(condition):
    if not condition:
        raise ValueError("Blender maintenance evidence changed")
require(len(rows)==25 and sum(r[-1]!=None for r in rows)==7)
require(hashlib.sha256(repr(rows).encode()).hexdigest()=="15947cedcc332e0822f0612edcbb2a1cbed00c3a4208e043bc75afbfe4188f69")
require(not db.execute("select 1 from sessions where expires>unixepoch()").fetchone())
require(not db.execute("select 1 from operations where state='running'").fetchone())
cmd,=db.execute("select id,instance,org,subject,action,input from instance_commands where state='running'")
op,instance,org,user,action,raw=cmd
require(action=="start" and all(r[2]!=instance for r in rows))
require(hashlib.sha256(instance.encode()).hexdigest()=="eb94c9e241cad27ac4daa1e49797fc6c7a838fca3251bb53287cec1f189e68bd")
project,=db.execute("select project from instance_directory where id=? and org=? and operation=? and state='starting' and enabled=1 and source='dynamic'",(instance,org,op)).fetchone()
p=json.loads(raw)
require(not p.get("recover_execution"))
require(hashlib.sha256("|".join([p["station_id"],org,instance,op]).encode()).hexdigest()=="b8712bf7ea6202f3643b8da86b867549abd069fdf55cbddaa4687e643e761899")
require(set(p["source"])=={"source_revision_id","sha256","size","empty"})
request=dict(p["source"],operation_id=op,create_operation_id=p["create_operation_id"],station_id=p["station_id"],organization_id=org,user_id=user,project_id=project,instance_id=instance,profile_id=p["profile_id"])
print(json.dumps(request))`
)

var errBlender = errors.New("Blender first start maintenance evidence changed")

func blenderBound(d *appsv1.Deployment, station, org, installation, digest string) bool {
	if d == nil || d.Namespace != blenderNS || d.Name != "blender-manager" || d.DeletionTimestamp != nil {
		return false
	}
	a := d.Annotations

	return a[ownerKey] == station && a[orgKey] == org && a[installationKey] == installation && a[appKey] == "blender" && "sha256:"+a[hashKey] == digest && blenderIdentity(station, org, installation, string(d.UID))
}
func blenderIdentity(station, org, installation, uid string) bool {
	identity := strings.Join([]string{station, org, installation, uid}, "|")
	return fmt.Sprintf("%x", sha256.Sum256([]byte(identity))) == "fc988d13fb53f924cbcec046756fc5275bfbc4c03b91c7c57e1e86a23a0696ad"
}

func blenderSpec(p corev1.PodSpec, version string) bool {
	if len(p.InitContainers) != 0 || len(p.Containers) != 1 {
		return false
	}
	c := p.Containers[0]
	if c.Name != "app" || c.Image != blenderImage+version || len(c.Env) != 13 {
		return false
	}
	seen := map[string]bool{}
	for _, v := range c.Env {
		if seen[v.Name] {
			return false
		}
		seen[v.Name] = true
		switch v.Name {
		case "BLENDER_OBSERVE_INSTANCES":
			if v.ValueFrom != nil || v.Value != "true" {
				return false
			}
		case "BLENDER_RECONCILE_IDS":
			if v.ValueFrom != nil || fmt.Sprintf("%x", sha256.Sum256([]byte(v.Value))) != "eb94c9e241cad27ac4daa1e49797fc6c7a838fca3251bb53287cec1f189e68bd" {
				return false
			}
		}
	}
	return seen["BLENDER_OBSERVE_INSTANCES"] && seen["BLENDER_RECONCILE_IDS"]
}

func blenderOriginal(rel *release.Release, t Target, station, org, digest string, d *appsv1.Deployment) bool {
	if t.AppID != "blender" || t.Version != "0.1.30" || t.ForceUpgrade || digest != blenderTo || rel == nil || rel.Name != "blender" || rel.Namespace != blenderNS || rel.Version != 12 || releasePackageDigest(rel) != blenderFrom || !blenderBound(d, station, org, t.InstallationID, blenderFrom) || string(d.UID) != t.ExpectedUID || !blenderSpec(d.Spec.Template.Spec, "26") {
		return false
	}
	old, err := renderedChartDeployment(rel.Manifest, d.Name, d.Namespace)
	if err != nil || old == nil {
		return false
	}
	cs := old.Spec.Template.Spec.Containers
	return len(cs) == 1 && cs[0].Name == "app" && cs[0].Image == blenderImage+"25" && len(cs[0].Env) == 11
}

func blenderRecordedCopy(obj runtime.Object) (runtime.Object, error) {
	d := h3Observed(obj)
	if d == nil || !blenderSpec(d.Spec.Template.Spec, "26") {
		return nil, errBlender
	}
	d.Spec.Template.Spec.Containers[0].Image = blenderImage + "25"
	return d, nil
}

// Require a single stable ReplicaSet and Pod, including during the Studio pause.
func blenderPod(ctx context.Context, k kubernetes.Interface, d *appsv1.Deployment) (*corev1.Pod, error) {
	if d == nil || d.DeletionTimestamp != nil || d.Status.ObservedGeneration != d.Generation || d.Status.Replicas != 1 || d.Status.ReadyReplicas != 1 || d.Status.UpdatedReplicas != 1 || d.Status.AvailableReplicas != 1 {
		return nil, errBlender
	}
	sel, err := metav1.LabelSelectorAsSelector(d.Spec.Selector)
	if err != nil || sel.Empty() {
		return nil, errBlender
	}
	pods, err := k.CoreV1().Pods(d.Namespace).List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
	if err != nil || len(pods.Items) != 1 {
		return nil, errBlender
	}
	p := &pods.Items[0]
	owner := metav1.GetControllerOf(p)
	if p.DeletionTimestamp != nil || owner == nil || owner.Kind != "ReplicaSet" || len(p.Status.ContainerStatuses) != 1 || !p.Status.ContainerStatuses[0].Ready {
		return nil, errBlender
	}
	rs, err := k.AppsV1().ReplicaSets(d.Namespace).Get(ctx, owner.Name, metav1.GetOptions{})
	if err != nil || rs.UID != owner.UID || rs.DeletionTimestamp != nil || !metav1.IsControlledBy(rs, d) {
		return nil, errBlender
	}
	return p, nil
}

func blenderPaused(p corev1.PodSpec) bool {
	if len(p.Containers) != 1 || p.Containers[0].Name != "studio" {
		return false
	}
	n := 0
	for _, v := range p.Containers[0].Env {
		if v.Name == "STUDIO_BLENDER_SERVICE_TOKEN" {
			if v.Value != "" || v.ValueFrom != nil {
				return false
			}
			n++
		}
	}
	return n == 1
}

func (h *HelmLifecycle) blenderRequest(ctx context.Context, station, org, install string, after bool) (instances.StartRequest, error) {
	var in instances.StartRequest
	if h.Client == nil || h.Getter == nil {
		return in, errBlender
	}
	studio, err := h.Client.AppsV1().Deployments("verdantflare-station").Get(ctx, "studio", metav1.GetOptions{})
	if err != nil || !blenderPaused(studio.Spec.Template.Spec) {
		return in, errBlender
	}
	sp, err := blenderPod(ctx, h.Client, studio)
	if err != nil || !blenderPaused(sp.Spec) {
		return in, errBlender
	}
	version, packageID, imageID := "26", blenderFrom, "sha256:7039de5945cf655069e1fbf717146891b6dac8d8853c9a48759033a4a7eadd93"
	if after {
		version, packageID, imageID = "30", blenderTo, "sha256:0aa58d4aaae9ebb3ee4b7b45cbfb186d0588ad1356cc29d6edab12d6cb2f70ba"
	}
	d, err := h.Client.AppsV1().Deployments(blenderNS).Get(ctx, "blender-manager", metav1.GetOptions{})
	if err != nil || !blenderBound(d, station, org, install, packageID) || !blenderSpec(d.Spec.Template.Spec, version) {
		return in, errBlender
	}
	pod, err := blenderPod(ctx, h.Client, d)
	if err != nil || !blenderSpec(pod.Spec, version) || !strings.HasSuffix(pod.Status.ContainerStatuses[0].ImageID, imageID) {
		return in, errBlender
	}
	cfg, err := h.Getter.ToRESTConfig()
	if err != nil {
		return in, errBlender
	}
	raw, err := newFixedMaintenanceExec(cfg, h.Client, blenderRead)(ctx, blenderNS, pod.Name, "app", nil)
	if err != nil || json.Unmarshal(raw, &in) != nil || in.StationID != station || in.OrganizationID != org {
		return in, errBlender
	}
	return in, nil
}

func (h *HelmLifecycle) blenderReady(ctx context.Context, in instances.StartRequest) error {
	cfg, err := h.configuration(blenderNS)
	if err != nil {
		return errBlender
	}
	rel, err := action.NewGet(cfg).Run("blender")
	if err != nil || requireDeployedRelease(rel, blenderNS) != nil || rel.Version != 13 || releasePackageDigest(rel) != blenderTo {
		return errBlender
	}
	station, _ := rel.Config["station"].(map[string]interface{})
	install, _ := station["installationId"].(string)
	if station["stationId"] != in.StationID || station["organizationId"] != in.OrganizationID || install == "" {
		return errBlender
	}
	ok, err := releaseResourcesPresent(cfg, rel)
	if err != nil || !ok {
		return errBlender
	}
	observed, err := h.blenderRequest(ctx, in.StationID, in.OrganizationID, install, true)
	if err != nil || observed != in {
		return errBlender
	}
	return nil
}

func (h *HelmLifecycle) checkBlender(ctx context.Context, rel *release.Release, t Target, station, org string) error {
	if h.Client == nil || t.OCIChart == nil || t.OCIChart.ManifestDigest != blenderManifest || h.blender.Load() == nil {
		return errBlender
	}
	d, err := h.Client.AppsV1().Deployments(blenderNS).Get(ctx, "blender-manager", metav1.GetOptions{})
	if err != nil || !blenderOriginal(rel, t, station, org, t.OCIChart.PackageDigest, d) {
		return errBlender
	}
	in, err := h.blenderRequest(ctx, station, org, t.InstallationID, false)
	if err != nil {
		return err
	}
	return h.blender.Load().InspectFirstExit(ctx, in)
}

// Install before accepting instance calls. The Helm executor may already be running.
func (k *Kubernetes) BindBlenderFirstExit(s *instances.Service) {
	h, ok := k.Charts.(*HelmLifecycle)
	if !ok || h == nil || h.Client == nil || s == nil {
		return
	}
	s.FirstExit = &instances.FirstExit{Request: "b8712bf7ea6202f3643b8da86b867549abd069fdf55cbddaa4687e643e761899", Resources: "92392723f7830d769c5a3749bab45d7ccb01785c97181d32bbd08f84468b0170", ManagerReady: h.blenderReady}
	h.blender.Store(s)
}
