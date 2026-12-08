package appstate

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
)

type Observer struct {
	Client        kubernetes.Interface
	Core          Reporter
	Namespaces    []string
	HealthTargets []HealthTarget
}

const appCenterServiceAnnotation = "verdantflare.ai/appcenter-service"

func excludedFromAppCenter(d *appsv1.Deployment) bool {
	if d == nil {
		return false
	}
	return d.Annotations[appCenterServiceAnnotation] == "false"
}

func observation(d *appsv1.Deployment, deleted bool) ResourceObservation {
	a := d.Annotations
	identityValue := func(key string) string {
		v := a["station.verdantflare.com/"+key]
		if len(v) > 128 {
			return "!invalid"
		}
		return v
	}
	o := ResourceObservation{Namespace: d.Namespace, Name: d.Name, UID: string(d.UID), ResourceVersion: d.ResourceVersion,
		StationID: identityValue("station-id"), OrganizationID: identityValue("organization-id"), InstallationID: identityValue("installation-id"), InstanceID: identityValue("instance-id"), AppID: identityValue("app-id"),
		Generation: d.Generation, ObservedGeneration: d.Status.ObservedGeneration, Desired: 1, Replicas: d.Status.Replicas, Ready: d.Status.ReadyReplicas, Updated: d.Status.UpdatedReplicas, Available: d.Status.AvailableReplicas, Terminating: d.DeletionTimestamp != nil, Deleted: deleted, Health: "not_checked",
		Metadata: observationMetadata(d)}
	if d.Spec.Replicas != nil {
		o.Desired = *d.Spec.Replicas
	}
	for _, condition := range d.Status.Conditions {
		if condition.Type == appsv1.DeploymentProgressing && condition.Status == corev1.ConditionFalse && condition.Reason == "ProgressDeadlineExceeded" {
			o.ProgressFailed = true
		}
		if condition.Type == appsv1.DeploymentReplicaFailure && condition.Status == corev1.ConditionTrue {
			o.ReplicaFailed = true
		}
	}
	return o
}

// Only a bounded allowlist crosses the stream. Labels are presentation facts,
// never proof of ownership, a trusted release, or organization visibility.
func observationMetadata(d *appsv1.Deployment) *ResourceMetadata {
	bounded := func(value string, limit int) string {
		if len(value) > limit {
			return "!invalid"
		}
		return value
	}
	a, l := d.Annotations, d.Labels
	m := &ResourceMetadata{TemplateHash: bounded(a["station.verdantflare.com/template-hash"], 128), ImagesComplete: true, Images: []ResourceImage{},
		Discovery: ResourceDiscovery{Enabled: l["apps.verdantflare.com/managed"] == "true",
			AppID: bounded(l["app.kubernetes.io/name"], 128), GroupID: bounded(l["apps.verdantflare.com/group"], 128),
			Brand: bounded(l["apps.verdantflare.com/brand"], 128), Version: bounded(l["app.kubernetes.io/version"], 128),
			DisplayName: bounded(a["apps.verdantflare.com/display-name"], 512), Models: bounded(a["apps.verdantflare.com/models"], 4096), Source: bounded(a["apps.verdantflare.com/source"], 1024)}}
	for key := range a {
		if strings.HasPrefix(key, "station.verdantflare.com/") {
			m.OwnershipMarked = true
			break
		}
	}
	if len(d.Spec.Template.Spec.Containers) == 0 || len(d.Spec.Template.Spec.Containers) > 64 {
		m.ImagesComplete = false
		return m
	}
	for _, c := range d.Spec.Template.Spec.Containers {
		if c.Name == "" || len(c.Name) > 63 || c.Image == "" || len(c.Image) > 2048 {
			m.Images, m.ImagesComplete = []ResourceImage{}, false
			return m
		}
		m.Images = append(m.Images, ResourceImage{Component: c.Name, Image: c.Image})
	}
	return m
}

func (o *Observer) inventory(ctx context.Context) ([]ResourceObservation, map[string]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	resources := []ResourceObservation{}
	versions := map[string]string{}
	seen := map[string]bool{}
	for _, ns := range o.Namespaces {
		next := ""
		pages := map[string]bool{}
		for {
			list, err := o.Client.AppsV1().Deployments(ns).List(ctx, metav1.ListOptions{Limit: 500, Continue: next})
			if err != nil {
				return nil, nil, ErrUnavailable
			}
			if list.ResourceVersion == "" || (versions[ns] != "" && versions[ns] != list.ResourceVersion) {
				return nil, nil, ErrResync
			}
			versions[ns] = list.ResourceVersion
			for i := range list.Items {
				d := &list.Items[i]
				if excludedFromAppCenter(d) {
					continue
				}
				key := ns + "/" + d.Name
				if d.Namespace != ns || d.Name == "" || d.UID == "" || d.ResourceVersion == "" || seen[key] {
					return nil, nil, ErrResync
				}
				seen[key] = true
				resources = append(resources, observation(d, false))
				if len(resources) > 10000 {
					return nil, nil, ErrInvalid
				}
			}
			next = list.Continue
			if next == "" {
				break
			}
			if pages[next] {
				return nil, nil, ErrResync
			}
			pages[next] = true
		}
	}
	return resources, versions, nil
}

type resourceEvent struct{ Object ResourceObservation }

func (o *Observer) watch(ctx context.Context, versions map[string]string) (<-chan resourceEvent, <-chan error, func(), error) {
	ctx, cancel := context.WithTimeout(ctx, 75*time.Second)
	updates := make(chan resourceEvent, 256)
	failures := make(chan error, 1)
	var streams []watch.Interface
	var wg sync.WaitGroup
	stop := func() {
		cancel()
		for _, stream := range streams {
			stream.Stop()
		}
		wg.Wait()
	}
	for _, ns := range o.Namespaces {
		timeout := int64(70)
		stream, err := o.Client.AppsV1().Deployments(ns).Watch(ctx, metav1.ListOptions{ResourceVersion: versions[ns], AllowWatchBookmarks: true, TimeoutSeconds: &timeout})
		if err != nil {
			stop()
			return nil, nil, func() {}, ErrResync
		}
		streams = append(streams, stream)
		wg.Add(1)
		go func(ns string, stream watch.Interface) {
			defer wg.Done()
			defer stream.Stop()
			fail := func() {
				select {
				case failures <- ErrResync:
				default:
				}
			}
			for {
				select {
				case <-ctx.Done():
					return
				case event, ok := <-stream.ResultChan():
					if !ok {
						fail()
						return
					}
					if event.Type == watch.Bookmark {
						continue
					}
					if event.Type != watch.Added && event.Type != watch.Modified && event.Type != watch.Deleted {
						fail()
						return
					}
					d, valid := event.Object.(*appsv1.Deployment)
					if !valid || d.Namespace != ns || d.UID == "" || d.ResourceVersion == "" {
						fail()
						return
					}
					if excludedFromAppCenter(d) {
						continue
					}
					select {
					case updates <- resourceEvent{observation(d, event.Type == watch.Deleted)}:
					case <-ctx.Done():
						return
					default:
						fail()
						return
					}
				}
			}
		}(ns, stream)
	}
	return updates, failures, stop, nil
}

func (o *Observer) Session(ctx context.Context) error {
	healthClient := newHealthClient()
	defer healthClient.CloseIdleConnections()
	return o.session(ctx, healthClient)
}

func (o *Observer) session(ctx context.Context, healthClient *http.Client) error {
	if !validHealthTargets(o.HealthTargets, o.Namespaces) {
		return ErrInvalid
	}
	stream, err := o.Core.Open(ctx)
	if err != nil {
		return err
	}
	defer stream.Close()
	for {
		resources, versions, err := o.inventory(ctx)
		if err != nil {
			return err
		}
		listedAt := time.Now()
		syncID := uuid.NewString()
		if err = stream.Send(SnapshotBegin{1, "snapshot-begin", syncID}); err != nil {
			return err
		}
		if err = sendSnapshotObjects(stream, syncID, resources); err != nil {
			return err
		}
		if err = stream.Send(SnapshotEnd{1, "snapshot-end", syncID, len(resources)}); err != nil {
			return err
		}
		updates, failures, stop, err := o.watch(ctx, versions)
		if err != nil {
			return err
		}
		timer := time.NewTimer(time.Until(listedAt.Add(60 * time.Second)))
		health := startHealthRound(ctx, o.HealthTargets, resources, healthClient)
		heartbeat := time.NewTicker(10 * time.Second)
		resync := false
		var result error
		for !resync && result == nil {
			select {
			case <-failures:
				resync = true
			default:
			}
			if resync {
				break
			}
			select {
			case <-ctx.Done():
				result = ctx.Err()
			case <-timer.C:
				resync = true
			case <-failures:
				resync = true
			case event, ok := <-stream.Events():
				if !ok {
					result = ErrUnavailable
				} else if event.Err != nil {
					result = event.Err
				} else {
					resync = true
				}
			case <-heartbeat.C:
				if !time.Now().Before(listedAt.Add(60 * time.Second)) {
					resync = true
					break
				}
				select {
				case <-failures:
					resync = true
				default:
				}
				if !resync {
					result = stream.Send(Heartbeat{1, "heartbeat"})
				}
			case update := <-updates:
				fact := update.Object
				health.update(fact)
				if fact.Deleted {
					result = stream.Send(Delete{1, "delete", fact.Namespace, fact.Name, fact.UID})
				} else {
					result = stream.Send(Upsert{1, "upsert", fact})
				}
			case sample := <-health.results:
				if health.current(sample) {
					result = stream.Send(sample.frame)
				}
			}
		}
		timer.Stop()
		heartbeat.Stop()
		health.stop()
		stop()
		if result != nil {
			return result
		}
	}
}

func sendSnapshotObjects(stream Stream, syncID string, resources []ResourceObservation) error {
	// Annotation strings can expand when JSON-escaped. Bound bytes as well as
	// object count so one valid but unusual annotation cannot stop collection.
	start, size := 0, 0
	for index, o := range resources {
		raw, err := json.Marshal(o)
		if err != nil || len(raw) > (1<<20)-512 {
			return ErrInvalid
		}
		if index-start == 500 || size+len(raw)+1 > (1<<20)-512 {
			if err = stream.Send(SnapshotObjects{1, "snapshot-objects", syncID, resources[start:index]}); err != nil {
				return err
			}
			start, size = index, 0
		}
		size += len(raw) + 1
	}
	if start < len(resources) {
		return stream.Send(SnapshotObjects{1, "snapshot-objects", syncID, resources[start:]})
	}
	return nil
}

func (o *Observer) Run(ctx context.Context, logger *slog.Logger) error {
	if o == nil || o.Client == nil || o.Core == nil || len(o.Namespaces) == 0 {
		return ErrInvalid
	}
	delay := time.Second
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		started := time.Now()
		err := o.Session(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrInvalid) {
			return err
		}
		if time.Since(started) >= 30*time.Second {
			delay = time.Second
		}
		wait := delay
		var busy Busy
		if errors.As(err, &busy) {
			wait = busy.Delay
		} else {
			delay = min(2*delay, 10*time.Second)
		}
		wait += time.Duration(rand.IntN(250)) * time.Millisecond
		if logger != nil {
			logger.Warn("app_state_observer_resynchronizing")
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
