package executor

import (
	"errors"

	corev1 "k8s.io/api/core/v1"
)

const museTransportFlag = "musePrivateTransport"

type museSite struct{ station, org, installation string }

// Select before rendering either target. Only the verified archive is cached.
func (s museSite) transport(app string, meta *OCIChartMeta) (bool, bool) {
	t := Target{AppID: app, InstallationID: s.installation, OCIChart: meta}
	if !museParticipant(app) || !matchesBridgeSite(t, s.station, s.org, "STATION_MUSE_TRANSPORT_TARGETS") {
		return false, true
	}
	return true, meta.Values[museAccountFlag] == false && meta.Values[museTransportFlag] == false && matchesBridgeSite(t, s.station, s.org, "STATION_MUSE_ACCOUNT_TARGETS")
}

const (
	museImageCollection = "museImageCollection"
	museVideoCollection = "museVideoCollection"
)

const (
	museImageOriginal = "museImageOriginal"
	museImageCreation = "museImageCreation"
	museVideoCreation = "museVideoCreation"
)

// Collection survives closing the creation entry point.
type museDomains struct{ image, video, createImage, createVideo, original bool }

func (s museSite) domains(app string, meta *OCIChartMeta, transport bool) (museDomains, bool) {
	t := Target{AppID: app, InstallationID: s.installation, OCIChart: meta}
	var c museDomains
	if !museParticipant(app) {
		return c, true
	}
	c.image = app != "video-mcp" && matchesBridgeSite(t, s.station, s.org, "STATION_MUSE_IMAGE_COLLECTION_TARGETS")
	c.video = app != "image-mcp" && matchesBridgeSite(t, s.station, s.org, "STATION_MUSE_VIDEO_COLLECTION_TARGETS")
	if c.image && (!transport || meta.Values[museImageCollection] != false) ||
		c.video && (!transport || meta.Values[museVideoCollection] != false) {
		return museDomains{}, false
	}
	c.createImage = app != "video-mcp" && matchesBridgeSite(t, s.station, s.org, "STATION_MUSE_IMAGE_CREATION_TARGETS")
	c.createVideo = app != "image-mcp" && matchesBridgeSite(t, s.station, s.org, "STATION_MUSE_VIDEO_CREATION_TARGETS")
	c.original = app != "video-mcp" && matchesBridgeSite(t, s.station, s.org, "STATION_MUSE_IMAGE_ORIGINAL_TARGETS")
	if c.original && (!c.createImage || meta.Values[museImageOriginal] != false) ||
		c.createImage && (!c.image || meta.Values[museImageCreation] != false) ||
		c.createVideo && (!c.video || meta.Values[museVideoCreation] != false) {
		return museDomains{}, false
	}
	return c, true
}

func (c museDomains) apply(values map[string]any) {
	if c.original {
		values[museImageOriginal] = true
	}
	if c.createImage {
		values[museImageCreation] = true
	}
	if c.createVideo {
		values[museVideoCreation] = true
	}
	if c.image {
		values[museImageCollection] = true
	}
	if c.video {
		values[museVideoCollection] = true
	}
}

const museAccountFlag = "museAccountBinding"

func museParticipant(app string) bool {
	return app == "muse" || app == "image-mcp" || app == "video-mcp"
}

// A verified installation selects only the reference. Runtime never handles
// the account or the browser's credentials. Legacy charts must not opt in.
func applyMuseAccountSite(t Target, station, org string, values map[string]any) {
	if t.museTransport {
		values[museAccountFlag] = true
		values[museTransportFlag] = true
		t.museDomains.apply(values)
		return
	}
	if museParticipant(t.AppID) && t.OCIChart != nil && t.OCIChart.Values[museAccountFlag] == false &&
		matchesBridgeSite(t, station, org, "STATION_MUSE_ACCOUNT_TARGETS") {
		values[museAccountFlag] = true
	}
}

func checkMuseAccountUpgrade(app string, previous, next map[string]any) error {
	for _, key := range []string{museImageCollection, museVideoCollection} {
		if museParticipant(app) && previous[key] == true && next[key] != true {
			return errors.New("Muse collection is active: configure the verified target package before upgrading")
		}
	}
	if museParticipant(app) && previous[museTransportFlag] == true && next[museTransportFlag] != true {
		return errors.New("Muse transport is active: configure the verified target package before upgrading")
	}
	if museParticipant(app) && previous[museAccountFlag] == true && next[museAccountFlag] != true {
		return errors.New("Muse account binding is active: configure the verified target package before upgrading")
	}
	return nil
}

func validMuseService(app string, svc *corev1.Service) bool {
	name, port := "muse-tls", int32(9443)
	if app == "muse" {
		name, port = "orders", 8443
	}
	if svc.Spec.Type != corev1.ServiceTypeClusterIP || len(svc.Spec.Selector) == 0 || len(svc.Spec.ExternalIPs) > 0 {
		return false
	}
	found := false
	for _, p := range svc.Spec.Ports {
		if p.Name == name || p.Port == port {
			if found || p.Name != name || p.Port != port || p.TargetPort.String() != name || (p.Protocol != "" && p.Protocol != corev1.ProtocolTCP) {
				return false
			}
			found = true
		}
	}
	return found
}
