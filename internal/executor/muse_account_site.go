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
		return
	}
	if museParticipant(t.AppID) && t.OCIChart != nil && t.OCIChart.Values[museAccountFlag] == false &&
		matchesBridgeSite(t, station, org, "STATION_MUSE_ACCOUNT_TARGETS") {
		values[museAccountFlag] = true
	}
}

func checkMuseAccountUpgrade(app string, previous, next map[string]any) error {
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
