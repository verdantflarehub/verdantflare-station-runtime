package executor

import "errors"

const museAccountFlag = "museAccountBinding"

func museParticipant(app string) bool {
	return app == "muse" || app == "image-mcp" || app == "video-mcp"
}

// A verified installation selects only the reference. Runtime never handles
// the account or the browser's credentials. Legacy charts must not opt in.
func applyMuseAccountSite(t Target, station, org string, values map[string]any) {
	if museParticipant(t.AppID) && t.OCIChart != nil && t.OCIChart.Values[museAccountFlag] == false &&
		matchesBridgeSite(t, station, org, "STATION_MUSE_ACCOUNT_TARGETS") {
		values[museAccountFlag] = true
	}
}

func checkMuseAccountUpgrade(app string, previous, next map[string]any) error {
	if museParticipant(app) && previous[museAccountFlag] == true && next[museAccountFlag] != true {
		return errors.New("Muse account binding is active: configure the verified target package before upgrading")
	}
	return nil
}
