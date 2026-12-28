package executor

import "fmt"

// Each channel moves independently. Never infer readiness from another
// channel or reuse an execution identity after the site has opted in.
var budgetSites = []struct{ binding, flag string }{
	{"STATION_GOOGLE_BUDGET_TARGETS", "googleBudgetDedicated"},
	{"STATION_GROK_BUDGET_TARGETS", "grokBudgetDedicated"},
	{"STATION_GOOGLE_FLOW_BUDGET_TARGETS", "googleFlowBudgetDedicated"},
}

func applyBudgetSite(t Target, station, org string, values map[string]any) {
	if t.AppID != "image-mcp" && t.AppID != "video-mcp" {
		return
	}
	for _, channel := range budgetSites {
		if matchesBridgeSite(t, station, org, channel.binding) {
			values[channel.flag] = true
		}
	}
}

func checkBudgetUpgrade(app string, previous, next map[string]any) error {
	if app != "image-mcp" && app != "video-mcp" {
		return nil
	}
	for _, channel := range budgetSites {
		if previous[channel.flag] == true && next[channel.flag] != true {
			return fmt.Errorf("%s is active: configure the verified target package before upgrading", channel.flag)
		}
	}
	return nil
}
