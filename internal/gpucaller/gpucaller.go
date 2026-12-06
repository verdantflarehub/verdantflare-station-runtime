// Package gpucaller holds the convention shared by the executor, which mints a
// GPU scheduler token for each installed App that declares itself a scheduler
// client, and the scheduler, which admits those tokens without a restart.
package gpucaller

// ClientLabel on an App Deployment's pod template declares that the App calls
// the GPU scheduler. It is the same label the App NetworkPolicies already use.
const ClientLabel = "verdantflare.io/gpu-scheduler-client"

// CallerLabel marks a Runtime-minted caller Secret; its value is the caller kind.
const CallerLabel = "verdantflare.ai/gpu-scheduler-caller"

// AppIDLabel carries the App identity the token authenticates as.
const AppIDLabel = "verdantflare.ai/app-id"

// TokenKey is the Secret data key the App reads as its bearer token.
const TokenKey = "token"

// ConsumerKind is the only caller kind Runtime mints for Apps.
const ConsumerKind = "consumer"

// SecretName is the fixed Secret an App Chart references for its token.
func SecretName(appID string) string { return appID + "-gpu-scheduler-client" }

// reserved App identities carry platform privileges in the scheduler and
// must never be claimed by an installed App.
var reserved = map[string]bool{"station-core": true, "app-resources": true, "resources": true, "station-admin": true}

// Reserved reports whether appID may not be minted dynamically.
func Reserved(appID string) bool { return reserved[appID] }
