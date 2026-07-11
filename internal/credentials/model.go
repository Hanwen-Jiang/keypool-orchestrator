package credentials

import "time"

type Protocol string

const (
	ProtocolGHSession    Protocol = "gh-session"
	ProtocolMailRegister Protocol = "mail-register"
)

type UpstreamGroup struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Balance struct {
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency"`
}

type Provenance struct {
	JobID             string            `json:"jobId"`
	AttemptID         string            `json:"attemptId"`
	ProfileRevisionID string            `json:"profileRevisionId"`
	Protocol          Protocol          `json:"protocol"`
	SiteVersion       string            `json:"siteVersion"`
	ConnectorVersions map[string]string `json:"connectorVersions"`
	InputHashes       map[string]string `json:"inputHashes"`
	AcquiredAt        string            `json:"acquiredAt"`
}

type UpstreamCredential struct {
	SchemaVersion     string         `json:"schemaVersion"`
	CredentialID      string         `json:"credentialId"`
	SiteID            string         `json:"siteId"`
	APIBaseURL        string         `json:"apiBaseUrl"`
	SecretRef         string         `json:"secretRef"`
	Platform          string         `json:"platform"`
	ProtocolHints     []string       `json:"protocolHints"`
	UpstreamGroup     *UpstreamGroup `json:"upstreamGroup,omitempty"`
	Models            []string       `json:"models"`
	Balance           *Balance       `json:"balance,omitempty"`
	SourceIdentityRef string         `json:"sourceIdentityRef"`
	Provenance        Provenance     `json:"provenance"`
}

type NormalizeOptions struct {
	Protocol          Protocol
	JobID             string
	AttemptID         string
	ProfileRevisionID string
	SourceIdentityRef string
	SiteVersion       string
	ConnectorVersions map[string]string
	APIBaseURL        string
	Platform          string
	ProtocolHints     []string
	GroupNames        map[string]string
	Models            []string
	Balance           *Balance
	BalanceCurrency   string
	AcquiredAt        time.Time
}

type NormalizedCredential struct {
	Credential UpstreamCredential
	DedupeKey  string
}
