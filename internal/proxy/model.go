package proxy

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

const (
	PolicyDirect   = "direct"
	PolicyOptional = "optional"
	PolicyRequired = "required"

	OutcomeNeutral = "neutral"
	OutcomeSuccess = "success"
	OutcomeFailure = "failure"
)

var (
	ErrInvalidConfiguration = errors.New("proxy configuration is invalid")
	ErrNoUsableProxy        = errors.New("no usable proxy")
	ErrProviderUnavailable  = errors.New("proxy provider is unavailable")
)

type ManagerOptions struct {
	Now        func() time.Time
	Resolver   secrets.Resolver
	HTTPClient *http.Client
	SecretRoot string
}

type Manager struct {
	database        *sql.DB
	now             func() time.Time
	resolver        secrets.Resolver
	httpClient      *http.Client
	secretRoot      string
	extractionMutex sync.Mutex
}

type AcquireInput struct {
	Policy             string
	JobID              string
	AttemptID          string
	ProfileRevisionID  string
	ResolvedConfigJSON string
	ProviderID         string
	SiteID             string
	RequiredTags       []string
	TTL                time.Duration
	AffinityResourceID string
}

type Binding struct {
	Policy       string
	Direct       bool
	Fallback     bool
	ProviderID   string
	ProviderKind string
	ResourceID   string
	Lease        jobs.Lease
	LeaseSlot    int
	URL          []byte

	mutex    sync.Mutex
	released bool
}

type Outcome struct {
	Kind              string
	ProxyAttributable bool
	ReasonCode        string
}

type providerSelection struct {
	connectorID string
	providerKey string
	kind        string
	configHash  string
	items       []inventoryItem
	extraction  *extractionConfig
}

type extractionConfig struct {
	Endpoint          string
	AllowInsecureHTTP bool
	AuthRef           *secrets.Reference
	Timeout           time.Duration
	MaxResponseBytes  int64
	TTL               time.Duration
	Capacity          int
	Tags              []string
	SiteIDs           []string
}

type inventoryItem struct {
	configuredID string
	resourceID   string
	secretRef    secrets.Reference
	tags         []string
	siteIDs      []string
	capacity     int
	expiresAt    string
}

type extractionPayload struct {
	Proxies []extractionPayloadItem `json:"proxies"`
}

type extractionPayloadItem struct {
	ID  string `json:"id"`
	URL string `json:"url"`
}

type leaseRecord struct {
	lease        jobs.Lease
	leaseSlot    int
	providerID   string
	providerKind string
	resourceID   string
	materialRef  string
}

type resolver interface {
	Resolve(context.Context, secrets.Reference) ([]byte, error)
}
