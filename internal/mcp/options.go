package mcp

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/siteoptions"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

var optionSourceSegmentPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{0,63}$`)

type DatabaseOptionDiscoveryOptions struct {
	Now            func() time.Time
	SecretResolver secrets.Resolver
	Client         *http.Client
}

type DatabaseOptionDiscoverer struct {
	database *sql.DB
	now      func() time.Time
	resolver secrets.Resolver
	client   *http.Client
}

func NewDatabaseOptionDiscoverer(
	databaseHandle *sql.DB,
	options DatabaseOptionDiscoveryOptions,
) (*DatabaseOptionDiscoverer, error) {
	if databaseHandle == nil || options.SecretResolver == nil {
		return nil, fmt.Errorf("option discovery database and secret resolver are required")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	client := options.Client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	} else {
		clone := *client
		client = &clone
		if client.Timeout <= 0 {
			client.Timeout = 10 * time.Second
		}
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &DatabaseOptionDiscoverer{
		database: databaseHandle, now: now, resolver: options.SecretResolver, client: client,
	}, nil
}

func (discoverer *DatabaseOptionDiscoverer) Discover(
	ctx context.Context,
	snapshot profiles.Snapshot,
) ([]keyconfig.OptionSnapshot, error) {
	if discoverer == nil || discoverer.database == nil {
		return nil, errToolDependency
	}
	fetchedAt := discoverer.now().UTC()
	siteOptions, err := discoverer.installedOptions(ctx, `SELECT id FROM sites ORDER BY id`)
	if err != nil {
		return nil, err
	}
	sinkOptions, err := discoverer.installedOptions(
		ctx, `SELECT id FROM connectors WHERE kind = 'sink' ORDER BY id`,
	)
	if err != nil {
		return nil, err
	}
	result := []keyconfig.OptionSnapshot{
		newOptionSnapshot("registry.sites", siteOptions, fetchedAt),
		newOptionSnapshot("registry.sinks", sinkOptions, fetchedAt),
	}
	var profileConfig map[string]any
	if err := json.Unmarshal([]byte(snapshot.ConfigJSON), &profileConfig); err != nil {
		return nil, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig, Message: "profile config JSON is invalid",
			Field: "profile", Cause: err,
		}
	}
	discoveredSites, err := discoverer.discoverSiteOptions(ctx, profileConfig, fetchedAt)
	if err != nil {
		return nil, err
	}
	result = append(result, discoveredSites...)
	rawSinks, exists := profileConfig["sinks"]
	if !exists {
		sortOptionSnapshots(result)
		return result, nil
	}
	configuredSinks, ok := rawSinks.(map[string]any)
	if !ok {
		return nil, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig, Message: "profile sinks config is invalid", Field: "sinks",
		}
	}
	names := make([]string, 0, len(configuredSinks))
	for name := range configuredSinks {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		configured, ok := configuredSinks[name].(map[string]any)
		if !ok {
			continue
		}
		baseURL, _ := configured["base_url"].(string)
		adminKeyRef, _ := configured["admin_key_ref"].(string)
		if baseURL == "" && adminKeyRef == "" {
			continue
		}
		if !optionSourceSegmentPattern.MatchString(name) || baseURL == "" || adminKeyRef == "" {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "Sub2API option discovery configuration is incomplete",
				Field:    "sinks." + name,
			}
		}
		sink, err := sinks.NewSub2APISink(sinks.Sub2APIOptions{
			BaseURL: baseURL, AdminKeyRef: adminKeyRef,
			SecretResolver: discoverer.resolver, Client: discoverer.client,
		})
		if err != nil {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "Sub2API option discovery configuration is invalid",
				Field:    "sinks." + name, Cause: err,
			}
		}
		remote, err := sink.DiscoverOptions(ctx)
		if err != nil {
			return nil, err
		}
		options := make([]keyconfig.Option, 0, len(remote))
		for _, option := range remote {
			options = append(options, keyconfig.Option{ID: option.ID, Name: option.Name})
		}
		result = append(result, newOptionSnapshot("sinks."+name+".groups", options, fetchedAt))
	}
	sortOptionSnapshots(result)
	return result, nil
}

func (discoverer *DatabaseOptionDiscoverer) discoverSiteOptions(
	ctx context.Context,
	profileConfig map[string]any,
	fetchedAt time.Time,
) ([]keyconfig.OptionSnapshot, error) {
	rawSites, exists := profileConfig["sites"]
	if !exists {
		return nil, nil
	}
	configuredSites, ok := rawSites.(map[string]any)
	if !ok {
		return nil, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "profile sites config is invalid",
			Field:    "sites",
		}
	}
	selected, err := selectedOptionIDs(configuredSites["selected"], "sites.selected")
	if err != nil {
		return nil, err
	}
	var result []keyconfig.OptionSnapshot
	for _, id := range selected {
		prefix := "sites." + keyconfig.ProfileInstanceKey(id)
		var encoded string
		if err := discoverer.database.QueryRowContext(
			ctx, `SELECT manifest_json FROM sites WHERE id = ?`, id,
		).Scan(&encoded); err != nil {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "selected site is not installed",
				Field:    "sites.selected",
			}
		}
		var manifest map[string]any
		if err := json.Unmarshal([]byte(encoded), &manifest); err != nil || manifest == nil {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "selected site manifest is invalid",
				Field:    prefix,
			}
		}
		contribution, err := keyconfig.ContributionFromSite(prefix, manifest)
		if err != nil {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "selected site manifest is invalid",
				Field:    prefix,
			}
		}
		questions, err := keyconfig.GenerateQuestions([]keyconfig.Contribution{contribution})
		if err != nil {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "selected site option questions are invalid",
				Field:    prefix,
			}
		}
		sourceSet := make(map[string]struct{})
		for _, question := range questions {
			if question.OptionSource == "" {
				continue
			}
			if _, configured := keyconfig.Lookup(profileConfig, question.ID); configured {
				sourceSet[question.OptionSource] = struct{}{}
			}
		}
		if len(sourceSet) == 0 {
			continue
		}
		adapter, err := siteoptions.NewDiscoverer(manifest, prefix, siteoptions.Options{
			SecretResolver: discoverer.resolver,
			Client:         discoverer.client,
		})
		if err != nil {
			return nil, err
		}
		sources := make([]string, 0, len(sourceSet))
		for source := range sourceSet {
			sources = append(sources, source)
		}
		sort.Strings(sources)
		for _, source := range sources {
			options, err := adapter.Discover(ctx, source, profileConfig)
			if err != nil {
				return nil, err
			}
			result = append(result, newOptionSnapshot(source, options, fetchedAt))
		}
	}
	return result, nil
}

func selectedOptionIDs(value any, field string) ([]string, error) {
	if value == nil {
		return nil, nil
	}
	raw, ok := value.([]any)
	if !ok {
		return nil, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "selected option IDs must be an array",
			Field:    field,
		}
	}
	result := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, item := range raw {
		id, ok := item.(string)
		if !ok || id == "" {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "selected option ID is invalid",
				Field:    field,
			}
		}
		if _, duplicate := seen[id]; duplicate {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "selected option IDs contain a duplicate",
				Field:    field,
			}
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	return result, nil
}

func (discoverer *DatabaseOptionDiscoverer) installedOptions(
	ctx context.Context,
	query string,
) ([]keyconfig.Option, error) {
	rows, err := discoverer.database.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query installed registry options: %w", err)
	}
	defer rows.Close()
	var options []keyconfig.Option
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan installed registry option: %w", err)
		}
		options = append(options, keyconfig.Option{ID: id, Name: id})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate installed registry options: %w", err)
	}
	return options, nil
}

func newOptionSnapshot(
	source string,
	options []keyconfig.Option,
	fetchedAt time.Time,
) keyconfig.OptionSnapshot {
	options = append([]keyconfig.Option(nil), options...)
	sort.Slice(options, func(left, right int) bool { return options[left].ID < options[right].ID })
	encoded, _ := json.Marshal(struct {
		SchemaVersion string             `json:"schemaVersion"`
		Source        string             `json:"source"`
		Options       []keyconfig.Option `json:"options"`
	}{SchemaVersion: "v1", Source: source, Options: options})
	digest := sha256.Sum256(encoded)
	return keyconfig.OptionSnapshot{
		Source: source, RevisionSHA256: hex.EncodeToString(digest[:]),
		FetchedAt: fetchedAt, Options: options,
	}
}

func sortOptionSnapshots(snapshots []keyconfig.OptionSnapshot) {
	sort.Slice(snapshots, func(left, right int) bool {
		return strings.Compare(snapshots[left].Source, snapshots[right].Source) < 0
	})
}

var _ OptionDiscoverer = (*DatabaseOptionDiscoverer)(nil)
