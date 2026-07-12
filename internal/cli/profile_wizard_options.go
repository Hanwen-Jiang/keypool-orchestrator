package cli

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/siteoptions"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const profileOptionDiscoveryTimeout = 10 * time.Second

type profileOptionResolverOptions struct {
	Now            func() time.Time
	SecretResolver secrets.Resolver
	Client         *http.Client
}

type profileOptionResolver struct {
	now            func() time.Time
	secretResolver secrets.Resolver
	client         *http.Client
	sinksByPrefix  map[string]installedProfileConnector
	sitesByPrefix  map[string]installedProfileSite
}

func newProfileOptionResolver(
	planner *databaseProfilePlanner,
	options profileOptionResolverOptions,
) (*profileOptionResolver, error) {
	if planner == nil || options.SecretResolver == nil {
		return nil, fmt.Errorf("profile option planner and secret resolver are required")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	configuredClient := options.Client
	if configuredClient == nil {
		configuredClient = http.DefaultClient
	}
	client := *configuredClient
	if client.Timeout <= 0 || client.Timeout > profileOptionDiscoveryTimeout {
		client.Timeout = profileOptionDiscoveryTimeout
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	sinksByPrefix := make(map[string]installedProfileConnector)
	for id, connector := range planner.connectors {
		if connector.kind == "sink" {
			sinksByPrefix["sinks."+profileInstanceKey(id)] = connector
		}
	}
	sitesByPrefix := make(map[string]installedProfileSite, len(planner.sites))
	for id, site := range planner.sites {
		sitesByPrefix["sites."+profileInstanceKey(id)] = site
	}
	return &profileOptionResolver{
		now: now, secretResolver: options.SecretResolver, client: &client,
		sinksByPrefix: sinksByPrefix, sitesByPrefix: sitesByPrefix,
	}, nil
}

func (resolver *profileOptionResolver) Resolve(
	ctx context.Context,
	source string,
	values map[string]any,
) (keyconfig.OptionSnapshot, error) {
	prefix, kind, found := profileOptionSourceParts(source)
	if site, installed := resolver.sitesByPrefix[prefix]; found && installed {
		discoverer, err := siteoptions.NewDiscoverer(site.manifest, prefix, siteoptions.Options{
			SecretResolver: resolver.secretResolver,
			Client:         resolver.client,
			Timeout:        profileOptionDiscoveryTimeout,
		})
		if err != nil {
			return keyconfig.OptionSnapshot{}, err
		}
		remoteOptions, err := discoverer.Discover(ctx, source, values)
		if err != nil {
			return keyconfig.OptionSnapshot{}, err
		}
		return profileOptionSnapshot(source, remoteOptions, resolver.now().UTC()), nil
	}
	connector, installed := resolver.sinksByPrefix[prefix]
	if !found || kind != "groups" || !installed || connector.id != "sink-sub2api" {
		return keyconfig.OptionSnapshot{}, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "installed adapter does not support live option discovery",
			Field:    source,
		}
	}
	baseURL, baseURLExists := keyconfig.Lookup(values, prefix+".base_url")
	adminKeyRef, adminKeyExists := keyconfig.Lookup(values, prefix+".admin_key_ref")
	baseURLText, baseURLValid := baseURL.(string)
	adminKeyRefText, adminKeyRefValid := adminKeyRef.(string)
	if !baseURLExists || !adminKeyExists || !baseURLValid || !adminKeyRefValid ||
		baseURLText == "" || adminKeyRefText == "" {
		return keyconfig.OptionSnapshot{}, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "Sub2API option discovery configuration is incomplete",
			Field:    prefix,
		}
	}
	sink, err := sinks.NewSub2APISink(sinks.Sub2APIOptions{
		BaseURL: baseURLText, AdminKeyRef: adminKeyRefText,
		SecretResolver: resolver.secretResolver, Client: resolver.client,
	})
	if err != nil {
		return keyconfig.OptionSnapshot{}, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "Sub2API option discovery configuration is invalid",
			Field:    prefix,
			Cause:    err,
		}
	}
	remoteOptions, err := sink.DiscoverOptions(ctx)
	if err != nil {
		return keyconfig.OptionSnapshot{}, err
	}
	optionsForSnapshot := make([]keyconfig.Option, 0, len(remoteOptions))
	for _, option := range remoteOptions {
		optionsForSnapshot = append(optionsForSnapshot, keyconfig.Option{ID: option.ID, Name: option.Name})
	}
	return profileOptionSnapshot(source, optionsForSnapshot, resolver.now().UTC()), nil
}

func profileOptionSourceParts(source string) (string, string, bool) {
	for _, kind := range []string{"groups", "models"} {
		if prefix, found := strings.CutSuffix(source, "."+kind); found && prefix != "" {
			return prefix, kind, true
		}
	}
	return "", "", false
}
