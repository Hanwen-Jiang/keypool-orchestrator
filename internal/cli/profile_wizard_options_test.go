package cli

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestProfileOptionResolverRejectsUnsupportedSiteSource(t *testing.T) {
	planner := &databaseProfilePlanner{connectors: map[string]installedProfileConnector{}}
	resolver, err := newProfileOptionResolver(planner, profileOptionResolverOptions{
		SecretResolver: secrets.NewResolver(secrets.ResolverOptions{}),
	})
	if err != nil {
		t.Fatalf("create profile option resolver: %v", err)
	}

	_, err = resolver.Resolve(context.Background(), "sites.fixture.models", map[string]any{})
	var failure *workflow.TypedError
	if !errors.As(err, &failure) ||
		failure.Category != workflow.ErrorUnsupportedCapability ||
		failure.Field != "sites.fixture.models" {
		t.Fatalf("unsupported site option error=%#v", err)
	}
}

func TestNewProfileOptionResolverClonesAndBoundsHTTPClient(t *testing.T) {
	callerClient := &http.Client{Timeout: time.Minute}
	planner := &databaseProfilePlanner{connectors: map[string]installedProfileConnector{}}
	resolver, err := newProfileOptionResolver(planner, profileOptionResolverOptions{
		SecretResolver: secrets.NewResolver(secrets.ResolverOptions{}),
		Client:         callerClient,
	})
	if err != nil {
		t.Fatalf("create bounded profile option resolver: %v", err)
	}
	if resolver.client == callerClient || resolver.client.Timeout != profileOptionDiscoveryTimeout {
		t.Fatalf("resolver client=%#v caller=%#v", resolver.client, callerClient)
	}
	if callerClient.Timeout != time.Minute || callerClient.CheckRedirect != nil {
		t.Fatalf("profile option resolver mutated caller client: %#v", callerClient)
	}
	request, err := http.NewRequest(http.MethodGet, "https://redirect.invalid", nil)
	if err != nil {
		t.Fatalf("create redirect request: %v", err)
	}
	if err := resolver.client.CheckRedirect(request, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Fatalf("redirect policy error=%v", err)
	}
}
