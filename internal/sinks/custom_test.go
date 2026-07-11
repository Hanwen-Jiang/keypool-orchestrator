package sinks

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/testserver"
)

func TestCustomHTTPSinkImplementsVersionedConnectorOperations(t *testing.T) {
	server := testserver.NewFakeCustomSink(testserver.FakeCustomSinkOptions{
		AuthToken: "FIXTURE_CUSTOM_SINK_AUTH",
		Options: []testserver.RemoteOption{
			{ID: "route-fixture", Name: "Fixture Route"},
		},
	})
	defer server.Close()
	resolver := secrets.NewResolver(secrets.ResolverOptions{
		LookupEnv: func(name string) (string, bool) {
			values := map[string]string{
				"FIXTURE_CUSTOM_AUTH":  "FIXTURE_CUSTOM_SINK_AUTH",
				"EXAMPLE_UPSTREAM_KEY": "FIXTURE_CUSTOM_UPSTREAM_KEY",
			}
			value, ok := values[name]
			return value, ok
		},
	})
	sink, err := NewCustomHTTPSink(CustomHTTPOptions{
		Endpoint:       server.URL(),
		AuthRef:        "env://FIXTURE_CUSTOM_AUTH",
		SecretResolver: resolver,
		Timeout:        time.Second,
	})
	if err != nil {
		t.Fatalf("create custom HTTP sink: %v", err)
	}
	if err := sink.Health(context.Background()); err != nil {
		t.Fatalf("custom sink health: %v", err)
	}
	options, err := sink.DiscoverOptions(context.Background())
	if err != nil {
		t.Fatalf("custom sink options: %v", err)
	}
	if !reflect.DeepEqual(options, []SinkOption{{ID: "route-fixture", Name: "Fixture Route"}}) {
		t.Fatalf("custom sink options=%#v", options)
	}

	outbox, _, _ := openOutboxTest(t)
	credential := fixtureCredential()
	credential.Payload["secretRef"] = credential.SecretRef
	credential.Payload["sourceIdentityRef"] = "identity-private-fixture"
	inputs := fixtureDeliveries()[:1]
	inputs[0].Mapping = map[string]any{
		"contract": "fixture-custom/v1",
		"routeId":  "route-fixture",
		"settings": map[string]any{"priority": 7},
	}
	_, deliveries, err := outbox.Enqueue(context.Background(), credential, inputs)
	if err != nil {
		t.Fatalf("enqueue custom sink delivery: %v", err)
	}
	if _, err := outbox.Deliver(context.Background(), deliveries[0].ID, sink); err != nil {
		t.Fatalf("deliver custom sink credential: %v", err)
	}
	if server.OperationCalls("health") != 1 ||
		server.OperationCalls("discover_options") != 1 ||
		server.OperationCalls("lookup") != 1 ||
		server.OperationCalls("upsert") != 1 {
		t.Fatalf("custom sink operation counts=%#v", server.OperationCounts())
	}
	upserts := server.Upserts()
	if len(upserts) != 1 || upserts[0]["secretValue"] != "FIXTURE_CUSTOM_UPSTREAM_KEY" {
		t.Fatalf("custom sink upserts=%#v", upserts)
	}
	remoteCredential, ok := upserts[0]["credential"].(map[string]any)
	if !ok {
		t.Fatalf("custom sink credential projection=%#v", upserts[0]["credential"])
	}
	remotePayload, ok := remoteCredential["payload"].(map[string]any)
	if !ok {
		t.Fatalf("custom sink payload projection=%#v", remoteCredential["payload"])
	}
	if _, exists := remotePayload["secretRef"]; exists {
		t.Fatalf("custom sink leaked secret reference: %#v", remotePayload)
	}
	if _, exists := remotePayload["sourceIdentityRef"]; exists {
		t.Fatalf("custom sink leaked source identity reference: %#v", remotePayload)
	}
	gotMapping, err := json.Marshal(upserts[0]["mapping"])
	if err != nil {
		t.Fatalf("encode received custom mapping: %v", err)
	}
	wantMapping, err := json.Marshal(inputs[0].Mapping)
	if err != nil {
		t.Fatalf("encode expected custom mapping: %v", err)
	}
	if !bytes.Equal(gotMapping, wantMapping) || upserts[0]["idempotencyKey"] != inputs[0].IdempotencyKey {
		t.Fatalf("custom sink upsert mapping=%#v", upserts[0])
	}
}
