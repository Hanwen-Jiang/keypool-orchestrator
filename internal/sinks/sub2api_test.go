package sinks

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/testserver"
)

func TestSub2APISinksDiscoverDistinctGroupsAndApplyIndependentMappings(t *testing.T) {
	panelA := testserver.NewFakePanel(testserver.FakePanelOptions{
		AdminKey: "FIXTURE_PANEL_A_ADMIN_VALUE",
		Groups: []testserver.PanelGroup{
			{ID: "11", Name: "OpenAI Primary", Platform: "openai"},
		},
	})
	defer panelA.Close()
	panelB := testserver.NewFakePanel(testserver.FakePanelOptions{
		AdminKey: "FIXTURE_PANEL_B_ADMIN_VALUE",
		Groups: []testserver.PanelGroup{
			{ID: "22", Name: "OpenAI Backup", Platform: "openai"},
		},
	})
	defer panelB.Close()
	resolver := secrets.NewResolver(secrets.ResolverOptions{
		LookupEnv: func(name string) (string, bool) {
			values := map[string]string{
				"FIXTURE_PANEL_A_ADMIN": "FIXTURE_PANEL_A_ADMIN_VALUE",
				"FIXTURE_PANEL_B_ADMIN": "FIXTURE_PANEL_B_ADMIN_VALUE",
				"EXAMPLE_UPSTREAM_KEY":  "FIXTURE_SUB2API_UPSTREAM_KEY",
			}
			value, ok := values[name]
			return value, ok
		},
	})
	sinkA, err := NewSub2APISink(Sub2APIOptions{
		BaseURL:        panelA.URL(),
		AdminKeyRef:    "env://FIXTURE_PANEL_A_ADMIN",
		SecretResolver: resolver,
		Timeout:        time.Second,
	})
	if err != nil {
		t.Fatalf("create panel A sink: %v", err)
	}
	sinkB, err := NewSub2APISink(Sub2APIOptions{
		BaseURL:        panelB.URL(),
		AdminKeyRef:    "env://FIXTURE_PANEL_B_ADMIN",
		SecretResolver: resolver,
		Timeout:        time.Second,
	})
	if err != nil {
		t.Fatalf("create panel B sink: %v", err)
	}
	groupsA, err := sinkA.DiscoverOptions(context.Background())
	if err != nil {
		t.Fatalf("discover panel A groups: %v", err)
	}
	groupsB, err := sinkB.DiscoverOptions(context.Background())
	if err != nil {
		t.Fatalf("discover panel B groups: %v", err)
	}
	if !reflect.DeepEqual(groupsA, []SinkOption{{ID: "11", Name: "OpenAI Primary"}}) ||
		!reflect.DeepEqual(groupsB, []SinkOption{{ID: "22", Name: "OpenAI Backup"}}) {
		t.Fatalf("discovered groups panelA=%#v panelB=%#v", groupsA, groupsB)
	}

	concurrencyA, priorityA, schedulableA := 2, 10, true
	rateA, loadA := 1.25, 0.75
	concurrencyB, priorityB, schedulableB := 5, 20, false
	rateB, loadB := 0.9, 1.5
	mappingA, err := BuildSub2APIMapping(Sub2APIMappingOptions{
		UploadMode:        "openai",
		Name:              "fixture-primary-account",
		DestinationGroups: groupsA,
		Concurrency:       &concurrencyA,
		Priority:          &priorityA,
		Rate:              &rateA,
		LoadFactor:        &loadA,
		ProxyPolicy:       "inherit",
		ModelMapping:      map[string]string{"fixture-model": "panel-a-model"},
		Schedulable:       &schedulableA,
	})
	if err != nil {
		t.Fatalf("build panel A mapping: %v", err)
	}
	mappingB, err := BuildSub2APIMapping(Sub2APIMappingOptions{
		UploadMode:        "openai",
		Name:              "fixture-backup-account",
		DestinationGroups: groupsB,
		Concurrency:       &concurrencyB,
		Priority:          &priorityB,
		Rate:              &rateB,
		LoadFactor:        &loadB,
		ProxyPolicy:       "none",
		ModelMapping:      map[string]string{"fixture-model": "panel-b-model"},
		Schedulable:       &schedulableB,
	})
	if err != nil {
		t.Fatalf("build panel B mapping: %v", err)
	}

	outbox, _, _ := openOutboxTest(t)
	credential := fixtureCredential()
	inputs := fixtureDeliveries()
	inputs[0].Mapping = mappingA
	inputs[1].Mapping = mappingB
	_, deliveries, err := outbox.Enqueue(context.Background(), credential, inputs)
	if err != nil {
		t.Fatalf("enqueue panel deliveries: %v", err)
	}
	for index, sink := range []Sink{sinkA, sinkB} {
		if _, err := outbox.Deliver(context.Background(), deliveries[index].ID, sink); err != nil {
			t.Fatalf("deliver panel %d: %v", index, err)
		}
	}

	assertPanelPayload(t, panelA, map[string]any{
		"name":            "fixture-primary-account",
		"platform":        "openai",
		"group_ids":       []any{"11"},
		"concurrency":     float64(2),
		"priority":        float64(10),
		"rate_multiplier": 1.25,
		"load_factor":     0.75,
		"proxy_policy":    "inherit",
		"schedulable":     true,
	})
	assertPanelPayload(t, panelB, map[string]any{
		"name":            "fixture-backup-account",
		"platform":        "openai",
		"group_ids":       []any{"22"},
		"concurrency":     float64(5),
		"priority":        float64(20),
		"rate_multiplier": 0.9,
		"load_factor":     1.5,
		"proxy_policy":    "none",
		"schedulable":     false,
	})
	for index, panel := range []*testserver.FakePanel{panelA, panelB} {
		if panel.LookupCalls() != 1 || panel.CreateCalls() != 1 {
			t.Fatalf("panel %d lookup=%d create=%d", index, panel.LookupCalls(), panel.CreateCalls())
		}
		accounts := panel.Accounts()
		credentials, ok := accounts[0]["credentials"].(map[string]any)
		if !ok || credentials["api_key"] != "FIXTURE_SUB2API_UPSTREAM_KEY" {
			t.Fatalf("panel %d credentials=%#v", index, accounts[0]["credentials"])
		}
	}
}

func TestSub2APILookupVerifiesReturnedIdempotencyMetadata(t *testing.T) {
	panel := testserver.NewFakePanel(testserver.FakePanelOptions{
		AdminKey: "FIXTURE_PANEL_ADMIN_VALUE",
		Accounts: []map[string]any{{
			"id": float64(9),
			"extra": map[string]any{
				"keypool_idempotency_key": strings.Repeat("9", 64),
			},
		}},
		IgnoreIdempotencyFilter: true,
	})
	defer panel.Close()
	resolver := secrets.NewResolver(secrets.ResolverOptions{
		LookupEnv: func(name string) (string, bool) {
			return "FIXTURE_PANEL_ADMIN_VALUE", name == "FIXTURE_PANEL_ADMIN"
		},
	})
	sink, err := NewSub2APISink(Sub2APIOptions{
		BaseURL:        panel.URL(),
		AdminKeyRef:    "env://FIXTURE_PANEL_ADMIN",
		SecretResolver: resolver,
		Timeout:        time.Second,
	})
	if err != nil {
		t.Fatalf("create Sub2API lookup sink: %v", err)
	}

	exists, err := sink.LookupDelivery(context.Background(), Delivery{
		IdempotencyKey: strings.Repeat("8", 64),
	})

	if err != nil || exists {
		t.Fatalf("unrelated Sub2API account exists=%v error=%v", exists, err)
	}
}

func assertPanelPayload(t *testing.T, panel *testserver.FakePanel, expected map[string]any) {
	t.Helper()
	accounts := panel.Accounts()
	if len(accounts) != 1 {
		t.Fatalf("panel accounts=%#v", accounts)
	}
	for key, want := range expected {
		if !reflect.DeepEqual(accounts[0][key], want) {
			t.Errorf("panel payload %s=%#v want %#v", key, accounts[0][key], want)
		}
	}
}
