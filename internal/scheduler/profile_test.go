package scheduler

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestDefinitionsFromProfileBuildsRandomWindowPerSelectedSite(t *testing.T) {
	definitions, err := DefinitionsFromProfile("profile-revision-random", map[string]any{
		"protocol": "mail-register",
		"sites": map[string]any{
			"selected": []any{"site-zeta", "site-alpha"},
		},
		"triggers": map[string]any{
			"mode": "random-window",
			"random_window": map[string]any{
				"min_seconds":    int64(60),
				"max_seconds":    int64(180),
				"quiet_start":    "22:30",
				"quiet_end":      "06:15",
				"quiet_timezone": "Asia/Shanghai",
				"concurrency":    int64(2),
			},
		},
	})
	if err != nil {
		t.Fatalf("build random-window profile schedules: %v", err)
	}
	if len(definitions) != 2 {
		t.Fatalf("random-window definitions=%#v", definitions)
	}
	for index, targetID := range []string{"site-alpha", "site-zeta"} {
		definition := definitions[index]
		if definition.ID == "" ||
			definition.ProfileRevisionID != "profile-revision-random" ||
			definition.TargetID != targetID ||
			definition.Protocol != "mail-register" ||
			definition.JobType != "site.register" ||
			definition.Policy != PolicyRandomWindow {
			t.Fatalf("random-window definition[%d]=%#v", index, definition)
		}
		wantConfig := RandomWindowConfig{
			MinimumDelay: time.Minute,
			MaximumDelay: 3 * time.Minute,
			Concurrency:  2,
			QuietHours: &QuietHoursConfig{
				Start: "22:30", End: "06:15", TimeZone: "Asia/Shanghai",
			},
		}
		if !reflect.DeepEqual(definition.Config, wantConfig) {
			t.Fatalf("random-window config[%d]=%#v want %#v", index, definition.Config, wantConfig)
		}
	}
	if definitions[0].ID == definitions[1].ID {
		t.Fatalf("random-window schedule IDs collide: %#v", definitions)
	}
}

func TestDefinitionsFromProfileBuildsDynamicAPIPerSelectedSite(t *testing.T) {
	definitions, err := DefinitionsFromProfile("profile-revision-api", map[string]any{
		"protocol": "mail-register",
		"sites": map[string]any{
			"selected": []any{"site-api"},
		},
		"triggers": map[string]any{
			"mode": "api",
			"api": map[string]any{
				"enabled": true,
			},
		},
	})
	if err != nil {
		t.Fatalf("build dynamic API profile schedules: %v", err)
	}
	if len(definitions) != 1 {
		t.Fatalf("dynamic API definitions=%#v", definitions)
	}
	definition := definitions[0]
	if definition.ID == "" ||
		definition.TargetID != "site-api" ||
		definition.Protocol != "mail-register" ||
		definition.JobType != "site.register" ||
		definition.Policy != PolicyDynamic ||
		!reflect.DeepEqual(definition.Config, map[string]any{"enabled": true}) {
		t.Fatalf("dynamic API definition=%#v", definition)
	}
}

func TestDefinitionsFromProfileSeparatesPoolDemandInventoryFromSiteTarget(t *testing.T) {
	definitions, err := DefinitionsFromProfile("profile-revision-demand", map[string]any{
		"protocol": "mail-register",
		"sites": map[string]any{
			"selected": []any{"site-demand"},
		},
		"sinks": map[string]any{
			"selected": []any{"sink-stock"},
		},
		"triggers": map[string]any{
			"mode": "pool-demand",
			"pool_demand": map[string]any{
				"sink_id":           "sink-stock",
				"minimum_usable":    int64(3),
				"target":            int64(5),
				"lookahead_seconds": int64(90),
				"burst_cap":         int64(2),
				"snapshot_window":   int64(4),
				"concurrency":       int64(2),
				"stock_policy":      "manual",
			},
		},
	})
	if err != nil {
		t.Fatalf("build pool-demand profile schedules: %v", err)
	}
	if len(definitions) != 1 {
		t.Fatalf("pool-demand definitions=%#v", definitions)
	}
	definition := definitions[0]
	configured, ok := definition.Config.(PoolDemandConfig)
	if !ok {
		t.Fatalf("pool-demand config type=%T", definition.Config)
	}
	if definition.TargetID != "site-demand" ||
		definition.Policy != PolicyPoolDemand ||
		definition.JobType != "site.register" ||
		configured.MinimumUsable != 3 ||
		configured.Target != 5 ||
		configured.Lookahead != 90*time.Second ||
		configured.BurstCap != 2 ||
		configured.SnapshotWindow != 4 ||
		configured.Concurrency != 2 ||
		configured.StockPolicy != StockPolicyManual {
		t.Fatalf("pool-demand definition=%#v config=%#v", definition, configured)
	}
	encoded, err := json.Marshal(configured)
	if err != nil {
		t.Fatalf("encode pool-demand config: %v", err)
	}
	var document map[string]any
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatalf("decode pool-demand config: %v", err)
	}
	if document["inventoryTargetId"] != "sink-stock" {
		t.Fatalf("pool-demand inventory target config=%s", encoded)
	}
}

func TestDefinitionsFromProfileBuildsIndependentGitHubStockDemand(t *testing.T) {
	definitions, err := DefinitionsFromProfile("profile-revision-github", map[string]any{
		"protocol": "gh-session",
		"sites": map[string]any{
			"selected": []any{"site-oauth"},
		},
		"triggers": map[string]any{
			"mode": "immediate",
		},
		"github_stock": map[string]any{
			"enabled":           true,
			"target":            int64(3),
			"trigger_mode":      "pool-demand",
			"lookahead_seconds": int64(120),
			"burst_cap":         int64(2),
			"snapshot_window":   int64(4),
			"concurrency":       int64(2),
		},
	})
	if err != nil {
		t.Fatalf("build GitHub stock schedules: %v", err)
	}
	if len(definitions) != 2 {
		t.Fatalf("GitHub definitions=%#v", definitions)
	}
	acquisition := definitions[0]
	if acquisition.TargetID != "site-oauth" ||
		acquisition.Protocol != "gh-session" ||
		acquisition.JobType != "site.oauth.consume" ||
		acquisition.Policy != PolicyManual {
		t.Fatalf("GitHub acquisition definition=%#v", acquisition)
	}
	stock := definitions[1]
	configured, ok := stock.Config.(PoolDemandConfig)
	if !ok {
		t.Fatalf("GitHub stock config type=%T", stock.Config)
	}
	if stock.ID == acquisition.ID ||
		stock.TargetID != "github-session-stock" ||
		stock.Protocol != "gh-session" ||
		stock.JobType != "github.session.produce" ||
		stock.Policy != PolicyPoolDemand ||
		configured.InventoryTargetID != "" ||
		configured.MinimumUsable != 3 ||
		configured.Target != 3 ||
		configured.Lookahead != 2*time.Minute ||
		configured.BurstCap != 2 ||
		configured.SnapshotWindow != 4 ||
		configured.Concurrency != 2 ||
		configured.StockPolicy != StockPolicyAutomatic {
		t.Fatalf("GitHub stock definition=%#v config=%#v", stock, configured)
	}
}

func TestDefinitionsFromProfileBuildsManualGitHubStockPolicy(t *testing.T) {
	definitions, err := DefinitionsFromProfile("profile-revision-github-manual", map[string]any{
		"protocol": "gh-session",
		"sites": map[string]any{
			"selected": []any{"site-oauth"},
		},
		"triggers": map[string]any{
			"mode": "immediate",
		},
		"github_stock": map[string]any{
			"enabled":      true,
			"target":       int64(4),
			"trigger_mode": "manual",
		},
	})
	if err != nil {
		t.Fatalf("build manual GitHub stock schedule: %v", err)
	}
	if len(definitions) != 2 {
		t.Fatalf("manual GitHub definitions=%#v", definitions)
	}
	stock := definitions[1]
	if stock.TargetID != "github-session-stock" ||
		stock.JobType != "github.session.produce" ||
		stock.Policy != PolicyManual ||
		!reflect.DeepEqual(stock.Config, map[string]any{"stockTarget": 4}) {
		t.Fatalf("manual GitHub stock definition=%#v", stock)
	}
}

func TestDefinitionsFromProfileBuildsRandomWindowGitHubStockPolicy(t *testing.T) {
	definitions, err := DefinitionsFromProfile("profile-revision-github-random", map[string]any{
		"protocol": "gh-session",
		"sites": map[string]any{
			"selected": []any{"site-oauth"},
		},
		"triggers": map[string]any{
			"mode": "immediate",
		},
		"github_stock": map[string]any{
			"enabled":      true,
			"target":       int64(2),
			"trigger_mode": "random-window",
			"concurrency":  int64(1),
			"random_window": map[string]any{
				"min_seconds":    int64(30),
				"max_seconds":    int64(90),
				"quiet_start":    "23:00",
				"quiet_end":      "07:00",
				"quiet_timezone": "UTC",
			},
		},
	})
	if err != nil {
		t.Fatalf("build random-window GitHub stock schedule: %v", err)
	}
	if len(definitions) != 2 {
		t.Fatalf("random-window GitHub definitions=%#v", definitions)
	}
	stock := definitions[1]
	configured, ok := stock.Config.(RandomWindowConfig)
	if !ok {
		t.Fatalf("random-window GitHub stock config type=%T", stock.Config)
	}
	if stock.TargetID != "github-session-stock" ||
		stock.JobType != "github.session.produce" ||
		stock.Policy != PolicyRandomWindow ||
		configured.MinimumDelay != 30*time.Second ||
		configured.MaximumDelay != 90*time.Second ||
		configured.Concurrency != 1 ||
		!reflect.DeepEqual(configured.QuietHours, &QuietHoursConfig{
			Start: "23:00", End: "07:00", TimeZone: "UTC",
		}) {
		t.Fatalf("random-window GitHub stock definition=%#v config=%#v", stock, configured)
	}
	encoded, err := json.Marshal(configured)
	if err != nil {
		t.Fatalf("encode random-window GitHub stock config: %v", err)
	}
	var document map[string]any
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatalf("decode random-window GitHub stock config: %v", err)
	}
	if document["stockTarget"] != float64(2) {
		t.Fatalf("random-window GitHub stock target config=%s", encoded)
	}
}
