package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
)

func TestRunHelpAndRecoverOnly(t *testing.T) {
	t.Run("help", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if exitCode := run([]string{"--help"}, &stdout, &stderr); exitCode != 0 {
			t.Fatalf("help exit=%d stderr=%s", exitCode, stderr.String())
		}
		if !strings.Contains(stdout.String(), "poold") || !strings.Contains(stdout.String(), "--database") {
			t.Fatalf("help output=%q", stdout.String())
		}
	})

	t.Run("recover only", func(t *testing.T) {
		databasePath := filepath.Join(t.TempDir(), "data", "pool.db")
		var stdout, stderr bytes.Buffer
		if exitCode := run([]string{"--database", databasePath, "--recover-only"}, &stdout, &stderr); exitCode != 0 {
			t.Fatalf("recover exit=%d stderr=%s", exitCode, stderr.String())
		}
		var output map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &output); err != nil {
			t.Fatalf("decode recovery output: %v output=%q", err, stdout.String())
		}
		if output["status"] != "recovered" {
			t.Fatalf("recovery output=%#v", output)
		}
		info, err := os.Stat(databasePath)
		if err != nil {
			t.Fatalf("stat recovered database: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("database permissions=%04o want 0600", info.Mode().Perm())
		}
	})
}

func TestRunRequiresDatabasePath(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if exitCode := run([]string{"--recover-only"}, &stdout, &stderr); exitCode != 2 {
		t.Fatalf("missing database exit=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "database") {
		t.Fatalf("missing database error=%q", stderr.String())
	}
}

func TestRunStartsPersistentSchedulerAndStopsWithContext(t *testing.T) {
	databasePath := filepath.Join(t.TempDir(), "poold-scheduler.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open poold scheduler database: %v", err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := databaseHandle.Exec(`
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-poold-scheduler', 'poold-scheduler', 'v1', '{}', ?, ?)`,
		strings.Repeat("a", 64),
		now,
	); err != nil {
		t.Fatalf("insert poold scheduler profile: %v", err)
	}
	runner := scheduler.NewRunner(databaseHandle, scheduler.RunnerOptions{})
	if _, err := runner.Install(context.Background(), scheduler.ScheduleDefinition{
		ID:                "schedule-poold-fixture",
		ProfileRevisionID: "profile-poold-scheduler",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		JobType:           "site.register",
		Policy:            scheduler.PolicyRandomWindow,
		Config: scheduler.RandomWindowConfig{
			MinimumDelay: time.Minute,
			MaximumDelay: time.Minute,
			Concurrency:  1,
		},
	}); err != nil {
		t.Fatalf("install poold scheduler fixture: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- runContext(ctx, []string{"--database", databasePath}, &stdout, &stderr)
	}()
	deadline := time.Now().Add(time.Second)
	for {
		var count int
		if err := databaseHandle.QueryRow(
			"SELECT COUNT(*) FROM schedule_events WHERE schedule_id = 'schedule-poold-fixture'",
		).Scan(&count); err != nil {
			t.Fatalf("query poold schedule events: %v", err)
		}
		if count > 0 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("poold did not run scheduler: stdout=%s stderr=%s", stdout.String(), stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case exitCode := <-done:
		if exitCode != 0 {
			t.Fatalf("cancel poold exit=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
		}
	case <-time.After(time.Second):
		t.Fatal("poold ignored scheduler context cancellation")
	}
}

func TestRunProvidesPersistentInventoryToPoolDemandScheduler(t *testing.T) {
	databasePath := filepath.Join(t.TempDir(), "poold-inventory.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open poold inventory database: %v", err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := databaseHandle.Exec(`
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-poold-inventory', 'poold-inventory', 'v1', '{}', ?, ?)`,
		strings.Repeat("b", 64),
		now,
	); err != nil {
		t.Fatalf("insert poold inventory profile: %v", err)
	}
	runner := scheduler.NewRunner(databaseHandle, scheduler.RunnerOptions{})
	if _, err := runner.Install(context.Background(), scheduler.ScheduleDefinition{
		ID:                "schedule-poold-inventory",
		ProfileRevisionID: "profile-poold-inventory",
		TargetID:          "sink-inventory-fixture",
		Protocol:          "mail-register",
		JobType:           "site.register",
		Policy:            scheduler.PolicyPoolDemand,
		Config: scheduler.PoolDemandConfig{
			MinimumUsable:  1,
			Target:         1,
			Lookahead:      0,
			BurstCap:       1,
			SnapshotWindow: 2,
			Concurrency:    1,
			StockPolicy:    scheduler.StockPolicyManual,
		},
	}); err != nil {
		t.Fatalf("install poold inventory schedule: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- runContext(ctx, []string{"--database", databasePath}, &stdout, &stderr)
	}()
	deadline := time.Now().Add(time.Second)
	for {
		var count int
		if err := databaseHandle.QueryRow(
			"SELECT COUNT(*) FROM schedule_events WHERE schedule_id = 'schedule-poold-inventory'",
		).Scan(&count); err != nil {
			t.Fatalf("query poold inventory events: %v", err)
		}
		if count > 0 {
			break
		}
		select {
		case exitCode := <-done:
			t.Fatalf("poold inventory exited early code=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
		default:
		}
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("poold did not persist inventory decision: stdout=%s stderr=%s", stdout.String(), stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case exitCode := <-done:
		if exitCode != 0 {
			t.Fatalf("cancel poold inventory exit=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
		}
	case <-time.After(time.Second):
		t.Fatal("poold inventory scheduler ignored context cancellation")
	}
}
