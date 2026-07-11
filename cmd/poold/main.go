package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/daemon"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	os.Exit(runContext(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	return runContext(context.Background(), args, stdout, stderr)
}

func runContext(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	for _, argument := range args {
		if argument == "-h" || argument == "--help" {
			writeUsage(stdout)
			return 0
		}
	}
	flags := flag.NewFlagSet("poold", flag.ContinueOnError)
	flags.SetOutput(stderr)
	databasePath := flags.String("database", "", "path to the SQLite controller database")
	recoverOnly := flags.Bool("recover-only", false, "run startup recovery and exit")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *databasePath == "" {
		_, _ = fmt.Fprintln(stderr, "poold: --database is required")
		return 2
	}
	databaseHandle, err := database.Open(ctx, *databasePath, database.Options{})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "poold: open database: %v\n", err)
		return 1
	}
	defer databaseHandle.Close()

	triggerService := scheduler.NewTriggerService(databaseHandle, scheduler.TriggerServiceOptions{})
	schedulerRunner := scheduler.NewRunner(databaseHandle, scheduler.RunnerOptions{
		Triggerer: triggerService,
		Inventory: scheduler.NewPersistentInventory(
			databaseHandle,
			scheduler.PersistentInventoryOptions{},
		),
	})
	controller := daemon.New(databaseHandle, daemon.Options{Scheduler: schedulerRunner})
	recovery, err := controller.Recover(ctx)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "poold: recover state: %v\n", err)
		return 1
	}
	status := "ready"
	if *recoverOnly {
		status = "recovered"
	}
	if err := json.NewEncoder(stdout).Encode(map[string]any{
		"status": status,
		"recovery": map[string]any{
			"interruptedAttempts": recovery.Jobs.InterruptedAttempts,
			"releasedLeases":      recovery.Jobs.ReleasedLeases,
			"resetJobs":           recovery.Jobs.ResetJobs,
			"recoveredDeliveries": recovery.Deliveries,
		},
	}); err != nil {
		_, _ = fmt.Fprintf(stderr, "poold: write status: %v\n", err)
		return 1
	}
	if *recoverOnly {
		return 0
	}
	if err := controller.Serve(ctx); err != nil {
		_, _ = fmt.Fprintf(stderr, "poold: scheduler: %v\n", err)
		return 1
	}
	return 0
}

func writeUsage(writer io.Writer) {
	_, _ = fmt.Fprintln(writer, "poold - Keypool Orchestrator controller")
	_, _ = fmt.Fprintln(writer, "")
	_, _ = fmt.Fprintln(writer, "Usage:")
	_, _ = fmt.Fprintln(writer, "  poold --database PATH [--recover-only]")
	_, _ = fmt.Fprintln(writer, "")
	_, _ = fmt.Fprintln(writer, "Options:")
	_, _ = fmt.Fprintln(writer, "  --database PATH  path to the SQLite controller database")
	_, _ = fmt.Fprintln(writer, "  --recover-only   run startup recovery and exit")
}
