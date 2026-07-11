package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/mcp"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	os.Exit(runContext(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return runContext(context.Background(), args, stdin, stdout, stderr)
}

func runContext(
	ctx context.Context,
	args []string,
	stdin io.Reader,
	stdout io.Writer,
	stderr io.Writer,
) int {
	for _, argument := range args {
		if argument == "-h" || argument == "--help" {
			writeUsage(stdout)
			return 0
		}
	}
	flags := flag.NewFlagSet("poolmcp", flag.ContinueOnError)
	flags.SetOutput(stderr)
	databasePath := flags.String("database", "", "path to the SQLite controller database")
	repositoryRoot := flags.String("repository-root", "", "absolute path to the keypool repository")
	maxFrameBytes := flags.Int("max-frame-bytes", 1<<20, "maximum newline-delimited JSON-RPC frame size")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *databasePath == "" || *repositoryRoot == "" {
		_, _ = fmt.Fprintln(stderr, "poolmcp: --database and --repository-root are required")
		return 2
	}
	databaseHandle, err := database.Open(ctx, *databasePath, database.Options{})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "poolmcp: open database: %v\n", err)
		return 1
	}
	defer databaseHandle.Close()
	verifier, err := mcp.NewLocalVerificationExecutor(mcp.LocalVerificationOptions{
		RepositoryRoot: *repositoryRoot,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "poolmcp: configure verification: %v\n", err)
		return 1
	}
	profileService := profiles.NewService(profiles.NewRepository(databaseHandle), profiles.ServiceOptions{})
	optionDiscoverer, err := mcp.NewDatabaseOptionDiscoverer(
		databaseHandle,
		mcp.DatabaseOptionDiscoveryOptions{SecretResolver: secrets.NewResolver(secrets.ResolverOptions{})},
	)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "poolmcp: configure option discovery: %v\n", err)
		return 1
	}
	server, err := mcp.NewServer(mcp.ServerOptions{
		MaxFrameBytes:    *maxFrameBytes,
		Registry:         registry.NewService(databaseHandle, registry.ServiceOptions{}),
		Verifier:         verifier,
		Profiles:         profileService,
		Options:          optionDiscoverer,
		Runs:             mcp.NewDatabaseRunOperator(databaseHandle, nil),
		ProposalWorkRoot: filepath.Join(filepath.Dir(*databasePath), "proposals"),
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "poolmcp: configure server: %v\n", err)
		return 1
	}
	if err := server.Serve(ctx, stdin, stdout); err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "poolmcp: serve stdio: %v\n", err)
		return 1
	}
	return 0
}

func writeUsage(writer io.Writer) {
	_, _ = fmt.Fprintln(writer, "poolmcp - Keypool Orchestrator MCP server")
	_, _ = fmt.Fprintln(writer, "")
	_, _ = fmt.Fprintln(writer, "Usage:")
	_, _ = fmt.Fprintln(writer, "  poolmcp --database PATH --repository-root PATH")
	_, _ = fmt.Fprintln(writer, "")
	_, _ = fmt.Fprintln(writer, "Options:")
	_, _ = fmt.Fprintln(writer, "  --database PATH         path to the SQLite controller database")
	_, _ = fmt.Fprintln(writer, "  --repository-root PATH  absolute path to the keypool repository")
	_, _ = fmt.Fprintln(writer, "  --max-frame-bytes N     maximum JSON-RPC frame size (default 1048576)")
}
