package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
)

type environmentFlags []string

func (values *environmentFlags) String() string {
	return strings.Join(*values, ",")
}

func (values *environmentFlags) Set(value string) error {
	if !strings.Contains(value, "=") {
		return fmt.Errorf("environment override must be KEY=VALUE")
	}
	*values = append(*values, value)
	return nil
}

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("contracttest", flag.ContinueOnError)
	flags.SetOutput(stderr)
	workerCommand := flags.String("worker", "", "worker command without shell expansion")
	var environment environmentFlags
	flags.Var(&environment, "env", "worker environment override KEY=VALUE")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	command := strings.Fields(*workerCommand)
	if len(command) == 0 {
		_, _ = fmt.Fprintln(stderr, "contracttest: --worker is required")
		return 2
	}

	summary, err := workers.RunContractSuite(ctx, workers.ContractSuiteOptions{
		Command: command,
		Env:     environment,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "contracttest: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintln(stdout, summary.String())
	return 0
}
