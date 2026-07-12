package workers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
)

var contractCases = []string{
	"initialize",
	"health",
	"capabilities",
	"execute",
	"cancel",
	"redaction",
}

type ContractSuiteOptions struct {
	Command []string
	Env     []string
}

type ContractSummary struct {
	WorkerID        string
	ProtocolVersion string
	Cases           []string
}

func (s ContractSummary) String() string {
	return fmt.Sprintf(
		"PASS worker=%s protocol=%s cases=%s",
		s.WorkerID,
		s.ProtocolVersion,
		strings.Join(s.Cases, ","),
	)
}

func RunContractSuite(ctx context.Context, options ContractSuiteOptions) (ContractSummary, error) {
	if len(options.Command) == 0 || options.Command[0] == "" {
		return ContractSummary{}, errors.New("worker command is required")
	}

	command := exec.CommandContext(ctx, options.Command[0], options.Command[1:]...)
	command.Env = append(os.Environ(), options.Env...)
	stdin, err := command.StdinPipe()
	if err != nil {
		return ContractSummary{}, fmt.Errorf("open worker stdin: %w", err)
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		return ContractSummary{}, fmt.Errorf("open worker stdout: %w", err)
	}
	var stderr bytes.Buffer
	command.Stderr = &stderr
	if err := command.Start(); err != nil {
		return ContractSummary{}, fmt.Errorf("start worker: %w", err)
	}
	waited := false
	defer func() {
		if waited {
			return
		}
		_ = stdin.Close()
		if command.Process != nil {
			_ = command.Process.Kill()
		}
		_ = command.Wait()
	}()

	client := NewClient(stdout, stdin)
	if _, err := client.Initialize(ctx, InitializeParams{
		ProtocolVersions: []string{"keypool.worker/incompatible"},
		Controller:       ControllerInfo{ID: "contracttest", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	}); err == nil {
		return ContractSummary{}, errors.New("worker accepted an incompatible protocol")
	}

	initialized, err := client.Initialize(ctx, InitializeParams{
		ProtocolVersions: []string{ProtocolV1},
		Controller:       ControllerInfo{ID: "contracttest", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	})
	if err != nil {
		return ContractSummary{}, fmt.Errorf("initialize worker: %w", err)
	}
	if initialized.Manifest.WorkerID == "" {
		return ContractSummary{}, errors.New("worker manifest has no worker id")
	}
	if _, err := validateCapabilityCatalog(initialized.Manifest); err != nil {
		return ContractSummary{}, fmt.Errorf("worker manifest capability catalog: %w", err)
	}

	health, err := client.Health(ctx)
	if err != nil {
		return ContractSummary{}, fmt.Errorf("worker health: %w", err)
	}
	if health.Status != "healthy" {
		return ContractSummary{}, fmt.Errorf("worker is not healthy: %s", health.Status)
	}

	capabilities, err := client.Capabilities(ctx)
	if err != nil {
		return ContractSummary{}, fmt.Errorf("worker capabilities: %w", err)
	}
	currentManifest := initialized.Manifest
	currentManifest.Capabilities = capabilities.Capabilities
	currentManifest.TaskSchemas = capabilities.TaskSchemas
	if err := validateManifestCapabilityMode(currentManifest, "hello.echo", "fixture"); err != nil {
		return ContractSummary{}, fmt.Errorf("worker fixture capability: %w", err)
	}

	const transientSecret = "CONTRACT_TEST_SECRET_VALUE"
	request := contractJobRequest("job-contract-execute", "attempt-contract-execute", time.Now().Add(2*time.Second))
	request.Config = map[string]any{"mode": "fixture", "message": "visible " + transientSecret}
	request.TransientSecrets = map[string]string{"fixture": transientSecret}
	var events []contracts.JobEvent
	result, err := client.Execute(ctx, request, func(event contracts.JobEvent) {
		events = append(events, event)
	})
	if err != nil {
		return ContractSummary{}, fmt.Errorf("execute fixture job: %w", err)
	}
	if result.Status != "succeeded" || len(events) != 1 || events[0].Sequence != 1 {
		return ContractSummary{}, errors.New("fixture execution did not emit one event and a succeeded result")
	}

	redactionDocument, err := json.Marshal(map[string]any{"events": events, "result": result})
	if err != nil {
		return ContractSummary{}, fmt.Errorf("encode redaction evidence: %w", err)
	}
	if bytes.Contains(redactionDocument, []byte(transientSecret)) {
		return ContractSummary{}, errors.New("worker leaked a transient secret in event or result")
	}

	cancelRequest := contractJobRequest("job-contract-cancel", "attempt-contract-cancel", time.Now().Add(50*time.Millisecond))
	cancelRequest.Config = map[string]any{"mode": "fixture", "message": "fixture delayed", "delayMs": 5000}
	cancelled, err := client.Execute(context.Background(), cancelRequest, nil)
	if err != nil {
		return ContractSummary{}, fmt.Errorf("cancel fixture job: %w", err)
	}
	if cancelled.Status != "cancelled" {
		return ContractSummary{}, fmt.Errorf("cancel fixture returned status %q", cancelled.Status)
	}

	if err := stdin.Close(); err != nil {
		return ContractSummary{}, fmt.Errorf("close worker stdin: %w", err)
	}
	if err := command.Wait(); err != nil {
		waited = true
		return ContractSummary{}, fmt.Errorf("worker process exit: %w", err)
	}
	waited = true
	if strings.Contains(stderr.String(), transientSecret) {
		return ContractSummary{}, errors.New("worker leaked a transient secret on stderr")
	}

	return ContractSummary{
		WorkerID:        initialized.Manifest.WorkerID,
		ProtocolVersion: initialized.ProtocolVersion,
		Cases:           append([]string(nil), contractCases...),
	}, nil
}

func contractJobRequest(jobID, attemptID string, deadline time.Time) contracts.JobRequest {
	return contracts.JobRequest{
		SchemaVersion:    "v1",
		ProtocolVersion:  ProtocolV1,
		JobID:            jobID,
		AttemptID:        attemptID,
		TaskType:         "hello.echo",
		Deadline:         deadline.UTC(),
		RunDirectory:     "/run/keypool/jobs/" + jobID,
		Config:           map[string]any{"mode": "fixture", "message": "fixture hello"},
		TransientSecrets: map[string]string{},
		Leases:           []contracts.ResourceLease{},
	}
}
