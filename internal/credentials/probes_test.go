package credentials

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestOptionalProbesDoNotRunUnlessExplicitlyEnabled(t *testing.T) {
	credential := probeFixtureCredential()
	executor := &probeExecutor{}

	outcome, err := RunOptionalProbes(context.Background(), credential, ProbeConfig{}, executor)
	if err != nil {
		t.Fatalf("run disabled probes: %v", err)
	}
	if executor.Calls() != 0 || outcome.Failure != nil || !reflect.DeepEqual(outcome.Credential, credential) {
		t.Fatalf("disabled probe outcome=%#v calls=%d", outcome, executor.Calls())
	}
}

func TestOptionalProbeSuccessUpdatesOnlyProbeFields(t *testing.T) {
	credential := probeFixtureCredential()
	health := true
	executor := &probeExecutor{observation: ProbeObservation{
		Models:    []string{"fixture-model-b", "fixture-model-a", "fixture-model-a"},
		Groups:    []UpstreamGroup{{ID: "group-a", Name: "A"}},
		Balance:   &Balance{Amount: 7.5, Currency: "USD"},
		KeyHealth: &health,
	}}

	outcome, err := RunOptionalProbes(context.Background(), credential, ProbeConfig{
		Models:        true,
		Groups:        true,
		Balance:       true,
		KeyHealth:     true,
		Timeout:       time.Second,
		FailurePolicy: ProbeFailureContinue,
	}, executor)
	if err != nil {
		t.Fatalf("run successful probes: %v", err)
	}
	if outcome.Failure != nil || !reflect.DeepEqual(outcome.Credential.Models, []string{"fixture-model-a", "fixture-model-b"}) ||
		outcome.Credential.Balance == nil || outcome.Credential.Balance.Amount != 7.5 ||
		len(outcome.Observation.Groups) != 1 || outcome.Observation.KeyHealth == nil || !*outcome.Observation.KeyHealth {
		t.Fatalf("successful probe outcome=%#v", outcome)
	}
	request := executor.Request()
	if request.SecretRef != credential.SecretRef || strings.Contains(request.SecretRef, "FIXTURE_PROBE_KEY") {
		t.Fatalf("probe request secret boundary=%#v", request)
	}
}

func TestOptionalProbeTimeoutKeepsCredentialAndRecordsSanitizedFailure(t *testing.T) {
	credential := probeFixtureCredential()
	executor := &probeExecutor{waitForCancellation: true, err: errors.New("FIXTURE_PROBE_KEY failed")}
	started := time.Now()

	outcome, err := RunOptionalProbes(context.Background(), credential, ProbeConfig{
		Models:        true,
		Timeout:       20 * time.Millisecond,
		FailurePolicy: ProbeFailurePause,
	}, executor)
	if err != nil {
		t.Fatalf("run timed out probes: %v", err)
	}
	if time.Since(started) > time.Second {
		t.Fatal("probe timeout was not bounded")
	}
	if !reflect.DeepEqual(outcome.Credential, credential) || outcome.Failure == nil {
		t.Fatalf("timed out probe outcome=%#v", outcome)
	}
	if outcome.Failure.Policy != ProbeFailurePause ||
		strings.Contains(outcome.Failure.Summary, "FIXTURE_PROBE_KEY") ||
		outcome.Failure.Summary != "optional credential probe failed" {
		t.Fatalf("probe failure was not sanitized: %#v", outcome.Failure)
	}
}

func probeFixtureCredential() UpstreamCredential {
	return UpstreamCredential{
		SchemaVersion:     "v1",
		CredentialID:      "credential-probe-fixture",
		SiteID:            "fixture-site",
		APIBaseURL:        "https://api.fixture-site.invalid/v1",
		SecretRef:         "env://FIXTURE_PROBE_SECRET",
		Platform:          "openai",
		ProtocolHints:     []string{"openai-compatible"},
		UpstreamGroup:     &UpstreamGroup{ID: "group-main", Name: "Main"},
		Models:            []string{"fixture-model-old"},
		SourceIdentityRef: "identity-fixture",
		Provenance: Provenance{
			JobID:             "job-fixture",
			AttemptID:         "attempt-fixture",
			ProfileRevisionID: "profile-fixture",
			Protocol:          ProtocolMailRegister,
			SiteVersion:       "1.0.0",
			ConnectorVersions: map[string]string{"site": "1.0.0"},
			InputHashes:       map[string]string{"workerResult": strings.Repeat("a", 64)},
			AcquiredAt:        normalizationTime.Format(time.RFC3339Nano),
		},
	}
}

type probeExecutor struct {
	mutex               sync.Mutex
	calls               int
	request             ProbeRequest
	observation         ProbeObservation
	err                 error
	waitForCancellation bool
}

func (executor *probeExecutor) Probe(ctx context.Context, request ProbeRequest) (ProbeObservation, error) {
	executor.mutex.Lock()
	executor.calls++
	executor.request = request
	executor.mutex.Unlock()
	if executor.waitForCancellation {
		<-ctx.Done()
	}
	return executor.observation, executor.err
}

func (executor *probeExecutor) Calls() int {
	executor.mutex.Lock()
	defer executor.mutex.Unlock()
	return executor.calls
}

func (executor *probeExecutor) Request() ProbeRequest {
	executor.mutex.Lock()
	defer executor.mutex.Unlock()
	return executor.request
}
