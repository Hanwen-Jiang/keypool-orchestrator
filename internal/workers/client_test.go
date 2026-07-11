package workers

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
)

func rawJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return data
}

func fixtureManifest() contracts.WorkerManifest {
	return contracts.WorkerManifest{
		SchemaVersion:    "v1",
		WorkerID:         "hello-go",
		WorkerVersion:    "0.1.0",
		ProtocolVersions: []string{ProtocolV1},
		Capabilities: []contracts.WorkerCapability{
			{Name: "hello.echo", Version: "v1", Modes: []string{"fixture"}},
		},
		TaskSchemas: map[string]contracts.TaskSchema{
			"hello.echo": {
				Request: "https://schemas.keypool-orchestrator.invalid/tasks/hello-echo-request.json",
				Result:  "https://schemas.keypool-orchestrator.invalid/tasks/hello-echo-result.json",
			},
		},
	}
}

func fixtureJobRequest() contracts.JobRequest {
	return contracts.JobRequest{
		SchemaVersion:    "v1",
		ProtocolVersion:  ProtocolV1,
		JobID:            "job-example-001",
		AttemptID:        "attempt-example-001",
		TaskType:         "hello.echo",
		Deadline:         time.Now().Add(time.Minute).UTC(),
		RunDirectory:     "/run/keypool/jobs/job-example-001",
		Config:           map[string]any{"message": "fixture hello"},
		TransientSecrets: map[string]string{},
		Leases:           []contracts.ResourceLease{},
	}
}

func fixtureEvent() contracts.JobEvent {
	return contracts.JobEvent{
		SchemaVersion: "v1",
		JobID:         "job-example-001",
		AttemptID:     "attempt-example-001",
		Sequence:      1,
		Stage:         "hello.running",
		Timestamp:     time.Now().UTC(),
		Severity:      "info",
		Message:       "fixture task started",
		Artifacts:     []contracts.ArtifactRef{},
	}
}

func fixtureResult() contracts.JobResult {
	return contracts.JobResult{
		SchemaVersion:   "v1",
		JobID:           "job-example-001",
		AttemptID:       "attempt-example-001",
		Status:          "succeeded",
		Outputs:         []map[string]any{{"kind": "hello", "message": "fixture hello"}},
		ResourceUpdates: []contracts.ResourceUpdate{},
		Diagnostics: contracts.Diagnostics{
			Summary:      "fixture task completed",
			ArtifactRefs: []string{},
		},
		Retry: contracts.RetryAdvice{Recommended: false},
	}
}

func TestClientInitializesAndExecutesWithEvents(t *testing.T) {
	controllerConn, workerConn := net.Pipe()
	t.Cleanup(func() {
		_ = controllerConn.Close()
		_ = workerConn.Close()
	})

	workerDone := make(chan error, 1)
	go func() {
		codec := NewCodec(workerConn, workerConn)
		initializeRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if initializeRequest.Method != MethodInitialize {
			workerDone <- &testProtocolError{"unexpected method " + initializeRequest.Method}
			return
		}
		if err := codec.Write(Message{
			JSONRPC: "2.0",
			ID:      initializeRequest.ID,
			Result: rawJSON(t, InitializeResult{
				ProtocolVersion: ProtocolV1,
				Manifest:        fixtureManifest(),
			}),
		}); err != nil {
			workerDone <- err
			return
		}

		executeRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if executeRequest.Method != MethodExecute {
			workerDone <- &testProtocolError{"unexpected method " + executeRequest.Method}
			return
		}
		if err := codec.Write(Message{
			JSONRPC: "2.0",
			ID:      executeRequest.ID,
			Result:  rawJSON(t, ExecuteAck{Accepted: true}),
		}); err != nil {
			workerDone <- err
			return
		}
		if err := codec.Write(Message{JSONRPC: "2.0", Method: NotificationEvent, Params: rawJSON(t, fixtureEvent())}); err != nil {
			workerDone <- err
			return
		}
		if err := codec.Write(Message{JSONRPC: "2.0", Method: NotificationResult, Params: rawJSON(t, fixtureResult())}); err != nil {
			workerDone <- err
			return
		}
		workerDone <- nil
	}()

	client := NewClient(controllerConn, controllerConn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	initialized, err := client.Initialize(ctx, InitializeParams{
		ProtocolVersions: []string{ProtocolV1},
		Controller:       ControllerInfo{ID: "poold", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	})
	if err != nil {
		t.Fatalf("initialize client: %v", err)
	}
	if initialized.ProtocolVersion != ProtocolV1 || initialized.Manifest.WorkerID != "hello-go" {
		t.Fatalf("unexpected initialize result: %#v", initialized)
	}

	var events []contracts.JobEvent
	result, err := client.Execute(ctx, fixtureJobRequest(), func(event contracts.JobEvent) {
		events = append(events, event)
	})
	if err != nil {
		t.Fatalf("execute job: %v", err)
	}
	if len(events) != 1 || events[0].Sequence != 1 {
		t.Fatalf("unexpected events: %#v", events)
	}
	if result.Status != "succeeded" || result.AttemptID != "attempt-example-001" {
		t.Fatalf("unexpected result: %#v", result)
	}
	if err := <-workerDone; err != nil {
		t.Fatalf("scripted worker: %v", err)
	}
}

func TestClientRejectsIncompatibleSelectedProtocol(t *testing.T) {
	controllerConn, workerConn := net.Pipe()
	t.Cleanup(func() {
		_ = controllerConn.Close()
		_ = workerConn.Close()
	})

	go func() {
		codec := NewCodec(workerConn, workerConn)
		request, err := codec.Read()
		if err != nil {
			return
		}
		_ = codec.Write(Message{
			JSONRPC: "2.0",
			ID:      request.ID,
			Result: rawJSON(t, InitializeResult{
				ProtocolVersion: "keypool.worker/v2",
				Manifest:        fixtureManifest(),
			}),
		})
	}()

	client := NewClient(controllerConn, controllerConn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := client.Initialize(ctx, InitializeParams{
		ProtocolVersions: []string{ProtocolV1},
		Controller:       ControllerInfo{ID: "poold", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	})
	if err == nil || !strings.Contains(err.Error(), "incompatible protocol") {
		t.Fatalf("expected incompatible protocol error, got %v", err)
	}
}

func TestClientDeadlineCancelsAndReturnsWorkerResult(t *testing.T) {
	controllerConn, workerConn := net.Pipe()
	t.Cleanup(func() {
		_ = controllerConn.Close()
		_ = workerConn.Close()
	})

	workerDone := make(chan error, 1)
	go func() {
		codec := NewCodec(workerConn, workerConn)
		initializeRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if err := codec.Write(Message{
			JSONRPC: "2.0",
			ID:      initializeRequest.ID,
			Result: rawJSON(t, InitializeResult{
				ProtocolVersion: ProtocolV1,
				Manifest:        fixtureManifest(),
			}),
		}); err != nil {
			workerDone <- err
			return
		}

		executeRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if err := codec.Write(Message{JSONRPC: "2.0", ID: executeRequest.ID, Result: rawJSON(t, ExecuteAck{Accepted: true})}); err != nil {
			workerDone <- err
			return
		}

		cancelRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if cancelRequest.Method != MethodCancel {
			workerDone <- &testProtocolError{"unexpected method " + cancelRequest.Method}
			return
		}
		if err := codec.Write(Message{JSONRPC: "2.0", ID: cancelRequest.ID, Result: rawJSON(t, CancelResult{Accepted: true})}); err != nil {
			workerDone <- err
			return
		}
		cancelled := fixtureResult()
		cancelled.Status = "cancelled"
		cancelled.Diagnostics.Summary = "fixture task cancelled"
		if err := codec.Write(Message{JSONRPC: "2.0", Method: NotificationResult, Params: rawJSON(t, cancelled)}); err != nil {
			workerDone <- err
			return
		}
		workerDone <- nil
	}()

	client := NewClient(controllerConn, controllerConn)
	initializeContext, initializeCancel := context.WithTimeout(context.Background(), time.Second)
	defer initializeCancel()
	if _, err := client.Initialize(initializeContext, InitializeParams{
		ProtocolVersions: []string{ProtocolV1},
		Controller:       ControllerInfo{ID: "poold", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	}); err != nil {
		t.Fatalf("initialize client: %v", err)
	}

	request := fixtureJobRequest()
	request.Deadline = time.Now().Add(30 * time.Millisecond).UTC()
	result, err := client.Execute(context.Background(), request, nil)
	if err != nil {
		t.Fatalf("execute cancelled job: %v", err)
	}
	if result.Status != "cancelled" {
		t.Fatalf("unexpected cancelled result: %#v", result)
	}
	if err := <-workerDone; err != nil {
		t.Fatalf("scripted worker: %v", err)
	}
}

func TestClientAcceptsTerminalResultWhenCancelReportsAlreadyTerminal(t *testing.T) {
	controllerConn, workerConn := net.Pipe()
	t.Cleanup(func() {
		_ = controllerConn.Close()
		_ = workerConn.Close()
	})

	workerDone := make(chan error, 1)
	go func() {
		codec := NewCodec(workerConn, workerConn)
		initializeRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if err := codec.Write(Message{
			JSONRPC: "2.0",
			ID:      initializeRequest.ID,
			Result: rawJSON(t, InitializeResult{
				ProtocolVersion: ProtocolV1,
				Manifest:        fixtureManifest(),
			}),
		}); err != nil {
			workerDone <- err
			return
		}
		executeRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if err := codec.Write(Message{JSONRPC: "2.0", ID: executeRequest.ID, Result: rawJSON(t, ExecuteAck{Accepted: true})}); err != nil {
			workerDone <- err
			return
		}

		cancelRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if cancelRequest.Method != MethodCancel {
			workerDone <- &testProtocolError{"unexpected method " + cancelRequest.Method}
			return
		}
		if err := codec.Write(Message{JSONRPC: "2.0", ID: cancelRequest.ID, Result: rawJSON(t, CancelResult{Accepted: false})}); err != nil {
			workerDone <- err
			return
		}
		cancelled := fixtureResult()
		cancelled.Status = "cancelled"
		cancelled.Diagnostics.Summary = "fixture task already terminal"
		if err := codec.Write(Message{JSONRPC: "2.0", Method: NotificationResult, Params: rawJSON(t, cancelled)}); err != nil {
			workerDone <- err
			return
		}
		workerDone <- nil
	}()

	client := NewClient(controllerConn, controllerConn)
	initializeContext, initializeCancel := context.WithTimeout(context.Background(), time.Second)
	defer initializeCancel()
	if _, err := client.Initialize(initializeContext, InitializeParams{
		ProtocolVersions: []string{ProtocolV1},
		Controller:       ControllerInfo{ID: "poold", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	}); err != nil {
		t.Fatalf("initialize client: %v", err)
	}

	request := fixtureJobRequest()
	request.Deadline = time.Now().Add(30 * time.Millisecond).UTC()
	result, err := client.Execute(context.Background(), request, nil)
	if err != nil {
		t.Fatalf("execute terminal-race job: %v", err)
	}
	if result.Status != "cancelled" {
		t.Fatalf("unexpected terminal-race result: %#v", result)
	}
	if err := <-workerDone; err != nil {
		t.Fatalf("scripted worker: %v", err)
	}
}

func TestClientRequestsHealthAndCapabilities(t *testing.T) {
	controllerConn, workerConn := net.Pipe()
	t.Cleanup(func() {
		_ = controllerConn.Close()
		_ = workerConn.Close()
	})

	workerDone := make(chan error, 1)
	go func() {
		codec := NewCodec(workerConn, workerConn)
		initializeRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if err := codec.Write(Message{
			JSONRPC: "2.0",
			ID:      initializeRequest.ID,
			Result: rawJSON(t, InitializeResult{
				ProtocolVersion: ProtocolV1,
				Manifest:        fixtureManifest(),
			}),
		}); err != nil {
			workerDone <- err
			return
		}

		healthRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if healthRequest.Method != MethodHealth {
			workerDone <- &testProtocolError{"unexpected method " + healthRequest.Method}
			return
		}
		if err := codec.Write(Message{
			JSONRPC: "2.0",
			ID:      healthRequest.ID,
			Result: rawJSON(t, HealthResult{
				Status:    "healthy",
				CheckedAt: time.Now().UTC(),
				Details:   map[string]any{"fixture": true},
			}),
		}); err != nil {
			workerDone <- err
			return
		}

		capabilitiesRequest, err := codec.Read()
		if err != nil {
			workerDone <- err
			return
		}
		if capabilitiesRequest.Method != MethodCapabilities {
			workerDone <- &testProtocolError{"unexpected method " + capabilitiesRequest.Method}
			return
		}
		if err := codec.Write(Message{
			JSONRPC: "2.0",
			ID:      capabilitiesRequest.ID,
			Result: rawJSON(t, CapabilitiesResult{
				Capabilities: fixtureManifest().Capabilities,
				TaskSchemas:  fixtureManifest().TaskSchemas,
			}),
		}); err != nil {
			workerDone <- err
			return
		}
		workerDone <- nil
	}()

	client := NewClient(controllerConn, controllerConn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := client.Initialize(ctx, InitializeParams{
		ProtocolVersions: []string{ProtocolV1},
		Controller:       ControllerInfo{ID: "poold", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	}); err != nil {
		t.Fatalf("initialize client: %v", err)
	}

	health, err := client.Health(ctx)
	if err != nil {
		t.Fatalf("worker health: %v", err)
	}
	if health.Status != "healthy" || !health.Details["fixture"].(bool) {
		t.Fatalf("unexpected health: %#v", health)
	}
	capabilities, err := client.Capabilities(ctx)
	if err != nil {
		t.Fatalf("worker capabilities: %v", err)
	}
	if len(capabilities.Capabilities) != 1 || capabilities.Capabilities[0].Name != "hello.echo" {
		t.Fatalf("unexpected capabilities: %#v", capabilities)
	}
	if err := <-workerDone; err != nil {
		t.Fatalf("scripted worker: %v", err)
	}
}

func TestClientRejectsEventForDifferentJob(t *testing.T) {
	controllerConn, workerConn := net.Pipe()
	t.Cleanup(func() {
		_ = controllerConn.Close()
		_ = workerConn.Close()
	})

	go func() {
		codec := NewCodec(workerConn, workerConn)
		initializeRequest, err := codec.Read()
		if err != nil {
			return
		}
		_ = codec.Write(Message{
			JSONRPC: "2.0",
			ID:      initializeRequest.ID,
			Result: rawJSON(t, InitializeResult{
				ProtocolVersion: ProtocolV1,
				Manifest:        fixtureManifest(),
			}),
		})
		executeRequest, err := codec.Read()
		if err != nil {
			return
		}
		_ = codec.Write(Message{JSONRPC: "2.0", ID: executeRequest.ID, Result: rawJSON(t, ExecuteAck{Accepted: true})})
		wrongJobEvent := fixtureEvent()
		wrongJobEvent.JobID = "job-example-other"
		_ = codec.Write(Message{JSONRPC: "2.0", Method: NotificationEvent, Params: rawJSON(t, wrongJobEvent)})
		_ = codec.Write(Message{JSONRPC: "2.0", Method: NotificationResult, Params: rawJSON(t, fixtureResult())})
	}()

	client := NewClient(controllerConn, controllerConn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := client.Initialize(ctx, InitializeParams{
		ProtocolVersions: []string{ProtocolV1},
		Controller:       ControllerInfo{ID: "poold", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	}); err != nil {
		t.Fatalf("initialize client: %v", err)
	}

	_, err := client.Execute(ctx, fixtureJobRequest(), nil)
	if err == nil || !strings.Contains(err.Error(), "job id") {
		t.Fatalf("expected mismatched job id error, got %v", err)
	}
}

func TestClientRejectsResultForDifferentJob(t *testing.T) {
	controllerConn, workerConn := net.Pipe()
	t.Cleanup(func() {
		_ = controllerConn.Close()
		_ = workerConn.Close()
	})

	go func() {
		codec := NewCodec(workerConn, workerConn)
		initializeRequest, err := codec.Read()
		if err != nil {
			return
		}
		_ = codec.Write(Message{
			JSONRPC: "2.0",
			ID:      initializeRequest.ID,
			Result: rawJSON(t, InitializeResult{
				ProtocolVersion: ProtocolV1,
				Manifest:        fixtureManifest(),
			}),
		})
		executeRequest, err := codec.Read()
		if err != nil {
			return
		}
		_ = codec.Write(Message{JSONRPC: "2.0", ID: executeRequest.ID, Result: rawJSON(t, ExecuteAck{Accepted: true})})
		wrongJobResult := fixtureResult()
		wrongJobResult.JobID = "job-example-other"
		_ = codec.Write(Message{JSONRPC: "2.0", Method: NotificationResult, Params: rawJSON(t, wrongJobResult)})
	}()

	client := NewClient(controllerConn, controllerConn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := client.Initialize(ctx, InitializeParams{
		ProtocolVersions: []string{ProtocolV1},
		Controller:       ControllerInfo{ID: "poold", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	}); err != nil {
		t.Fatalf("initialize client: %v", err)
	}

	_, err := client.Execute(ctx, fixtureJobRequest(), nil)
	if err == nil || !strings.Contains(err.Error(), "job id") {
		t.Fatalf("expected mismatched job id error, got %v", err)
	}
}

type testProtocolError struct{ message string }

func (e *testProtocolError) Error() string { return e.message }
