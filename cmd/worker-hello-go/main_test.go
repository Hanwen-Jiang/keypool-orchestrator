package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
)

func TestRunHelloWorkerProtocol(t *testing.T) {
	controllerToWorkerReader, controllerToWorkerWriter := io.Pipe()
	workerToControllerReader, workerToControllerWriter := io.Pipe()
	t.Cleanup(func() {
		_ = controllerToWorkerReader.Close()
		_ = controllerToWorkerWriter.Close()
		_ = workerToControllerReader.Close()
		_ = workerToControllerWriter.Close()
	})

	var stderr bytes.Buffer
	runDone := make(chan error, 1)
	go func() {
		runDone <- run(context.Background(), controllerToWorkerReader, workerToControllerWriter, &stderr)
	}()
	codec := workers.NewCodec(workerToControllerReader, controllerToWorkerWriter)

	initialize := workers.InitializeParams{
		ProtocolVersions: []string{workers.ProtocolV1},
		Controller:       workers.ControllerInfo{ID: "contract-test", Version: "0.1.0"},
		MaxFrameBytes:    workers.MaxFrameBytes,
	}
	initializeResponse := request(t, codec, 1, workers.MethodInitialize, initialize)
	var initialized workers.InitializeResult
	decodeResult(t, initializeResponse, &initialized)
	if initialized.ProtocolVersion != workers.ProtocolV1 || initialized.Manifest.WorkerID != "hello-go" {
		t.Fatalf("unexpected initialize result: %#v", initialized)
	}

	healthResponse := request(t, codec, 2, workers.MethodHealth, map[string]any{})
	var health workers.HealthResult
	decodeResult(t, healthResponse, &health)
	if health.Status != "healthy" || health.CheckedAt.IsZero() {
		t.Fatalf("unexpected health: %#v", health)
	}

	capabilitiesResponse := request(t, codec, 3, workers.MethodCapabilities, map[string]any{})
	var capabilities workers.CapabilitiesResult
	decodeResult(t, capabilitiesResponse, &capabilities)
	if len(capabilities.Capabilities) != 1 || capabilities.Capabilities[0].Name != "hello.echo" {
		t.Fatalf("unexpected capabilities: %#v", capabilities)
	}

	job := contracts.JobRequest{
		SchemaVersion:    "v1",
		ProtocolVersion:  workers.ProtocolV1,
		JobID:            "job-hello-001",
		AttemptID:        "attempt-hello-001",
		TaskType:         "hello.echo",
		Deadline:         time.Now().Add(time.Minute).UTC(),
		RunDirectory:     "/run/keypool/jobs/job-hello-001",
		Config:           map[string]any{"message": "visible fixture-transient-token"},
		TransientSecrets: map[string]string{"token": "fixture-transient-token"},
		Leases:           []contracts.ResourceLease{},
	}
	if err := codec.Write(workers.Message{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`4`),
		Method:  workers.MethodExecute,
		Params:  encodeRaw(t, job),
	}); err != nil {
		t.Fatalf("write execute request: %v", err)
	}

	ackMessage := readMessage(t, codec)
	if string(ackMessage.ID) != "4" || ackMessage.Method != "" {
		t.Fatalf("execute acknowledgement was not first: %#v", ackMessage)
	}
	var ack workers.ExecuteAck
	decodeResult(t, ackMessage, &ack)
	if !ack.Accepted {
		t.Fatal("execute was not accepted")
	}

	eventMessage := readMessage(t, codec)
	if eventMessage.Method != workers.NotificationEvent {
		t.Fatalf("expected event notification, got %#v", eventMessage)
	}
	validateNotification(t, "job-event", eventMessage.Params)
	resultMessage := readMessage(t, codec)
	if resultMessage.Method != workers.NotificationResult {
		t.Fatalf("expected result notification, got %#v", resultMessage)
	}
	validateNotification(t, "job-result", resultMessage.Params)
	var result contracts.JobResult
	if err := json.Unmarshal(resultMessage.Params, &result); err != nil {
		t.Fatalf("decode job result: %v", err)
	}
	if result.Status != "succeeded" || result.Outputs[0]["message"] != "visible "+workers.RedactedMarker {
		t.Fatalf("unexpected result: %#v", result)
	}

	transcript := string(eventMessage.Params) + string(resultMessage.Params) + stderr.String()
	if strings.Contains(transcript, "fixture-transient-token") {
		t.Fatalf("transient secret leaked in worker output: %s", transcript)
	}

	_ = controllerToWorkerWriter.Close()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("worker run returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after stdin closed")
	}
}

func TestRunHelloWorkerCancel(t *testing.T) {
	controllerToWorkerReader, controllerToWorkerWriter := io.Pipe()
	workerToControllerReader, workerToControllerWriter := io.Pipe()
	t.Cleanup(func() {
		_ = controllerToWorkerReader.Close()
		_ = controllerToWorkerWriter.Close()
		_ = workerToControllerReader.Close()
		_ = workerToControllerWriter.Close()
	})

	runDone := make(chan error, 1)
	go func() {
		runDone <- run(context.Background(), controllerToWorkerReader, workerToControllerWriter, io.Discard)
	}()
	codec := workers.NewCodec(workerToControllerReader, controllerToWorkerWriter)
	initializeResponse := request(t, codec, 1, workers.MethodInitialize, workers.InitializeParams{
		ProtocolVersions: []string{workers.ProtocolV1},
		Controller:       workers.ControllerInfo{ID: "contract-test", Version: "0.1.0"},
		MaxFrameBytes:    workers.MaxFrameBytes,
	})
	var initialized workers.InitializeResult
	decodeResult(t, initializeResponse, &initialized)

	job := contracts.JobRequest{
		SchemaVersion:    "v1",
		ProtocolVersion:  workers.ProtocolV1,
		JobID:            "job-cancel-001",
		AttemptID:        "attempt-cancel-001",
		TaskType:         "hello.echo",
		Deadline:         time.Now().Add(time.Minute).UTC(),
		RunDirectory:     "/run/keypool/jobs/job-cancel-001",
		Config:           map[string]any{"message": "fixture delayed", "delayMs": 500},
		TransientSecrets: map[string]string{},
		Leases:           []contracts.ResourceLease{},
	}
	if err := codec.Write(workers.Message{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`2`),
		Method:  workers.MethodExecute,
		Params:  encodeRaw(t, job),
	}); err != nil {
		t.Fatalf("write execute request: %v", err)
	}
	var ack workers.ExecuteAck
	decodeResult(t, readMessage(t, codec), &ack)
	if !ack.Accepted {
		t.Fatal("execute was not accepted")
	}
	if event := readMessage(t, codec); event.Method != workers.NotificationEvent {
		t.Fatalf("expected event before cancellation, got %#v", event)
	}

	if err := codec.Write(workers.Message{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`3`),
		Method:  workers.MethodCancel,
		Params: encodeRaw(t, workers.CancelParams{
			AttemptID: job.AttemptID,
			Reason:    "fixture cancellation",
		}),
	}); err != nil {
		t.Fatalf("write cancel request: %v", err)
	}
	cancelResponse := readMessage(t, codec)
	if string(cancelResponse.ID) != "3" {
		t.Fatalf("cancel response was not next: %#v", cancelResponse)
	}
	var cancelled workers.CancelResult
	decodeResult(t, cancelResponse, &cancelled)
	if !cancelled.Accepted {
		t.Fatal("cancel was not accepted")
	}

	resultMessage := readMessage(t, codec)
	if resultMessage.Method != workers.NotificationResult {
		t.Fatalf("expected cancelled result, got %#v", resultMessage)
	}
	var result contracts.JobResult
	if err := json.Unmarshal(resultMessage.Params, &result); err != nil {
		t.Fatalf("decode cancelled result: %v", err)
	}
	if result.Status != "cancelled" {
		t.Fatalf("unexpected cancelled result: %#v", result)
	}

	_ = controllerToWorkerWriter.Close()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("worker run returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after stdin closed")
	}
}

func request(t *testing.T, codec *workers.Codec, id int, method string, params any) workers.Message {
	t.Helper()
	idJSON, err := json.Marshal(id)
	if err != nil {
		t.Fatalf("encode request id: %v", err)
	}
	if err := codec.Write(workers.Message{
		JSONRPC: "2.0",
		ID:      idJSON,
		Method:  method,
		Params:  encodeRaw(t, params),
	}); err != nil {
		t.Fatalf("write %s request: %v", method, err)
	}
	return readMessage(t, codec)
}

func readMessage(t *testing.T, codec *workers.Codec) workers.Message {
	t.Helper()
	message, err := codec.Read()
	if err != nil {
		t.Fatalf("read worker message: %v", err)
	}
	return message
}

func encodeRaw(t *testing.T, value any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode JSON: %v", err)
	}
	return data
}

func decodeResult(t *testing.T, message workers.Message, target any) {
	t.Helper()
	if message.Error != nil {
		t.Fatalf("worker returned RPC error: %v", message.Error)
	}
	if err := json.Unmarshal(message.Result, target); err != nil {
		t.Fatalf("decode result: %v", err)
	}
}

func validateNotification(t *testing.T, schemaName string, raw json.RawMessage) {
	t.Helper()
	var document any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatalf("decode %s notification: %v", schemaName, err)
	}
	if err := contracts.ValidateV1(schemaName, document); err != nil {
		t.Fatalf("validate %s notification: %v", schemaName, err)
	}
}
