package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
)

const workerVersion = "0.1.0"

type helloAttempt struct {
	cancel context.CancelFunc
}

type helloServer struct {
	ctx    context.Context
	codec  *workers.Codec
	stderr io.Writer

	initialized bool
	mu          sync.Mutex
	active      map[string]*helloAttempt
	wg          sync.WaitGroup
}

func main() {
	if err := run(context.Background(), os.Stdin, os.Stdout, os.Stderr); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "hello worker stopped: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, input io.Reader, output io.Writer, stderr io.Writer) error {
	serverContext, cancel := context.WithCancel(ctx)
	defer cancel()
	server := &helloServer{
		ctx:    serverContext,
		codec:  workers.NewCodec(input, output),
		stderr: stderr,
		active: make(map[string]*helloAttempt),
	}

	for {
		message, err := server.codec.Read()
		if errors.Is(err, io.EOF) {
			server.cancelAll()
			server.wg.Wait()
			return nil
		}
		if err != nil {
			server.cancelAll()
			return err
		}
		if len(message.ID) == 0 || message.Method == "" {
			server.cancelAll()
			return errors.New("worker received a non-request JSON-RPC message")
		}
		if err := server.handle(message); err != nil {
			server.cancelAll()
			return err
		}
	}
}

func (s *helloServer) handle(message workers.Message) error {
	switch message.Method {
	case workers.MethodInitialize:
		var params workers.InitializeParams
		if err := json.Unmarshal(message.Params, &params); err != nil {
			return writeRPCError(s.codec, message.ID, -32602, "invalid initialize params")
		}
		if !contains(params.ProtocolVersions, workers.ProtocolV1) {
			return writeRPCError(s.codec, message.ID, -32001, "incompatible protocol")
		}
		s.initialized = true
		return writeRPCResult(s.codec, message.ID, workers.InitializeResult{
			ProtocolVersion: workers.ProtocolV1,
			Manifest:        manifest(),
		})
	case workers.MethodHealth:
		if !s.initialized {
			return writeRPCError(s.codec, message.ID, -32002, "initialize required")
		}
		return writeRPCResult(s.codec, message.ID, workers.HealthResult{
			Status:    "healthy",
			CheckedAt: time.Now().UTC(),
			Details:   map[string]any{"mode": "fixture"},
		})
	case workers.MethodCapabilities:
		if !s.initialized {
			return writeRPCError(s.codec, message.ID, -32002, "initialize required")
		}
		workerManifest := manifest()
		return writeRPCResult(s.codec, message.ID, workers.CapabilitiesResult{
			Capabilities: workerManifest.Capabilities,
			TaskSchemas:  workerManifest.TaskSchemas,
		})
	case workers.MethodExecute:
		if !s.initialized {
			return writeRPCError(s.codec, message.ID, -32002, "initialize required")
		}
		return s.acceptHello(message)
	case workers.MethodCancel:
		if !s.initialized {
			return writeRPCError(s.codec, message.ID, -32002, "initialize required")
		}
		return s.cancelAttempt(message)
	default:
		return writeRPCError(s.codec, message.ID, -32601, "method not found")
	}
}

func (s *helloServer) acceptHello(message workers.Message) error {
	var document any
	if err := json.Unmarshal(message.Params, &document); err != nil {
		return writeRPCError(s.codec, message.ID, -32005, "invalid job request")
	}
	if err := contracts.ValidateV1("job-request", document); err != nil {
		return writeRPCError(s.codec, message.ID, -32005, "invalid job request")
	}
	var request contracts.JobRequest
	if err := json.Unmarshal(message.Params, &request); err != nil {
		return writeRPCError(s.codec, message.ID, -32005, "invalid job request")
	}
	if request.TaskType != "hello.echo" {
		return writeRPCError(s.codec, message.ID, -32004, "unsupported task type")
	}
	if !request.Deadline.After(time.Now()) {
		return writeRPCError(s.codec, message.ID, -32005, "invalid job request")
	}

	attemptContext, cancel := context.WithDeadline(s.ctx, request.Deadline)
	attempt := &helloAttempt{cancel: cancel}
	s.mu.Lock()
	if _, exists := s.active[request.AttemptID]; exists {
		s.mu.Unlock()
		cancel()
		return writeRPCError(s.codec, message.ID, -32003, "duplicate active attempt")
	}
	s.active[request.AttemptID] = attempt
	s.mu.Unlock()

	if err := writeRPCResult(s.codec, message.ID, workers.ExecuteAck{Accepted: true}); err != nil {
		s.finishAttempt(request.AttemptID, attempt)
		cancel()
		return err
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		if err := s.executeHello(attemptContext, request, attempt); err != nil {
			_, _ = fmt.Fprintln(s.stderr, "hello attempt output failed")
		}
	}()
	return nil
}

func (s *helloServer) cancelAttempt(message workers.Message) error {
	var params workers.CancelParams
	if err := json.Unmarshal(message.Params, &params); err != nil || params.AttemptID == "" {
		return writeRPCError(s.codec, message.ID, -32602, "invalid cancel params")
	}
	s.mu.Lock()
	attempt := s.active[params.AttemptID]
	s.mu.Unlock()
	accepted := attempt != nil
	if err := writeRPCResult(s.codec, message.ID, workers.CancelResult{Accepted: accepted}); err != nil {
		return err
	}
	if accepted {
		attempt.cancel()
	}
	return nil
}

func (s *helloServer) executeHello(ctx context.Context, request contracts.JobRequest, attempt *helloAttempt) error {
	redactor := workers.NewRedactor(request.TransientSecrets)
	event := contracts.JobEvent{
		SchemaVersion: "v1",
		JobID:         request.JobID,
		AttemptID:     request.AttemptID,
		Sequence:      1,
		Stage:         "hello.running",
		Timestamp:     time.Now().UTC(),
		Severity:      "info",
		Message:       "fixture task started",
		Artifacts:     []contracts.ArtifactRef{},
	}
	if err := writeNotification(s.codec, workers.NotificationEvent, event); err != nil {
		s.finishAttempt(request.AttemptID, attempt)
		return err
	}

	delay := configDelay(request.Config)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	status := "succeeded"
	summary := "fixture task completed"
	select {
	case <-timer.C:
	case <-ctx.Done():
		status = "cancelled"
		summary = "fixture task cancelled"
	}

	messageValue, _ := request.Config["message"].(string)
	result := contracts.JobResult{
		SchemaVersion:   "v1",
		JobID:           request.JobID,
		AttemptID:       request.AttemptID,
		Status:          status,
		Outputs:         []map[string]any{{"kind": "hello", "message": redactor.String(messageValue)}},
		ResourceUpdates: []contracts.ResourceUpdate{},
		Diagnostics: contracts.Diagnostics{
			Summary:      summary,
			ArtifactRefs: []string{},
		},
		Retry: contracts.RetryAdvice{Recommended: false},
	}
	s.finishAttempt(request.AttemptID, attempt)
	return writeNotification(s.codec, workers.NotificationResult, result)
}

func (s *helloServer) finishAttempt(attemptID string, attempt *helloAttempt) {
	s.mu.Lock()
	if s.active[attemptID] == attempt {
		delete(s.active, attemptID)
	}
	s.mu.Unlock()
}

func (s *helloServer) cancelAll() {
	s.mu.Lock()
	attempts := make([]*helloAttempt, 0, len(s.active))
	for _, attempt := range s.active {
		attempts = append(attempts, attempt)
	}
	s.mu.Unlock()
	for _, attempt := range attempts {
		attempt.cancel()
	}
}

func configDelay(config map[string]any) time.Duration {
	value, ok := config["delayMs"]
	if !ok {
		return 0
	}
	switch typed := value.(type) {
	case float64:
		if typed > 0 {
			return time.Duration(typed) * time.Millisecond
		}
	case int:
		if typed > 0 {
			return time.Duration(typed) * time.Millisecond
		}
	case int64:
		if typed > 0 {
			return time.Duration(typed) * time.Millisecond
		}
	}
	return 0
}

func manifest() contracts.WorkerManifest {
	return contracts.WorkerManifest{
		SchemaVersion:    "v1",
		WorkerID:         "hello-go",
		WorkerVersion:    workerVersion,
		ProtocolVersions: []string{workers.ProtocolV1},
		Capabilities: []contracts.WorkerCapability{
			{Name: "hello.echo", Version: "v1", Modes: []string{"fixture"}},
		},
		TaskSchemas: map[string]contracts.TaskSchema{
			"hello.echo": {
				Request: "https://schemas.keypool-orchestrator.invalid/tasks/hello-echo-request.json",
				Result:  "https://schemas.keypool-orchestrator.invalid/tasks/hello-echo-result.json",
			},
		},
		Health: &contracts.WorkerManifestHealth{
			Summary:      "fixture worker ready",
			Dependencies: []string{},
		},
	}
}

func writeRPCResult(codec *workers.Codec, id json.RawMessage, result any) error {
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return codec.Write(workers.Message{JSONRPC: "2.0", ID: id, Result: data})
}

func writeRPCError(codec *workers.Codec, id json.RawMessage, code int, message string) error {
	return codec.Write(workers.Message{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &workers.RPCError{Code: code, Message: message},
	})
}

func writeNotification(codec *workers.Codec, method string, params any) error {
	data, err := json.Marshal(params)
	if err != nil {
		return err
	}
	return codec.Write(workers.Message{JSONRPC: "2.0", Method: method, Params: data})
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
