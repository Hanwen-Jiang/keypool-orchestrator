package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
)

type EventHandler func(contracts.JobEvent)

type ExecutionError struct {
	Accepted bool
	Err      error
}

func (executionError *ExecutionError) Error() string {
	if executionError == nil || executionError.Err == nil {
		return "worker execution failed"
	}
	return executionError.Err.Error()
}

func (executionError *ExecutionError) Unwrap() error {
	if executionError == nil {
		return nil
	}
	return executionError.Err
}

type pendingCall struct {
	method    string
	attemptID string
	response  chan Message
}

type attemptStream struct {
	jobID        string
	accepted     bool
	lastSequence int64
	events       chan contracts.JobEvent
	result       chan contracts.JobResult
}

type Client struct {
	codec *Codec
	next  atomic.Uint64

	mu              sync.Mutex
	pending         map[string]*pendingCall
	attempts        map[string]*attemptStream
	initialized     bool
	protocolVersion string
	manifest        contracts.WorkerManifest
	terminalErr     error
	done            chan struct{}
	failOnce        sync.Once
}

func NewClient(reader io.Reader, writer io.Writer) *Client {
	client := &Client{
		codec:    NewCodec(reader, writer),
		pending:  make(map[string]*pendingCall),
		attempts: make(map[string]*attemptStream),
		done:     make(chan struct{}),
	}
	go client.readLoop()
	return client
}

func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("JSON-RPC error %d: %s", e.Code, e.Message)
}

func (c *Client) Initialize(ctx context.Context, params InitializeParams) (InitializeResult, error) {
	message, err := c.call(ctx, MethodInitialize, params, "")
	if err != nil {
		return InitializeResult{}, err
	}
	var result InitializeResult
	if err := json.Unmarshal(message.Result, &result); err != nil {
		return InitializeResult{}, fmt.Errorf("decode initialize result: %w", err)
	}
	if !containsString(params.ProtocolVersions, result.ProtocolVersion) || !containsString(result.Manifest.ProtocolVersions, result.ProtocolVersion) {
		return InitializeResult{}, fmt.Errorf("incompatible protocol selected by worker: %q", result.ProtocolVersion)
	}
	if err := validateContract("worker-manifest", result.Manifest); err != nil {
		return InitializeResult{}, fmt.Errorf("invalid worker manifest: %w", err)
	}

	c.mu.Lock()
	c.initialized = true
	c.protocolVersion = result.ProtocolVersion
	c.manifest = result.Manifest
	c.mu.Unlock()
	return result, nil
}

func (c *Client) Health(ctx context.Context) (HealthResult, error) {
	if err := c.requireInitialized(); err != nil {
		return HealthResult{}, err
	}
	message, err := c.call(ctx, MethodHealth, struct{}{}, "")
	if err != nil {
		return HealthResult{}, err
	}
	var result HealthResult
	if err := json.Unmarshal(message.Result, &result); err != nil {
		return HealthResult{}, fmt.Errorf("decode health result: %w", err)
	}
	if result.Status != "healthy" && result.Status != "degraded" && result.Status != "unhealthy" {
		return HealthResult{}, fmt.Errorf("invalid worker health status %q", result.Status)
	}
	if result.CheckedAt.IsZero() {
		return HealthResult{}, errors.New("worker health result has no checkedAt timestamp")
	}
	return result, nil
}

func (c *Client) Capabilities(ctx context.Context) (CapabilitiesResult, error) {
	if err := c.requireInitialized(); err != nil {
		return CapabilitiesResult{}, err
	}
	message, err := c.call(ctx, MethodCapabilities, struct{}{}, "")
	if err != nil {
		return CapabilitiesResult{}, err
	}
	var result CapabilitiesResult
	if err := json.Unmarshal(message.Result, &result); err != nil {
		return CapabilitiesResult{}, fmt.Errorf("decode capabilities result: %w", err)
	}

	c.mu.Lock()
	manifest := c.manifest
	c.mu.Unlock()
	manifest.Capabilities = result.Capabilities
	manifest.TaskSchemas = result.TaskSchemas
	if err := validateContract("worker-manifest", manifest); err != nil {
		return CapabilitiesResult{}, fmt.Errorf("invalid worker capabilities: %w", err)
	}
	return result, nil
}

func (c *Client) Execute(ctx context.Context, request contracts.JobRequest, onEvent EventHandler) (contracts.JobResult, error) {
	if err := validateContract("job-request", request); err != nil {
		return contracts.JobResult{}, fmt.Errorf("invalid job request: %w", err)
	}

	c.mu.Lock()
	if !c.initialized {
		c.mu.Unlock()
		return contracts.JobResult{}, errors.New("worker client is not initialized")
	}
	if request.ProtocolVersion != c.protocolVersion {
		c.mu.Unlock()
		return contracts.JobResult{}, fmt.Errorf("job protocol %q does not match initialized protocol %q", request.ProtocolVersion, c.protocolVersion)
	}
	if _, exists := c.attempts[request.AttemptID]; exists {
		c.mu.Unlock()
		return contracts.JobResult{}, fmt.Errorf("attempt %q is already executing", request.AttemptID)
	}
	stream := &attemptStream{
		jobID:  request.JobID,
		events: make(chan contracts.JobEvent, 64),
		result: make(chan contracts.JobResult, 1),
	}
	c.attempts[request.AttemptID] = stream
	c.mu.Unlock()

	cleanup := func() {
		c.mu.Lock()
		delete(c.attempts, request.AttemptID)
		c.mu.Unlock()
	}

	executionContext := ctx
	var cancel context.CancelFunc
	if !request.Deadline.IsZero() {
		executionContext, cancel = context.WithDeadline(ctx, request.Deadline)
		defer cancel()
	}

	response, err := c.call(executionContext, MethodExecute, request, request.AttemptID)
	if err != nil {
		cleanup()
		return contracts.JobResult{}, &ExecutionError{Accepted: false, Err: err}
	}
	var ack ExecuteAck
	if err := json.Unmarshal(response.Result, &ack); err != nil {
		cleanup()
		return contracts.JobResult{}, &ExecutionError{Accepted: false, Err: fmt.Errorf("decode execute acknowledgement: %w", err)}
	}
	if !ack.Accepted {
		cleanup()
		return contracts.JobResult{}, &ExecutionError{Accepted: false, Err: errors.New("worker rejected execute request")}
	}

	for {
		select {
		case event := <-stream.events:
			if onEvent != nil {
				onEvent(event)
			}
		case result := <-stream.result:
			cleanup()
			return result, nil
		case <-executionContext.Done():
			cancelContext, cancelRequest := context.WithTimeout(context.Background(), time.Second)
			_, _ = c.Cancel(cancelContext, CancelParams{AttemptID: request.AttemptID, Reason: executionContext.Err().Error()})
			cancelRequest()
			grace := time.NewTimer(time.Second)
			defer grace.Stop()
			for {
				select {
				case event := <-stream.events:
					if onEvent != nil {
						onEvent(event)
					}
				case result := <-stream.result:
					cleanup()
					return result, nil
				case <-grace.C:
					cleanup()
					return contracts.JobResult{}, &ExecutionError{Accepted: true, Err: executionContext.Err()}
				case <-c.done:
					cleanup()
					return contracts.JobResult{}, &ExecutionError{Accepted: true, Err: c.clientError()}
				}
			}
		case <-c.done:
			cleanup()
			return contracts.JobResult{}, &ExecutionError{Accepted: true, Err: c.clientError()}
		}
	}
}

func (c *Client) Cancel(ctx context.Context, params CancelParams) (CancelResult, error) {
	message, err := c.call(ctx, MethodCancel, params, "")
	if err != nil {
		return CancelResult{}, err
	}
	var result CancelResult
	if err := json.Unmarshal(message.Result, &result); err != nil {
		return CancelResult{}, fmt.Errorf("decode cancel result: %w", err)
	}
	return result, nil
}

func (c *Client) call(ctx context.Context, method string, params any, attemptID string) (Message, error) {
	paramsJSON, err := json.Marshal(params)
	if err != nil {
		return Message{}, fmt.Errorf("encode %s params: %w", method, err)
	}
	id := c.next.Add(1)
	idJSON := json.RawMessage(strconv.FormatUint(id, 10))
	key := string(idJSON)
	pending := &pendingCall{
		method:    method,
		attemptID: attemptID,
		response:  make(chan Message, 1),
	}

	c.mu.Lock()
	if c.terminalErr != nil {
		terminalErr := c.terminalErr
		c.mu.Unlock()
		return Message{}, terminalErr
	}
	c.pending[key] = pending
	c.mu.Unlock()

	if err := c.codec.Write(Message{JSONRPC: "2.0", ID: idJSON, Method: method, Params: paramsJSON}); err != nil {
		c.removePending(key)
		return Message{}, err
	}

	select {
	case response := <-pending.response:
		if response.Error != nil {
			return Message{}, response.Error
		}
		if len(response.Result) == 0 {
			return Message{}, fmt.Errorf("%s response has no result", method)
		}
		return response, nil
	case <-ctx.Done():
		c.removePending(key)
		return Message{}, ctx.Err()
	case <-c.done:
		c.removePending(key)
		return Message{}, c.clientError()
	}
}

func (c *Client) readLoop() {
	for {
		message, err := c.codec.Read()
		if err != nil {
			c.fail(err)
			return
		}
		if len(message.ID) > 0 && message.Method == "" {
			if err := c.handleResponse(message); err != nil {
				c.fail(err)
				return
			}
			continue
		}
		if len(message.ID) == 0 && message.Method != "" {
			if err := c.handleNotification(message); err != nil {
				c.fail(err)
				return
			}
			continue
		}
		c.fail(errors.New("invalid JSON-RPC message shape"))
		return
	}
}

func (c *Client) handleResponse(message Message) error {
	key := string(message.ID)
	c.mu.Lock()
	pending, ok := c.pending[key]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("unexpected JSON-RPC response id %s", key)
	}
	delete(c.pending, key)
	if pending.method == MethodExecute && message.Error == nil {
		var ack ExecuteAck
		if err := json.Unmarshal(message.Result, &ack); err == nil && ack.Accepted {
			stream := c.attempts[pending.attemptID]
			if stream != nil {
				stream.accepted = true
			}
		}
	}
	c.mu.Unlock()
	pending.response <- message
	return nil
}

func (c *Client) handleNotification(message Message) error {
	switch message.Method {
	case NotificationEvent:
		var raw any
		if err := json.Unmarshal(message.Params, &raw); err != nil {
			return fmt.Errorf("decode event notification: %w", err)
		}
		if err := contracts.ValidateV1("job-event", raw); err != nil {
			return fmt.Errorf("invalid event notification: %w", err)
		}
		var event contracts.JobEvent
		if err := json.Unmarshal(message.Params, &event); err != nil {
			return fmt.Errorf("decode typed event notification: %w", err)
		}
		return c.routeEvent(event)
	case NotificationResult:
		var raw any
		if err := json.Unmarshal(message.Params, &raw); err != nil {
			return fmt.Errorf("decode result notification: %w", err)
		}
		if err := contracts.ValidateV1("job-result", raw); err != nil {
			return fmt.Errorf("invalid result notification: %w", err)
		}
		var result contracts.JobResult
		if err := json.Unmarshal(message.Params, &result); err != nil {
			return fmt.Errorf("decode typed result notification: %w", err)
		}
		return c.routeResult(result)
	default:
		return fmt.Errorf("unsupported worker notification %q", message.Method)
	}
}

func (c *Client) routeEvent(event contracts.JobEvent) error {
	c.mu.Lock()
	stream := c.attempts[event.AttemptID]
	if stream == nil {
		c.mu.Unlock()
		return fmt.Errorf("event for unknown attempt %q", event.AttemptID)
	}
	if !stream.accepted {
		c.mu.Unlock()
		return fmt.Errorf("event for attempt %q arrived before execute acknowledgement", event.AttemptID)
	}
	if event.JobID != stream.jobID {
		c.mu.Unlock()
		return fmt.Errorf("event job id %q does not match expected job id %q", event.JobID, stream.jobID)
	}
	if event.Sequence <= stream.lastSequence {
		c.mu.Unlock()
		return fmt.Errorf("event sequence %d is not greater than %d for attempt %q", event.Sequence, stream.lastSequence, event.AttemptID)
	}
	stream.lastSequence = event.Sequence
	events := stream.events
	c.mu.Unlock()
	events <- event
	return nil
}

func (c *Client) routeResult(result contracts.JobResult) error {
	c.mu.Lock()
	stream := c.attempts[result.AttemptID]
	if stream == nil {
		c.mu.Unlock()
		return fmt.Errorf("result for unknown attempt %q", result.AttemptID)
	}
	if !stream.accepted {
		c.mu.Unlock()
		return fmt.Errorf("result for attempt %q arrived before execute acknowledgement", result.AttemptID)
	}
	if result.JobID != stream.jobID {
		c.mu.Unlock()
		return fmt.Errorf("result job id %q does not match expected job id %q", result.JobID, stream.jobID)
	}
	results := stream.result
	c.mu.Unlock()
	select {
	case results <- result:
		return nil
	default:
		return fmt.Errorf("duplicate result for attempt %q", result.AttemptID)
	}
}

func (c *Client) removePending(key string) {
	c.mu.Lock()
	delete(c.pending, key)
	c.mu.Unlock()
}

func (c *Client) requireInitialized() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.initialized {
		return errors.New("worker client is not initialized")
	}
	return nil
}

func (c *Client) fail(err error) {
	c.failOnce.Do(func() {
		c.mu.Lock()
		c.terminalErr = err
		close(c.done)
		c.mu.Unlock()
	})
}

func (c *Client) clientError() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.terminalErr != nil {
		return c.terminalErr
	}
	return errors.New("worker client stopped")
}

func validateContract(name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var document any
	if err := json.Unmarshal(data, &document); err != nil {
		return err
	}
	return contracts.ValidateV1(name, document)
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
