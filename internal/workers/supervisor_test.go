package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Hanwen-Jiang/keypool-orchestrator/internal/contracts"
	"github.com/Hanwen-Jiang/keypool-orchestrator/internal/secrets"
)

func TestSupervisorRestartsOnlyBeforeExecuteAcceptance(t *testing.T) {
	resolvedValue := "fixture-supervisor-sensitive-value"
	t.Setenv("KEYPOOL_SUPERVISOR_VALUE", resolvedValue)
	reference, err := secrets.ParseReference("env://KEYPOOL_SUPERVISOR_VALUE")
	if err != nil {
		t.Fatalf("parse supervisor reference: %v", err)
	}
	factory := &scriptedProcessFactory{scripts: []workerScript{
		func(codec *Codec, stderr io.Writer) error {
			_, _ = io.WriteString(stderr, "before initialize "+resolvedValue)
			if _, err := codec.Read(); err != nil {
				return err
			}
			return errors.New("exit before initialize response")
		},
		func(codec *Codec, stderr io.Writer) error {
			_, _ = io.WriteString(stderr, "before accept "+resolvedValue)
			if err := scriptInitialize(codec, ProtocolV1); err != nil {
				return err
			}
			if _, err := codec.Read(); err != nil {
				return err
			}
			return errors.New("exit before execute acknowledgement")
		},
		func(codec *Codec, stderr io.Writer) error {
			_, _ = io.WriteString(stderr, "after accept "+resolvedValue)
			if err := scriptInitialize(codec, ProtocolV1); err != nil {
				return err
			}
			execute, err := codec.Read()
			if err != nil {
				return err
			}
			if err := codec.Write(Message{JSONRPC: "2.0", ID: execute.ID, Result: marshalScript(ExecuteAck{Accepted: true})}); err != nil {
				return err
			}
			event := fixtureEvent()
			event.Message = "worker saw " + resolvedValue
			if err := codec.Write(Message{JSONRPC: "2.0", Method: NotificationEvent, Params: marshalScript(event)}); err != nil {
				return err
			}
			return errors.New("exit after execute acceptance")
		},
	}}
	supervisor := NewSupervisor(SupervisorOptions{
		Factory:                factory,
		Resolver:               secrets.NewResolver(secrets.ResolverOptions{}),
		MaxPreAcceptRestarts:   5,
		InitializationTimeout:  time.Second,
		ProcessShutdownTimeout: 100 * time.Millisecond,
	})
	request := supervisorFixtureRequest(t)
	var events []contracts.JobEvent
	_, err = supervisor.Dispatch(context.Background(), DispatchInput{
		Mode:             "fixture",
		Process:          ProcessSpec{Command: "fixture-worker"},
		Request:          request,
		SecretReferences: map[string]secrets.Reference{"apiToken": reference},
	}, func(event contracts.JobEvent) {
		events = append(events, event)
	})
	if !errors.Is(err, ErrWorkerInterrupted) {
		t.Fatalf("dispatch error=%v want ErrWorkerInterrupted", err)
	}
	if factory.StartCount() != 3 {
		t.Fatalf("worker starts=%d want 3", factory.StartCount())
	}
	if strings.Contains(err.Error(), resolvedValue) || !strings.Contains(err.Error(), secrets.RedactedMarker) {
		t.Fatalf("stderr was not sanitized: %v", err)
	}
	if len(events) != 1 || strings.Contains(events[0].Message, resolvedValue) {
		t.Fatalf("events were not redacted: %#v", events)
	}
}

func TestSupervisorRegistersInMemoryRuntimeSecretsForDispatchRedaction(t *testing.T) {
	for _, fixture := range []struct {
		name  string
		value string
	}{
		{name: "github.broker.token", value: strings.Repeat("r", 43)},
		{name: "github.broker.challenge.token", value: strings.Repeat("r", 43)},
		{name: "github.proxy", value: strings.Join([]string{
			"socks5://fixture-user", ":", "fixture-pass@127.0.0.1:1080",
		}, "")},
	} {
		name := fixture.name
		t.Run(name, func(t *testing.T) {
			marker := []byte(fixture.value)
			supervisor := NewSupervisor(SupervisorOptions{})
			request, redactor, forget, err := supervisor.resolveDispatchSecrets(
				context.Background(),
				DispatchInput{
					Request:        supervisorFixtureRequest(t),
					RuntimeSecrets: map[string][]byte{name: marker},
				},
			)
			if err != nil {
				t.Fatalf("resolve dispatch runtime secret: %v", err)
			}
			if request.TransientSecrets[name] != string(marker) {
				t.Fatalf("runtime secret was not projected into the worker request")
			}
			if got := redactor.RedactString("failure " + string(marker)); strings.Contains(got, string(marker)) {
				t.Fatalf("runtime secret remained in supervisor redaction: %q", got)
			}
			forget()
			if len(request.TransientSecrets) != 0 {
				t.Fatalf("runtime transient request values were not forgotten")
			}
		})
	}
}

func TestSupervisorRejectsRuntimeSecretsOutsideBrokerCapability(t *testing.T) {
	name := strings.Join([]string{"github", "broker", "token"}, ".")
	for _, runtimeSecrets := range []map[string][]byte{
		{"arbitrary.runtime.value": []byte(strings.Repeat("r", 43))},
		{"github.broker.challenge.other": []byte(strings.Repeat("r", 43))},
		{"github.proxy": []byte("ftp://127.0.0.1/proxy")},
		{"github.proxy": []byte("http://127.0.0.1:8080\n")},
		{name: []byte(strings.Repeat("r", 42))},
		{name: []byte(strings.Repeat("r", 42) + "/")},
	} {
		_, _, _, err := NewSupervisor(SupervisorOptions{}).resolveDispatchSecrets(
			context.Background(),
			DispatchInput{Request: supervisorFixtureRequest(t), RuntimeSecrets: runtimeSecrets},
		)
		if err == nil {
			t.Fatalf("invalid runtime secret was accepted")
		}
	}
}

func TestSupervisorBoundsPreAcceptRestarts(t *testing.T) {
	factory := &scriptedProcessFactory{scripts: []workerScript{
		exitAfterReadingOneFrame,
		exitAfterReadingOneFrame,
		exitAfterReadingOneFrame,
	}}
	supervisor := NewSupervisor(SupervisorOptions{
		Factory:               factory,
		MaxPreAcceptRestarts:  2,
		InitializationTimeout: time.Second,
	})
	_, err := supervisor.Dispatch(context.Background(), DispatchInput{
		Mode:    "fixture",
		Process: ProcessSpec{Command: "fixture-worker"},
		Request: supervisorFixtureRequest(t),
	}, nil)
	if !errors.Is(err, ErrWorkerUnavailable) {
		t.Fatalf("bounded restart error=%v", err)
	}
	if factory.StartCount() != 3 {
		t.Fatalf("bounded worker starts=%d want 3", factory.StartCount())
	}
}

func TestSupervisorReturnsTerminalResultEvenWhenProcessThenExits(t *testing.T) {
	factory := &scriptedProcessFactory{scripts: []workerScript{
		func(codec *Codec, _ io.Writer) error {
			if err := scriptInitialize(codec, ProtocolV1); err != nil {
				return err
			}
			execute, err := codec.Read()
			if err != nil {
				return err
			}
			if err := codec.Write(Message{JSONRPC: "2.0", ID: execute.ID, Result: marshalScript(ExecuteAck{Accepted: true})}); err != nil {
				return err
			}
			if err := codec.Write(Message{JSONRPC: "2.0", Method: NotificationResult, Params: marshalScript(fixtureResult())}); err != nil {
				return err
			}
			return errors.New("fixture exit after terminal result")
		},
	}}
	supervisor := NewSupervisor(SupervisorOptions{Factory: factory, InitializationTimeout: time.Second})
	result, err := supervisor.Dispatch(context.Background(), DispatchInput{
		Mode:    "fixture",
		Process: ProcessSpec{Command: "fixture-worker"},
		Request: supervisorFixtureRequest(t),
	}, nil)
	if err != nil {
		t.Fatalf("dispatch terminal result: %v", err)
	}
	if result.Status != "succeeded" || factory.StartCount() != 1 {
		t.Fatalf("terminal result=%#v starts=%d", result, factory.StartCount())
	}
}

func TestSupervisorDeadlineCancelsWorker(t *testing.T) {
	factory := &scriptedProcessFactory{scripts: []workerScript{
		func(codec *Codec, _ io.Writer) error {
			if err := scriptInitialize(codec, ProtocolV1); err != nil {
				return err
			}
			execute, err := codec.Read()
			if err != nil {
				return err
			}
			if err := codec.Write(Message{JSONRPC: "2.0", ID: execute.ID, Result: marshalScript(ExecuteAck{Accepted: true})}); err != nil {
				return err
			}
			cancel, err := codec.Read()
			if err != nil {
				return err
			}
			if cancel.Method != MethodCancel {
				return fmt.Errorf("method=%s want cancel", cancel.Method)
			}
			if err := codec.Write(Message{JSONRPC: "2.0", ID: cancel.ID, Result: marshalScript(CancelResult{Accepted: true})}); err != nil {
				return err
			}
			result := fixtureResult()
			result.Status = "cancelled"
			result.Diagnostics.Summary = "fixture cancellation complete"
			return codec.Write(Message{JSONRPC: "2.0", Method: NotificationResult, Params: marshalScript(result)})
		},
	}}
	supervisor := NewSupervisor(SupervisorOptions{Factory: factory, InitializationTimeout: time.Second})
	request := supervisorFixtureRequest(t)
	// Leave enough time for initialization under the race detector; the worker
	// then waits for this request deadline to exercise accepted cancellation.
	request.Deadline = time.Now().Add(250 * time.Millisecond).UTC()
	result, err := supervisor.Dispatch(context.Background(), DispatchInput{
		Mode:    "fixture",
		Process: ProcessSpec{Command: "fixture-worker"},
		Request: request,
	}, nil)
	if err != nil {
		t.Fatalf("dispatch deadline cancellation: %v", err)
	}
	if result.Status != "cancelled" {
		t.Fatalf("cancelled result=%#v", result)
	}
}

func TestSupervisorRejectsProtocolBeforeExecuteAndUnsafeArtifacts(t *testing.T) {
	t.Run("protocol", func(t *testing.T) {
		executeCount := 0
		factory := &scriptedProcessFactory{scripts: []workerScript{
			func(codec *Codec, _ io.Writer) error {
				request, err := codec.Read()
				if err != nil {
					return err
				}
				result := InitializeResult{ProtocolVersion: "keypool.worker/v2", Manifest: fixtureManifest()}
				result.Manifest.ProtocolVersions = []string{"keypool.worker/v2"}
				if err := codec.Write(Message{JSONRPC: "2.0", ID: request.ID, Result: marshalScript(result)}); err != nil {
					return err
				}
				if _, err := codec.Read(); err == nil {
					executeCount++
				}
				return nil
			},
		}}
		supervisor := NewSupervisor(SupervisorOptions{Factory: factory, InitializationTimeout: time.Second})
		_, err := supervisor.Dispatch(context.Background(), DispatchInput{
			Mode:    "fixture",
			Process: ProcessSpec{Command: "fixture-worker"},
			Request: supervisorFixtureRequest(t),
		}, nil)
		if err == nil || executeCount != 0 {
			t.Fatalf("protocol dispatch error=%v executeCount=%d", err, executeCount)
		}
	})

	t.Run("artifact traversal", func(t *testing.T) {
		factory := &scriptedProcessFactory{scripts: []workerScript{
			func(codec *Codec, _ io.Writer) error {
				if err := scriptInitialize(codec, ProtocolV1); err != nil {
					return err
				}
				execute, err := codec.Read()
				if err != nil {
					return err
				}
				if err := codec.Write(Message{JSONRPC: "2.0", ID: execute.ID, Result: marshalScript(ExecuteAck{Accepted: true})}); err != nil {
					return err
				}
				event := fixtureEvent()
				event.Artifacts = []contracts.ArtifactRef{{
					Path:   "safe/../../escape.txt",
					Kind:   "fixture",
					SHA256: strings.Repeat("a", 64),
				}}
				if err := codec.Write(Message{JSONRPC: "2.0", Method: NotificationEvent, Params: marshalScript(event)}); err != nil {
					return err
				}
				return codec.Write(Message{JSONRPC: "2.0", Method: NotificationResult, Params: marshalScript(fixtureResult())})
			},
		}}
		supervisor := NewSupervisor(SupervisorOptions{Factory: factory, InitializationTimeout: time.Second})
		_, err := supervisor.Dispatch(context.Background(), DispatchInput{
			Mode:    "fixture",
			Process: ProcessSpec{Command: "fixture-worker"},
			Request: supervisorFixtureRequest(t),
		}, nil)
		if !errors.Is(err, ErrArtifactPath) {
			t.Fatalf("artifact traversal error=%v", err)
		}
	})
}

func TestSupervisorRedactsTerminalResultFields(t *testing.T) {
	resolvedValue := "fixture-terminal-sensitive-value"
	t.Setenv("KEYPOOL_TERMINAL_VALUE", resolvedValue)
	reference, err := secrets.ParseReference("env://KEYPOOL_TERMINAL_VALUE")
	if err != nil {
		t.Fatalf("parse terminal reference: %v", err)
	}
	factory := &scriptedProcessFactory{scripts: []workerScript{
		func(codec *Codec, _ io.Writer) error {
			if err := scriptInitialize(codec, ProtocolV1); err != nil {
				return err
			}
			execute, err := codec.Read()
			if err != nil {
				return err
			}
			if err := codec.Write(Message{JSONRPC: "2.0", ID: execute.ID, Result: marshalScript(ExecuteAck{Accepted: true})}); err != nil {
				return err
			}
			result := fixtureResult()
			result.Diagnostics.Summary = "diagnostic " + resolvedValue
			result.Diagnostics.Fields = map[string]any{"detail": resolvedValue}
			result.Outputs = []map[string]any{{"detail": resolvedValue}}
			return codec.Write(Message{JSONRPC: "2.0", Method: NotificationResult, Params: marshalScript(result)})
		},
	}}
	supervisor := NewSupervisor(SupervisorOptions{
		Factory:  factory,
		Resolver: secrets.NewResolver(secrets.ResolverOptions{}),
	})
	result, err := supervisor.Dispatch(context.Background(), DispatchInput{
		Mode:             "fixture",
		Process:          ProcessSpec{Command: "fixture-worker"},
		Request:          supervisorFixtureRequest(t),
		SecretReferences: map[string]secrets.Reference{"apiToken": reference},
	}, nil)
	if err != nil {
		t.Fatalf("dispatch redacted terminal result: %v", err)
	}
	serialized, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("marshal redacted result: %v", err)
	}
	if strings.Contains(string(serialized), resolvedValue) || !strings.Contains(string(serialized), secrets.RedactedMarker) {
		t.Fatalf("terminal result was not redacted: %s", serialized)
	}
}

func TestSupervisorRequiresExplicitMatchingModeBeforeStartingWorker(t *testing.T) {
	factory := &scriptedProcessFactory{}
	supervisor := NewSupervisor(SupervisorOptions{Factory: factory})
	request := supervisorFixtureRequest(t)

	_, err := supervisor.Dispatch(context.Background(), DispatchInput{
		Process: ProcessSpec{Command: "fixture-worker"},
		Request: request,
	}, nil)
	if !errors.Is(err, ErrUnsupportedCapability) {
		t.Fatalf("missing dispatch mode error=%v want ErrUnsupportedCapability", err)
	}
	if factory.StartCount() != 0 {
		t.Fatalf("worker starts=%d want 0", factory.StartCount())
	}

	request.Config["mode"] = "live"
	_, err = supervisor.Dispatch(context.Background(), DispatchInput{
		Mode:    "fixture",
		Process: ProcessSpec{Command: "fixture-worker"},
		Request: request,
	}, nil)
	if !errors.Is(err, ErrUnsupportedCapability) {
		t.Fatalf("mismatched request mode error=%v want ErrUnsupportedCapability", err)
	}
	if factory.StartCount() != 0 {
		t.Fatalf("worker starts=%d want 0", factory.StartCount())
	}
}

func TestSupervisorRejectsUnadvertisedCapabilityModeBeforeExecute(t *testing.T) {
	testCases := []struct {
		name     string
		mode     string
		manifest func() contracts.WorkerManifest
	}{
		{
			name: "schema without capability",
			mode: "fixture",
			manifest: func() contracts.WorkerManifest {
				manifest := fixtureManifest()
				manifest.Capabilities = []contracts.WorkerCapability{{
					Name: "other.task", Version: "v1", Modes: []string{"fixture"},
				}}
				return manifest
			},
		},
		{
			name:     "mode not advertised",
			mode:     "live",
			manifest: fixtureManifest,
		},
		{
			name: "duplicate capability",
			mode: "fixture",
			manifest: func() contracts.WorkerManifest {
				manifest := fixtureManifest()
				manifest.Capabilities = append(manifest.Capabilities, contracts.WorkerCapability{
					Name: "hello.echo", Version: "v2", Modes: []string{"fixture"},
				})
				return manifest
			},
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			executeCount := 0
			factory := &scriptedProcessFactory{scripts: []workerScript{
				func(codec *Codec, _ io.Writer) error {
					initialize, err := codec.Read()
					if err != nil {
						return err
					}
					if err := codec.Write(Message{
						JSONRPC: "2.0",
						ID:      initialize.ID,
						Result: marshalScript(InitializeResult{
							ProtocolVersion: ProtocolV1,
							Manifest:        testCase.manifest(),
						}),
					}); err != nil {
						return err
					}
					if _, err := codec.Read(); err == nil {
						executeCount++
					}
					return nil
				},
			}}
			supervisor := NewSupervisor(SupervisorOptions{
				Factory:              factory,
				MaxPreAcceptRestarts: 3,
			})
			request := supervisorFixtureRequest(t)
			request.Config["mode"] = testCase.mode
			_, err := supervisor.Dispatch(context.Background(), DispatchInput{
				Mode:    testCase.mode,
				Process: ProcessSpec{Command: "fixture-worker"},
				Request: request,
			}, nil)
			if !errors.Is(err, ErrUnsupportedCapability) {
				t.Fatalf("dispatch error=%v want ErrUnsupportedCapability", err)
			}
			if executeCount != 0 || factory.StartCount() != 1 {
				t.Fatalf("executeCount=%d starts=%d want 0,1", executeCount, factory.StartCount())
			}
		})
	}
}

func TestSupervisorDispatchesAdvertisedCapabilityMode(t *testing.T) {
	factory := &scriptedProcessFactory{scripts: []workerScript{
		func(codec *Codec, _ io.Writer) error {
			if err := scriptInitialize(codec, ProtocolV1); err != nil {
				return err
			}
			execute, err := codec.Read()
			if err != nil {
				return err
			}
			var request contracts.JobRequest
			if err := json.Unmarshal(execute.Params, &request); err != nil {
				return err
			}
			if request.Config["mode"] != "fixture" {
				return fmt.Errorf("execute config mode=%v want fixture", request.Config["mode"])
			}
			if err := codec.Write(Message{
				JSONRPC: "2.0", ID: execute.ID,
				Result: marshalScript(ExecuteAck{Accepted: true}),
			}); err != nil {
				return err
			}
			return codec.Write(Message{
				JSONRPC: "2.0", Method: NotificationResult,
				Params: marshalScript(fixtureResult()),
			})
		},
	}}
	supervisor := NewSupervisor(SupervisorOptions{Factory: factory})
	request := supervisorFixtureRequest(t)
	request.Config["mode"] = "fixture"
	result, err := supervisor.Dispatch(context.Background(), DispatchInput{
		Mode:    "fixture",
		Process: ProcessSpec{Command: "fixture-worker"},
		Request: request,
	}, nil)
	if err != nil {
		t.Fatalf("dispatch supported mode: %v", err)
	}
	if result.Status != "succeeded" || factory.StartCount() != 1 {
		t.Fatalf("result=%#v starts=%d", result, factory.StartCount())
	}
}

func TestSupervisorProbesWorkerHealthAndClosesProcess(t *testing.T) {
	workerStopped := make(chan struct{})
	factory := &scriptedProcessFactory{scripts: []workerScript{
		func(codec *Codec, _ io.Writer) error {
			if err := scriptInitialize(codec, ProtocolV1); err != nil {
				return err
			}
			health, err := codec.Read()
			if err != nil {
				return err
			}
			if health.Method != MethodHealth {
				return fmt.Errorf("method=%s want health", health.Method)
			}
			if err := codec.Write(Message{
				JSONRPC: "2.0",
				ID:      health.ID,
				Result: marshalScript(HealthResult{
					Status:    "healthy",
					CheckedAt: time.Now().UTC(),
				}),
			}); err != nil {
				return err
			}
			if _, err := codec.Read(); err == nil {
				return errors.New("worker stdin remained open after health probe")
			}
			close(workerStopped)
			return nil
		},
	}}
	supervisor := NewSupervisor(SupervisorOptions{
		Factory:                factory,
		InitializationTimeout:  time.Second,
		ProcessShutdownTimeout: 100 * time.Millisecond,
	})

	health, err := supervisor.Probe(context.Background(), ProcessSpec{Command: "fixture-worker"})
	if err != nil {
		t.Fatalf("probe worker health: %v", err)
	}
	if health.Status != "healthy" || health.CheckedAt.IsZero() {
		t.Fatalf("worker health=%#v", health)
	}
	select {
	case <-workerStopped:
	case <-time.After(time.Second):
		t.Fatal("health probe did not close and reap worker")
	}
}

func TestSupervisorBoundsWorkerHealthProbe(t *testing.T) {
	factory := &scriptedProcessFactory{scripts: []workerScript{
		func(codec *Codec, _ io.Writer) error {
			if err := scriptInitialize(codec, ProtocolV1); err != nil {
				return err
			}
			request, err := codec.Read()
			if err != nil {
				return err
			}
			if request.Method != MethodHealth {
				return fmt.Errorf("method=%s want health", request.Method)
			}
			_, err = codec.Read()
			return err
		},
	}}
	supervisor := NewSupervisor(SupervisorOptions{
		Factory:                factory,
		InitializationTimeout:  20 * time.Millisecond,
		ProcessShutdownTimeout: 100 * time.Millisecond,
	})

	started := time.Now()
	_, err := supervisor.Probe(context.Background(), ProcessSpec{Command: "fixture-worker"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("health probe error=%v want deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("health probe exceeded bound: %s", elapsed)
	}
}

func supervisorFixtureRequest(t *testing.T) contracts.JobRequest {
	t.Helper()
	request := fixtureJobRequest()
	request.Config["mode"] = "fixture"
	request.RunDirectory = t.TempDir()
	request.Deadline = time.Now().Add(time.Second).UTC()
	return request
}

func scriptInitialize(codec *Codec, protocol string) error {
	request, err := codec.Read()
	if err != nil {
		return err
	}
	if request.Method != MethodInitialize {
		return fmt.Errorf("method=%s want initialize", request.Method)
	}
	manifest := fixtureManifest()
	manifest.ProtocolVersions = []string{protocol}
	return codec.Write(Message{
		JSONRPC: "2.0",
		ID:      request.ID,
		Result: marshalScript(InitializeResult{
			ProtocolVersion: protocol,
			Manifest:        manifest,
		}),
	})
}

func exitAfterReadingOneFrame(codec *Codec, _ io.Writer) error {
	if _, err := codec.Read(); err != nil {
		return err
	}
	return errors.New("fixture pre-accept exit")
}

func marshalScript(value any) json.RawMessage {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return encoded
}

type workerScript func(*Codec, io.Writer) error

type scriptedProcessFactory struct {
	mutex   sync.Mutex
	scripts []workerScript
	starts  int
}

func (factory *scriptedProcessFactory) Start(_ context.Context, _ ProcessSpec) (Process, error) {
	factory.mutex.Lock()
	index := factory.starts
	factory.starts++
	if index >= len(factory.scripts) {
		factory.mutex.Unlock()
		return nil, errors.New("no scripted worker remains")
	}
	script := factory.scripts[index]
	factory.mutex.Unlock()
	return newScriptedProcess(script), nil
}

func (factory *scriptedProcessFactory) StartCount() int {
	factory.mutex.Lock()
	defer factory.mutex.Unlock()
	return factory.starts
}

type scriptedProcess struct {
	stdin       *io.PipeWriter
	stdout      *io.PipeReader
	stderr      *io.PipeReader
	workerInput *io.PipeReader
	workerOut   *io.PipeWriter
	workerErr   *io.PipeWriter
	done        chan error
	killOnce    sync.Once
}

func newScriptedProcess(script workerScript) *scriptedProcess {
	workerInput, controllerInput := io.Pipe()
	controllerOutput, workerOutput := io.Pipe()
	controllerError, workerError := io.Pipe()
	process := &scriptedProcess{
		stdin:       controllerInput,
		stdout:      controllerOutput,
		stderr:      controllerError,
		workerInput: workerInput,
		workerOut:   workerOutput,
		workerErr:   workerError,
		done:        make(chan error, 1),
	}
	go func() {
		err := script(NewCodec(workerInput, workerOutput), workerError)
		_ = workerInput.Close()
		_ = workerOutput.Close()
		_ = workerError.Close()
		process.done <- err
		close(process.done)
	}()
	return process
}

func (process *scriptedProcess) Stdin() io.WriteCloser { return process.stdin }
func (process *scriptedProcess) Stdout() io.ReadCloser { return process.stdout }
func (process *scriptedProcess) Stderr() io.ReadCloser { return process.stderr }
func (process *scriptedProcess) Wait() error           { return <-process.done }
func (process *scriptedProcess) Kill() error {
	process.killOnce.Do(func() {
		_ = process.stdin.Close()
		_ = process.stdout.Close()
		_ = process.stderr.Close()
		_ = process.workerInput.Close()
		_ = process.workerOut.Close()
		_ = process.workerErr.Close()
	})
	return nil
}
