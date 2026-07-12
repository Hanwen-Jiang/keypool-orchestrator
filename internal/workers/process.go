package workers

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

type ProcessSpec struct {
	Command   string
	Arguments []string
	Directory string
	Env       []string
}

type Process interface {
	Stdin() io.WriteCloser
	Stdout() io.ReadCloser
	Stderr() io.ReadCloser
	Wait() error
	Kill() error
}

type ProcessFactory interface {
	Start(context.Context, ProcessSpec) (Process, error)
}

type OSProcessFactory struct{}

func (OSProcessFactory) Start(ctx context.Context, spec ProcessSpec) (Process, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if spec.Command == "" {
		return nil, fmt.Errorf("worker command is required")
	}
	command := exec.Command(spec.Command, spec.Arguments...)
	command.Dir = spec.Directory
	environment, err := mergeProcessEnvironment(os.Environ(), spec.Env)
	if err != nil {
		return nil, fmt.Errorf("prepare worker environment: %w", err)
	}
	command.Env = environment
	stdin, err := command.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("create worker stdin: %w", err)
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("create worker stdout: %w", err)
	}
	stderr, err := command.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("create worker stderr: %w", err)
	}
	if err := command.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = stderr.Close()
		return nil, fmt.Errorf("start worker process: %w", err)
	}
	return &osProcess{
		command: command,
		stdin:   stdin,
		stdout:  stdout,
		stderr:  stderr,
	}, nil
}

func mergeProcessEnvironment(inherited, overrides []string) ([]string, error) {
	overrideValues := make(map[string]string, len(overrides))
	overrideOrder := make([]string, 0, len(overrides))
	for _, entry := range overrides {
		name, err := processEnvironmentName(entry)
		if err != nil {
			return nil, err
		}
		if _, exists := overrideValues[name]; !exists {
			overrideOrder = append(overrideOrder, name)
		}
		overrideValues[name] = entry
	}

	result := make([]string, 0, len(inherited)+len(overrideOrder))
	seen := make(map[string]struct{}, len(inherited)+len(overrideOrder))
	for _, entry := range inherited {
		name, err := processEnvironmentName(entry)
		if err != nil {
			return nil, err
		}
		if _, overridden := overrideValues[name]; overridden {
			continue
		}
		if _, duplicate := seen[name]; duplicate {
			continue
		}
		seen[name] = struct{}{}
		result = append(result, entry)
	}
	for _, name := range overrideOrder {
		result = append(result, overrideValues[name])
	}
	return result, nil
}

func processEnvironmentName(entry string) (string, error) {
	if entry == "" || strings.IndexByte(entry, 0) >= 0 {
		return "", fmt.Errorf("worker environment entry is invalid")
	}
	name, _, found := strings.Cut(entry, "=")
	if !found || name == "" {
		return "", fmt.Errorf("worker environment entry is invalid")
	}
	return name, nil
}

type osProcess struct {
	command *exec.Cmd
	stdin   io.WriteCloser
	stdout  io.ReadCloser
	stderr  io.ReadCloser
}

func (process *osProcess) Stdin() io.WriteCloser { return process.stdin }
func (process *osProcess) Stdout() io.ReadCloser { return process.stdout }
func (process *osProcess) Stderr() io.ReadCloser { return process.stderr }
func (process *osProcess) Wait() error           { return process.command.Wait() }

func (process *osProcess) Kill() error {
	if process.command.Process == nil {
		return nil
	}
	err := process.command.Process.Kill()
	if err == nil || err == os.ErrProcessDone {
		return nil
	}
	return err
}
