package workers

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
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
	command.Env = append(os.Environ(), spec.Env...)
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
