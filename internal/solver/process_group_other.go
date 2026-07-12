//go:build !darwin && !linux

package solver

import (
	"os"
	"os/exec"
)

func configureProcessGroup(_ *exec.Cmd) {}

func terminateOwnedProcessGroup(process *os.Process) error {
	if process == nil {
		return nil
	}
	return process.Signal(os.Interrupt)
}

func killOwnedProcessGroup(process *os.Process) error {
	if process == nil {
		return nil
	}
	return process.Kill()
}
