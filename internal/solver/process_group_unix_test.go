//go:build darwin || linux

package solver

import (
	"context"
	"testing"
)

func TestSupervisorCloseTerminatesOnlyItsProcessGroup(t *testing.T) {
	config, fixture := newTestConfig(t, helperConfig{
		Mode: "ready", SpawnGrandchild: true,
	})
	instance, err := Start(
		context.Background(), config,
		StartRequest{Selected: true, AttemptID: "attempt-process-group"},
	)
	if err != nil {
		t.Fatalf("start process-group fixture: %v", err)
	}
	grandchildPID := waitForPID(t, fixture.grandchildPIDPath)
	if err := instance.Close(); err != nil {
		t.Fatalf("close process-group fixture: %v", err)
	}
	waitForProcessExit(t, grandchildPID)
}
