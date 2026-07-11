package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

type Policy string

const (
	PolicyManual       Policy = "manual"
	PolicyRandomWindow Policy = "random-window"
	PolicyDynamic      Policy = "dynamic"
	PolicyPoolDemand   Policy = "pool-demand"
)

type DecisionKind string

const (
	DecisionScheduled           DecisionKind = "scheduled"
	DecisionWaiting             DecisionKind = "waiting"
	DecisionDeferredQuietHours  DecisionKind = "deferred_quiet_hours"
	DecisionDeferredConcurrency DecisionKind = "deferred_concurrency"
	DecisionTriggered           DecisionKind = "triggered"
	DecisionIdleInventory       DecisionKind = "idle_inventory"
	DecisionDisabled            DecisionKind = "disabled"
)

var ErrScheduleConflict = errors.New("schedule state conflict")

type ScheduleDefinition struct {
	ID                string
	ProfileRevisionID string
	TargetID          string
	Protocol          string
	JobType           string
	Policy            Policy
	Config            any
}

type Schedule struct {
	ID                string
	ProfileRevisionID string
	TargetID          string
	Protocol          string
	JobType           string
	Policy            Policy
	ConfigJSON        string
	StateJSON         string
	Enabled           bool
	NextRunAt         string
	LastRunAt         string
	DecisionSequence  int
	CreatedAt         string
	UpdatedAt         string
}

type Observation struct {
	ActiveRuns      int
	UsableInventory *int
}

type Decision struct {
	Kind             DecisionKind
	ScheduleID       string
	ScheduledFor     time.Time
	NextRunAt        time.Time
	TriggerCount     int
	TriggerKey       string
	TriggeredJobs    []string
	DepletionPerHour float64
	EffectiveTarget  int
	Need             int
}

type TriggerRequest struct {
	ProfileRevisionID string
	TargetID          string
	Protocol          string
	JobType           string
	TriggerKey        string
	Source            string
	Overrides         map[string]any
}

type TriggerResult struct {
	JobID    string
	Existing bool
}

type Triggerer interface {
	Trigger(context.Context, TriggerRequest) (TriggerResult, error)
}

func validateDefinition(definition ScheduleDefinition) error {
	if blank(definition.ID) ||
		blank(definition.ProfileRevisionID) ||
		blank(definition.TargetID) ||
		blank(definition.JobType) {
		return fmt.Errorf("schedule identity fields are required without surrounding whitespace")
	}
	if definition.Protocol != "gh-session" && definition.Protocol != "mail-register" {
		return fmt.Errorf("unsupported schedule protocol %q", definition.Protocol)
	}
	switch definition.Policy {
	case PolicyManual, PolicyRandomWindow, PolicyDynamic, PolicyPoolDemand:
	default:
		return fmt.Errorf("unsupported schedule policy %q", definition.Policy)
	}
	if definition.Config == nil {
		return fmt.Errorf("schedule policy config is required")
	}
	return nil
}

func blank(value string) bool {
	return value == "" || strings.TrimSpace(value) != value
}
