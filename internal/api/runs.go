package api

import (
	"database/sql"
	"errors"
	"net/http"
	"strings"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type createRunRequest struct {
	ProfileRevisionID string         `json:"profileRevisionId"`
	Protocol          string         `json:"protocol"`
	JobType           string         `json:"jobType"`
	TargetID          string         `json:"targetId"`
	Config            map[string]any `json:"config"`
}

type runResponse struct {
	ID                string         `json:"id"`
	State             workflow.State `json:"state"`
	Protocol          string         `json:"protocol"`
	JobType           string         `json:"jobType"`
	ProfileRevisionID string         `json:"profileRevisionId"`
	CreatedAt         string         `json:"createdAt"`
	UpdatedAt         string         `json:"updatedAt"`
}

func (server *Server) handleCreateRun(writer http.ResponseWriter, request *http.Request) {
	idempotencyKey := request.Header.Get("Idempotency-Key")
	if idempotencyKey == "" || strings.TrimSpace(idempotencyKey) != idempotencyKey || len(idempotencyKey) > 256 {
		writeError(writer, http.StatusBadRequest, "idempotency_key_required")
		return
	}
	var input createRunRequest
	if err := server.decodeJSON(writer, request, &input); err != nil {
		var maxBytesError *http.MaxBytesError
		if errors.As(err, &maxBytesError) {
			writeError(writer, http.StatusRequestEntityTooLarge, "request_too_large")
		} else {
			writeError(writer, http.StatusBadRequest, "invalid_request")
		}
		return
	}
	if input.ProfileRevisionID == "" || input.JobType == "" || input.TargetID == "" {
		writeError(writer, http.StatusBadRequest, "missing_required_field")
		return
	}
	config := input.Config
	if config == nil {
		config = map[string]any{}
	}
	triggered, err := server.triggers.Trigger(request.Context(), scheduler.TriggerRequest{
		ProfileRevisionID: input.ProfileRevisionID,
		TargetID:          input.TargetID,
		Protocol:          input.Protocol,
		TriggerKey:        idempotencyKey,
		JobType:           input.JobType,
		Source:            "dynamic-api",
		Overrides:         config,
	})
	if err != nil {
		writeError(writer, http.StatusBadRequest, "run_not_created")
		return
	}
	job, err := server.jobs.GetJob(request.Context(), triggered.JobID)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, "run_lookup_failed")
		return
	}
	status := http.StatusAccepted
	if triggered.Existing {
		status = http.StatusOK
	}
	writeJSON(writer, status, projectRun(job))
}

func (server *Server) handleGetRun(writer http.ResponseWriter, request *http.Request) {
	job, err := server.jobs.GetJob(request.Context(), request.PathValue("id"))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(writer, http.StatusNotFound, "run_not_found")
		} else {
			writeError(writer, http.StatusInternalServerError, "run_lookup_failed")
		}
		return
	}
	writeJSON(writer, http.StatusOK, projectRun(job))
}

func (server *Server) handleResumeRun(writer http.ResponseWriter, request *http.Request) {
	job, err := server.jobs.GetJob(request.Context(), request.PathValue("id"))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(writer, http.StatusNotFound, "run_not_found")
		} else {
			writeError(writer, http.StatusInternalServerError, "run_lookup_failed")
		}
		return
	}
	if job.State.Terminal() {
		writeError(writer, http.StatusConflict, "run_is_terminal")
		return
	}
	if job.CheckpointJSON != "" {
		envelope, _, decodeErr := jobs.DecodeCheckpointEnvelopeCompatible(job.CheckpointJSON)
		if decodeErr != nil {
			writeError(writer, http.StatusConflict, "run_checkpoint_invalid")
			return
		}
		switch envelope.Kind {
		case jobs.CheckpointKindWizardStaleOption:
			if _, err := wizard.DecodeCheckpointPayload(envelope.Payload); err != nil {
				writeError(writer, http.StatusConflict, "run_checkpoint_invalid")
				return
			}
			writeError(writer, http.StatusConflict, "run_requires_interactive_repair")
		case jobs.CheckpointKindWorkerManualRequired:
			if _, err := jobs.DecodeWorkerManualCheckpoint(envelope); err != nil {
				writeError(writer, http.StatusConflict, "run_checkpoint_invalid")
				return
			}
			writeError(writer, http.StatusConflict, "run_requires_manual_action")
		default:
			writeError(writer, http.StatusConflict, "run_checkpoint_invalid")
		}
		return
	}
	if job.State != workflow.StatePaused {
		writeJSON(writer, http.StatusOK, projectRun(job))
		return
	}
	attempt, err := server.jobs.LatestAttempt(request.Context(), job.ID)
	if err != nil {
		writeError(writer, http.StatusConflict, "run_has_no_attempt")
		return
	}
	job, _, err = server.jobs.Transition(request.Context(), jobs.TransitionInput{
		JobID:     job.ID,
		AttemptID: attempt.ID,
		Expected:  workflow.StatePaused,
		Target:    workflow.StatePreflight,
		Stage:     "api.resume",
		Severity:  jobs.EventSeverityInfo,
		Message:   "run resumed through authenticated API",
		Payload:   map[string]any{},
	})
	if err != nil {
		writeError(writer, http.StatusConflict, "run_not_resumed")
		return
	}
	writeJSON(writer, http.StatusAccepted, projectRun(job))
}

func projectRun(job jobs.Job) runResponse {
	return runResponse{
		ID:                job.ID,
		State:             job.State,
		Protocol:          job.Protocol,
		JobType:           job.JobType,
		ProfileRevisionID: job.ProfileRevisionID,
		CreatedAt:         job.CreatedAt,
		UpdatedAt:         job.UpdatedAt,
	}
}
