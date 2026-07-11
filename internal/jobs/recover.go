package jobs

import (
	"context"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func (service *Service) Recover(ctx context.Context) (RecoverySummary, error) {
	now := service.now().UTC().Format(time.RFC3339Nano)
	var summary RecoverySummary
	err := database.WithTx(ctx, service.repository.database, func(transaction database.Tx) error {
		interrupted, err := transaction.ExecContext(ctx, `
			UPDATE attempts
			SET state = 'interrupted',
			    error_json = '{"reason":"controller_restart"}',
			    finished_at = ?
			WHERE state IN ('pending', 'running')
			  AND EXISTS (
			      SELECT 1
			      FROM jobs
			      WHERE jobs.id = attempts.job_id
			        AND jobs.state NOT IN ('succeeded', 'failed', 'cancelled')
			  )`,
			now,
		)
		if err != nil {
			return fmt.Errorf("mark interrupted attempts: %w", err)
		}
		summary.InterruptedAttempts, err = interrupted.RowsAffected()
		if err != nil {
			return fmt.Errorf("count interrupted attempts: %w", err)
		}

		released, err := transaction.ExecContext(ctx, `
			UPDATE resource_leases
			SET released_at = ?, release_reason = 'controller_restart', updated_at = ?
			WHERE released_at IS NULL
			  AND owner_attempt_id IN (
			      SELECT id
			      FROM attempts
			      WHERE state = 'interrupted' AND finished_at = ?
			  )`,
			now,
			now,
			now,
		)
		if err != nil {
			return fmt.Errorf("release interrupted attempt leases: %w", err)
		}
		summary.ReleasedLeases, err = released.RowsAffected()
		if err != nil {
			return fmt.Errorf("count released recovery leases: %w", err)
		}

		rows, err := transaction.QueryContext(ctx, `
			SELECT jobs.id, attempts.id
			FROM jobs
			JOIN attempts ON attempts.job_id = jobs.id
			WHERE jobs.state = 'running'
			  AND attempts.attempt_number = (
			      SELECT MAX(latest.attempt_number)
			      FROM attempts AS latest
			      WHERE latest.job_id = jobs.id
			  )
			ORDER BY jobs.id`)
		if err != nil {
			return fmt.Errorf("list running jobs for recovery: %w", err)
		}
		type resetCandidate struct {
			jobID     string
			attemptID string
		}
		var candidates []resetCandidate
		for rows.Next() {
			var candidate resetCandidate
			if err := rows.Scan(&candidate.jobID, &candidate.attemptID); err != nil {
				_ = rows.Close()
				return fmt.Errorf("scan recovery candidate: %w", err)
			}
			candidates = append(candidates, candidate)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("iterate recovery candidates: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("close recovery candidates: %w", err)
		}

		for _, candidate := range candidates {
			var sequence int
			if err := transaction.QueryRowContext(ctx,
				"SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE attempt_id = ?",
				candidate.attemptID,
			).Scan(&sequence); err != nil {
				return fmt.Errorf("derive recovery event sequence: %w", err)
			}
			updated, err := transaction.ExecContext(ctx, `
				UPDATE jobs
				SET state = ?, updated_at = ?
				WHERE id = ? AND state = ?`,
				workflow.StateWaitingResource,
				now,
				candidate.jobID,
				workflow.StateRunning,
			)
			if err != nil {
				return fmt.Errorf("reset running job %q: %w", candidate.jobID, err)
			}
			count, err := updated.RowsAffected()
			if err != nil {
				return fmt.Errorf("count reset job %q: %w", candidate.jobID, err)
			}
			if count == 0 {
				continue
			}
			if _, err := transaction.ExecContext(ctx, `
				INSERT INTO events
					(job_id, attempt_id, sequence, stage, timestamp, severity, message, payload_json)
				VALUES (?, ?, ?, 'recovery.waiting_resource', ?, 'warn', ?, ?)`,
				candidate.jobID,
				candidate.attemptID,
				sequence,
				now,
				"controller restart interrupted active work",
				`{"reason":"controller_restart"}`,
			); err != nil {
				return fmt.Errorf("insert recovery event for job %q: %w", candidate.jobID, err)
			}
			summary.ResetJobs++
		}
		return nil
	})
	if err != nil {
		return RecoverySummary{}, err
	}
	return summary, nil
}
