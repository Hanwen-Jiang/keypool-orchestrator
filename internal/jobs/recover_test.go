package jobs

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

func TestRecoverInterruptsActiveAttemptsAndResumesAtSafeBoundaries(t *testing.T) {
	service, databaseHandle, clock := openJobsTestService(t)
	now := jobsTestTime.Format(time.RFC3339Nano)
	fixtures := []struct {
		jobID        string
		jobState     string
		attemptState string
	}{
		{jobID: "job-running", jobState: "running", attemptState: "running"},
		{jobID: "job-normalizing", jobState: "normalizing", attemptState: "running"},
		{jobID: "job-delivery", jobState: "delivery_pending", attemptState: "succeeded"},
		{jobID: "job-paused", jobState: "paused", attemptState: "paused"},
		{jobID: "job-succeeded", jobState: "succeeded", attemptState: "succeeded"},
	}
	for index, fixture := range fixtures {
		mustExec(t, databaseHandle, `
			INSERT INTO jobs
				(id, idempotency_key, protocol, job_type, profile_revision_id, state,
				 resolved_config_json, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			fixture.jobID,
			fixtureHash(index+500),
			"mail-register",
			"acquire",
			"profile-revision-fixture",
			fixture.jobState,
			`{}`,
			now,
			now,
		)
		mustExec(t, databaseHandle, `
			INSERT INTO attempts(id, job_id, attempt_number, state, created_at, started_at, finished_at)
			VALUES (?, ?, 1, ?, ?, ?, ?)`,
			"attempt-"+fixture.jobID,
			fixture.jobID,
			fixture.attemptState,
			now,
			now,
			finishedAtForState(fixture.attemptState, now),
		)
	}
	mustExec(t, databaseHandle, `
		INSERT INTO events(job_id, attempt_id, sequence, stage, timestamp, severity, message, payload_json)
		VALUES (?, ?, 1, ?, ?, 'info', ?, ?)`,
		"job-normalizing",
		"attempt-job-normalizing",
		"credential.acquired",
		now,
		"fixture acquisition completed",
		`{"outputHash":"fixture-output-hash"}`,
	)
	mustExec(t, databaseHandle, `
		INSERT INTO resource_leases
			(id, resource_type, resource_id, owner_job_id, owner_attempt_id,
			 expires_at, metadata_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		"lease-running",
		"mailbox",
		"mailbox-fixture",
		"job-running",
		"attempt-job-running",
		jobsTestTime.Add(time.Minute).Format(time.RFC3339Nano),
		`{}`,
		now,
	)

	clock.Advance(30 * time.Second)
	summary, err := service.Recover(context.Background())
	if err != nil {
		t.Fatalf("recover jobs: %v", err)
	}
	if summary.InterruptedAttempts != 2 || summary.ReleasedLeases != 1 || summary.ResetJobs != 1 {
		t.Fatalf("recovery summary=%#v", summary)
	}
	assertStoredJobState(t, databaseHandle, "job-running", "waiting_resource")
	assertStoredJobState(t, databaseHandle, "job-normalizing", "normalizing")
	assertStoredJobState(t, databaseHandle, "job-delivery", "delivery_pending")
	assertStoredJobState(t, databaseHandle, "job-paused", "paused")
	assertStoredJobState(t, databaseHandle, "job-succeeded", "succeeded")

	for _, attemptID := range []string{"attempt-job-running", "attempt-job-normalizing"} {
		var state, finishedAt string
		if err := databaseHandle.QueryRow("SELECT state, finished_at FROM attempts WHERE id = ?", attemptID).Scan(&state, &finishedAt); err != nil {
			t.Fatalf("query recovered attempt %s: %v", attemptID, err)
		}
		if state != "interrupted" || finishedAt == "" {
			t.Fatalf("recovered attempt %s state=%s finished=%s", attemptID, state, finishedAt)
		}
	}
	var releaseReason string
	if err := databaseHandle.QueryRow("SELECT release_reason FROM resource_leases WHERE id = 'lease-running'").Scan(&releaseReason); err != nil {
		t.Fatalf("query recovered lease: %v", err)
	}
	if releaseReason != "controller_restart" {
		t.Fatalf("release reason=%q", releaseReason)
	}
	var acquiredEventCount int
	if err := databaseHandle.QueryRow(`
		SELECT COUNT(*) FROM events
		WHERE job_id = 'job-normalizing' AND payload_json LIKE '%fixture-output-hash%'`,
	).Scan(&acquiredEventCount); err != nil {
		t.Fatalf("query retained event: %v", err)
	}
	if acquiredEventCount != 1 {
		t.Fatalf("retained acquired events=%d want 1", acquiredEventCount)
	}
	var recoveryEventCount int
	if err := databaseHandle.QueryRow(`
		SELECT COUNT(*) FROM events
		WHERE job_id = 'job-running' AND stage = 'recovery.waiting_resource'`,
	).Scan(&recoveryEventCount); err != nil {
		t.Fatalf("query recovery event: %v", err)
	}
	if recoveryEventCount != 1 {
		t.Fatalf("recovery events=%d want 1", recoveryEventCount)
	}

	repeated, err := service.Recover(context.Background())
	if err != nil {
		t.Fatalf("repeat recovery: %v", err)
	}
	if repeated != (RecoverySummary{}) {
		t.Fatalf("repeat recovery summary=%#v", repeated)
	}
}

func finishedAtForState(state, now string) any {
	if state == "succeeded" || state == "failed" || state == "cancelled" || state == "interrupted" {
		return now
	}
	return nil
}

func assertStoredJobState(t *testing.T, databaseHandle interface {
	QueryRow(string, ...any) *sql.Row
}, jobID, want string) {
	t.Helper()
	var state string
	if err := databaseHandle.QueryRow("SELECT state FROM jobs WHERE id = ?", jobID).Scan(&state); err != nil {
		t.Fatalf("query job %s state: %v", jobID, err)
	}
	if state != want {
		t.Fatalf("job %s state=%s want %s", jobID, state, want)
	}
}
