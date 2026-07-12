CREATE TABLE identity_reservations (
    identity_ref TEXT PRIMARY KEY CHECK (
        length(identity_ref) BETWEEN 1 AND 128
        AND substr(identity_ref, 1, 1) GLOB '[A-Za-z0-9]'
        AND identity_ref NOT GLOB '*[^A-Za-z0-9._:-]*'
    ),
    protocol TEXT NOT NULL CHECK (protocol IN ('gh-session', 'mail-register')),
    owner_job_id TEXT NOT NULL UNIQUE REFERENCES jobs (id),
    profile_revision_id TEXT NOT NULL REFERENCES profile_revisions (id),
    state TEXT NOT NULL CHECK (state IN ('reserved', 'consumed', 'rejected')),
    reason_code TEXT NOT NULL CHECK (
        length(reason_code) BETWEEN 1 AND 64
        AND reason_code NOT GLOB '*[^a-z0-9_]*'
    ),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT NOT NULL CHECK (updated_at <> ''),
    CHECK (
        (state = 'reserved' AND reason_code = 'identity_reserved')
        OR (state = 'consumed' AND reason_code = 'github_session_created')
        OR (state = 'rejected' AND reason_code = 'github_duplicate_email')
    )
) STRICT;

CREATE INDEX identity_reservations_protocol_state_idx
    ON identity_reservations (protocol, state, updated_at);
CREATE INDEX identity_reservations_profile_idx
    ON identity_reservations (profile_revision_id, created_at);

CREATE TRIGGER identity_reservations_job_provenance_insert
BEFORE INSERT ON identity_reservations
WHEN NOT EXISTS (
    SELECT 1
    FROM jobs
    WHERE jobs.id = NEW.owner_job_id
      AND jobs.protocol = NEW.protocol
      AND jobs.profile_revision_id = NEW.profile_revision_id
)
BEGIN
    SELECT RAISE(ABORT, 'identity reservation job provenance mismatch');
END;

CREATE TRIGGER identity_reservations_provenance_immutable
BEFORE UPDATE OF identity_ref, protocol, owner_job_id, profile_revision_id, created_at
ON identity_reservations
BEGIN
    SELECT RAISE(ABORT, 'identity reservation provenance is immutable');
END;

CREATE TRIGGER identity_reservations_state_transition
BEFORE UPDATE OF state ON identity_reservations
WHEN NEW.state <> OLD.state
 AND NOT (OLD.state = 'reserved' AND NEW.state IN ('consumed', 'rejected'))
BEGIN
    SELECT RAISE(ABORT, 'identity reservation state transition is invalid');
END;

CREATE TRIGGER identity_reservations_reason_transition
BEFORE UPDATE OF reason_code ON identity_reservations
WHEN NEW.reason_code <> OLD.reason_code AND NEW.state = OLD.state
BEGIN
    SELECT RAISE(ABORT, 'identity reservation reason transition is invalid');
END;

CREATE TRIGGER identity_reservations_permanent_delete
BEFORE DELETE ON identity_reservations
BEGIN
    SELECT RAISE(ABORT, 'identity reservations are permanent');
END;
