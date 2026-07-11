CREATE TABLE schedules (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    profile_revision_id TEXT NOT NULL REFERENCES profile_revisions (id),
    target_id TEXT NOT NULL CHECK (target_id <> ''),
    protocol TEXT NOT NULL CHECK (protocol IN ('gh-session', 'mail-register')),
    job_type TEXT NOT NULL CHECK (job_type <> ''),
    policy TEXT NOT NULL CHECK (policy IN (
        'manual',
        'random-window',
        'dynamic',
        'pool-demand'
    )),
    config_json TEXT NOT NULL
        CHECK (json_valid(config_json) AND json_type(config_json) = 'object'),
    state_json TEXT NOT NULL DEFAULT '{}'
        CHECK (json_valid(state_json) AND json_type(state_json) = 'object'),
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    next_run_at TEXT,
    last_run_at TEXT,
    decision_sequence INTEGER NOT NULL DEFAULT 0 CHECK (decision_sequence >= 0),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT NOT NULL CHECK (updated_at <> ''),
    UNIQUE (profile_revision_id, target_id, protocol, job_type, policy)
) STRICT;

CREATE INDEX schedules_due_idx
    ON schedules (enabled, next_run_at, updated_at);

CREATE TABLE schedule_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    schedule_id TEXT NOT NULL REFERENCES schedules (id),
    sequence INTEGER NOT NULL CHECK (sequence >= 1),
    decision TEXT NOT NULL CHECK (decision <> ''),
    timestamp TEXT NOT NULL CHECK (timestamp <> ''),
    payload_json TEXT NOT NULL DEFAULT '{}'
        CHECK (json_valid(payload_json) AND json_type(payload_json) = 'object'),
    UNIQUE (schedule_id, sequence)
) STRICT;

CREATE INDEX schedule_events_schedule_idx
    ON schedule_events (schedule_id, sequence);
