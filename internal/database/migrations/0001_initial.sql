CREATE TABLE connectors (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    kind TEXT NOT NULL CHECK (kind IN (
        'mail-address',
        'mail-message',
        'proxy',
        'solver',
        'site',
        'sink',
        'llm',
        'custom'
    )),
    current_version TEXT NOT NULL CHECK (current_version <> ''),
    manifest_json TEXT NOT NULL
        CHECK (json_valid(manifest_json) AND json_type(manifest_json) = 'object'),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT NOT NULL CHECK (updated_at <> '')
) STRICT;

CREATE TABLE sites (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    current_version TEXT NOT NULL CHECK (current_version <> ''),
    manifest_json TEXT NOT NULL
        CHECK (json_valid(manifest_json) AND json_type(manifest_json) = 'object'),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT NOT NULL CHECK (updated_at <> '')
) STRICT;

CREATE TABLE profile_revisions (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    profile_name TEXT NOT NULL CHECK (profile_name <> ''),
    schema_version TEXT NOT NULL CHECK (schema_version <> ''),
    config_json TEXT NOT NULL
        CHECK (json_valid(config_json) AND json_type(config_json) = 'object'),
    content_sha256 TEXT NOT NULL
        CHECK (
            length(content_sha256) = 64
            AND content_sha256 NOT GLOB '*[^0-9a-f]*'
        ),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    UNIQUE (profile_name, content_sha256),
    UNIQUE (id, profile_name)
) STRICT;

CREATE TRIGGER profile_revisions_immutable_update
BEFORE UPDATE ON profile_revisions
BEGIN
    SELECT RAISE(ABORT, 'profile revisions are immutable');
END;

CREATE TRIGGER profile_revisions_immutable_delete
BEFORE DELETE ON profile_revisions
BEGIN
    SELECT RAISE(ABORT, 'profile revisions are immutable');
END;

CREATE TABLE default_profile_pointer (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    profile_name TEXT NOT NULL CHECK (profile_name <> ''),
    revision_id TEXT NOT NULL,
    updated_at TEXT NOT NULL CHECK (updated_at <> ''),
    FOREIGN KEY (revision_id, profile_name)
        REFERENCES profile_revisions (id, profile_name)
) STRICT;

CREATE TABLE jobs (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    idempotency_key TEXT NOT NULL UNIQUE
        CHECK (
            length(idempotency_key) = 64
            AND idempotency_key NOT GLOB '*[^0-9a-f]*'
        ),
    protocol TEXT NOT NULL CHECK (protocol IN ('gh-session', 'mail-register')),
    job_type TEXT NOT NULL CHECK (job_type <> ''),
    profile_revision_id TEXT NOT NULL REFERENCES profile_revisions (id),
    state TEXT NOT NULL CHECK (state IN (
        'queued',
        'preflight',
        'waiting_resource',
        'running',
        'paused',
        'normalizing',
        'delivery_pending',
        'succeeded',
        'failed',
        'cancelled'
    )),
    resolved_config_json TEXT NOT NULL
        CHECK (
            json_valid(resolved_config_json)
            AND json_type(resolved_config_json) = 'object'
        ),
    effective_schema_version TEXT,
    effective_config_sha256 TEXT
        CHECK (
            effective_config_sha256 IS NULL
            OR (
                length(effective_config_sha256) = 64
                AND effective_config_sha256 NOT GLOB '*[^0-9a-f]*'
            )
        ),
    checkpoint_json TEXT
        CHECK (
            checkpoint_json IS NULL
            OR (json_valid(checkpoint_json) AND json_type(checkpoint_json) = 'object')
        ),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT NOT NULL CHECK (updated_at <> ''),
    terminal_at TEXT
) STRICT;

CREATE INDEX jobs_state_created_idx ON jobs (state, created_at);
CREATE INDEX jobs_profile_revision_idx ON jobs (profile_revision_id);

CREATE TABLE attempts (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    job_id TEXT NOT NULL REFERENCES jobs (id),
    attempt_number INTEGER NOT NULL CHECK (attempt_number >= 1),
    state TEXT NOT NULL CHECK (state IN (
        'pending',
        'running',
        'paused',
        'interrupted',
        'succeeded',
        'failed',
        'cancelled'
    )),
    worker_id TEXT,
    worker_version TEXT,
    error_category TEXT CHECK (
        error_category IS NULL
        OR error_category IN (
            'transient_network',
            'stale_remote_config',
            'invalid_config',
            'unsupported_capability',
            'manual_required',
            'fatal'
        )
    ),
    error_json TEXT
        CHECK (
            error_json IS NULL
            OR (json_valid(error_json) AND json_type(error_json) = 'object')
        ),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    started_at TEXT,
    finished_at TEXT,
    UNIQUE (job_id, attempt_number),
    UNIQUE (id, job_id)
) STRICT;

CREATE INDEX attempts_job_state_idx ON attempts (job_id, state);

CREATE TABLE events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    sequence INTEGER NOT NULL CHECK (sequence >= 1),
    stage TEXT NOT NULL CHECK (stage <> ''),
    timestamp TEXT NOT NULL CHECK (timestamp <> ''),
    severity TEXT NOT NULL CHECK (severity IN ('debug', 'info', 'warn', 'error')),
    category TEXT CHECK (
        category IS NULL
        OR category IN (
            'transient_network',
            'stale_remote_config',
            'invalid_config',
            'unsupported_capability',
            'manual_required',
            'fatal'
        )
    ),
    message TEXT NOT NULL,
    progress_json TEXT
        CHECK (
            progress_json IS NULL
            OR (json_valid(progress_json) AND json_type(progress_json) = 'object')
        ),
    payload_json TEXT NOT NULL DEFAULT '{}'
        CHECK (json_valid(payload_json) AND json_type(payload_json) = 'object'),
    UNIQUE (attempt_id, sequence),
    FOREIGN KEY (attempt_id, job_id) REFERENCES attempts (id, job_id)
) STRICT;

CREATE INDEX events_job_id_idx ON events (job_id, id);

CREATE TABLE artifacts (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    job_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    event_sequence INTEGER,
    kind TEXT NOT NULL CHECK (kind <> ''),
    relative_path TEXT NOT NULL CHECK (
        relative_path <> ''
        AND substr(relative_path, 1, 1) <> '/'
        AND relative_path NOT LIKE '../%'
        AND relative_path NOT LIKE '%/../%'
    ),
    content_sha256 TEXT NOT NULL
        CHECK (
            length(content_sha256) = 64
            AND content_sha256 NOT GLOB '*[^0-9a-f]*'
        ),
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    sensitive INTEGER NOT NULL DEFAULT 0 CHECK (sensitive IN (0, 1)),
    metadata_json TEXT NOT NULL DEFAULT '{}'
        CHECK (json_valid(metadata_json) AND json_type(metadata_json) = 'object'),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    FOREIGN KEY (attempt_id, job_id) REFERENCES attempts (id, job_id),
    FOREIGN KEY (attempt_id, event_sequence) REFERENCES events (attempt_id, sequence)
) STRICT;

CREATE INDEX artifacts_attempt_idx ON artifacts (attempt_id, created_at);

CREATE TABLE resource_leases (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    resource_type TEXT NOT NULL CHECK (resource_type <> ''),
    resource_id TEXT NOT NULL CHECK (resource_id <> ''),
    owner_job_id TEXT NOT NULL,
    owner_attempt_id TEXT NOT NULL,
    expires_at TEXT NOT NULL CHECK (expires_at <> ''),
    heartbeat_at TEXT,
    released_at TEXT,
    release_reason TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}'
        CHECK (json_valid(metadata_json) AND json_type(metadata_json) = 'object'),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT,
    FOREIGN KEY (owner_attempt_id, owner_job_id) REFERENCES attempts (id, job_id)
) STRICT;

CREATE UNIQUE INDEX resource_leases_active_resource_idx
    ON resource_leases (resource_type, resource_id)
    WHERE released_at IS NULL;
CREATE INDEX resource_leases_owner_idx
    ON resource_leases (owner_attempt_id, released_at);
CREATE INDEX resource_leases_expiry_idx
    ON resource_leases (expires_at)
    WHERE released_at IS NULL;

CREATE TABLE credentials (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    dedupe_key TEXT NOT NULL UNIQUE
        CHECK (
            length(dedupe_key) = 64
            AND dedupe_key NOT GLOB '*[^0-9a-f]*'
        ),
    site_id TEXT NOT NULL REFERENCES sites (id),
    protocol TEXT NOT NULL CHECK (protocol IN ('gh-session', 'mail-register')),
    platform TEXT NOT NULL CHECK (platform IN ('openai', 'anthropic', 'gemini', 'other')),
    api_base_url TEXT NOT NULL CHECK (api_base_url <> ''),
    secret_ref TEXT NOT NULL CHECK (
        secret_ref GLOB 'env://?*'
        OR secret_ref GLOB 'file://?*'
        OR secret_ref GLOB 'keyring://?*'
        OR secret_ref GLOB 'docker-secret://?*'
    ),
    payload_json TEXT NOT NULL
        CHECK (json_valid(payload_json) AND json_type(payload_json) = 'object'),
    source_identity_ref TEXT NOT NULL CHECK (source_identity_ref <> ''),
    source_job_id TEXT REFERENCES jobs (id),
    source_attempt_id TEXT,
    profile_revision_id TEXT REFERENCES profile_revisions (id),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT,
    quarantined_at TEXT,
    FOREIGN KEY (source_attempt_id, source_job_id) REFERENCES attempts (id, job_id)
) STRICT;

CREATE INDEX credentials_site_protocol_idx ON credentials (site_id, protocol);

CREATE TABLE sink_deliveries (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    credential_id TEXT NOT NULL REFERENCES credentials (id),
    sink_id TEXT NOT NULL REFERENCES connectors (id),
    mapping_json TEXT NOT NULL
        CHECK (json_valid(mapping_json) AND json_type(mapping_json) = 'object'),
    idempotency_key TEXT NOT NULL UNIQUE
        CHECK (
            length(idempotency_key) = 64
            AND idempotency_key NOT GLOB '*[^0-9a-f]*'
        ),
    state TEXT NOT NULL CHECK (state IN (
        'pending',
        'delivering',
        'retry_wait',
        'delivered',
        'dead'
    )),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at TEXT,
    last_error_category TEXT CHECK (
        last_error_category IS NULL
        OR last_error_category IN (
            'transient_network',
            'stale_remote_config',
            'invalid_config',
            'unsupported_capability',
            'manual_required',
            'fatal'
        )
    ),
    last_error_json TEXT
        CHECK (
            last_error_json IS NULL
            OR (json_valid(last_error_json) AND json_type(last_error_json) = 'object')
        ),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT NOT NULL CHECK (updated_at <> ''),
    delivered_at TEXT
) STRICT;

CREATE INDEX sink_deliveries_due_idx
    ON sink_deliveries (state, next_attempt_at, created_at);
CREATE INDEX sink_deliveries_credential_idx ON sink_deliveries (credential_id);

CREATE TABLE registry_proposals (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    subject_kind TEXT NOT NULL CHECK (subject_kind IN ('site', 'connector', 'adapter')),
    subject_id TEXT NOT NULL CHECK (subject_id <> ''),
    version TEXT NOT NULL CHECK (version <> ''),
    state TEXT NOT NULL CHECK (state IN (
        'draft',
        'verified',
        'rejected',
        'installed',
        'superseded'
    )),
    proposal_json TEXT NOT NULL
        CHECK (json_valid(proposal_json) AND json_type(proposal_json) = 'object'),
    verification_json TEXT NOT NULL DEFAULT '{}'
        CHECK (json_valid(verification_json) AND json_type(verification_json) = 'object'),
    content_sha256 TEXT NOT NULL
        CHECK (
            length(content_sha256) = 64
            AND content_sha256 NOT GLOB '*[^0-9a-f]*'
        ),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    verified_at TEXT,
    UNIQUE (subject_kind, subject_id, version),
    UNIQUE (id, subject_kind, subject_id, version)
) STRICT;

CREATE TABLE registry_installations (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    subject_kind TEXT NOT NULL CHECK (subject_kind IN ('site', 'connector', 'adapter')),
    subject_id TEXT NOT NULL CHECK (subject_id <> ''),
    version TEXT NOT NULL CHECK (version <> ''),
    proposal_id TEXT NOT NULL,
    is_current INTEGER NOT NULL DEFAULT 1 CHECK (is_current IN (0, 1)),
    installed_at TEXT NOT NULL CHECK (installed_at <> ''),
    replaced_at TEXT,
    FOREIGN KEY (proposal_id, subject_kind, subject_id, version)
        REFERENCES registry_proposals (id, subject_kind, subject_id, version)
) STRICT;

CREATE UNIQUE INDEX registry_installations_current_subject_idx
    ON registry_installations (subject_kind, subject_id)
    WHERE is_current = 1;
CREATE INDEX registry_installations_proposal_idx
    ON registry_installations (proposal_id);

CREATE TRIGGER registry_installations_require_verified_proposal
BEFORE INSERT ON registry_installations
WHEN NOT EXISTS (
    SELECT 1
    FROM registry_proposals
    WHERE id = NEW.proposal_id
      AND state IN ('verified', 'installed')
)
BEGIN
    SELECT RAISE(ABORT, 'registry proposal must be verified before installation');
END;
