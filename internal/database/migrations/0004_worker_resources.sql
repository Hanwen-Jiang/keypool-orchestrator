CREATE TABLE resources (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    resource_type TEXT NOT NULL CHECK (resource_type <> ''),
    state TEXT NOT NULL CHECK (state <> ''),
    data_json TEXT NOT NULL DEFAULT '{}'
        CHECK (json_valid(data_json) AND json_type(data_json) = 'object'),
    material_ref TEXT CHECK (
        material_ref IS NULL
        OR material_ref GLOB 'env://?*'
        OR material_ref GLOB 'file://?*'
        OR material_ref GLOB 'keyring://?*'
        OR material_ref GLOB 'docker-secret://?*'
    ),
    source_job_id TEXT NOT NULL,
    source_attempt_id TEXT NOT NULL,
    profile_revision_id TEXT NOT NULL REFERENCES profile_revisions (id),
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT NOT NULL CHECK (updated_at <> ''),
    quarantined_at TEXT,
    released_at TEXT,
    FOREIGN KEY (source_attempt_id, source_job_id)
        REFERENCES attempts (id, job_id)
) STRICT;

CREATE INDEX resources_active_type_idx
    ON resources (resource_type, state, created_at)
    WHERE quarantined_at IS NULL AND released_at IS NULL;

CREATE INDEX resources_source_job_idx
    ON resources (source_job_id, resource_type);
