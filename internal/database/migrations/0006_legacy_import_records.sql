CREATE TABLE legacy_import_records (
    source_sha256 TEXT PRIMARY KEY CHECK (
        length(source_sha256) = 64
        AND source_sha256 NOT GLOB '*[^0-9a-f]*'
    ),
    profile_revision_id TEXT NOT NULL REFERENCES profile_revisions (id),
    processed_at TEXT NOT NULL CHECK (processed_at <> '')
) STRICT;

CREATE INDEX legacy_import_records_profile_idx
    ON legacy_import_records (profile_revision_id, processed_at);
