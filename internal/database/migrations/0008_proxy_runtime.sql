ALTER TABLE resource_leases
    ADD COLUMN lease_slot INTEGER NOT NULL DEFAULT 0
        CHECK (lease_slot >= 0 AND lease_slot <= 255);

DROP INDEX resource_leases_active_resource_idx;

CREATE UNIQUE INDEX resource_leases_active_resource_slot_idx
    ON resource_leases (resource_type, resource_id, lease_slot)
    WHERE released_at IS NULL;

CREATE UNIQUE INDEX resource_leases_active_proxy_owner_idx
    ON resource_leases (owner_attempt_id)
    WHERE resource_type = 'proxy' AND released_at IS NULL;

CREATE TABLE proxy_providers (
    provider_key TEXT PRIMARY KEY CHECK (provider_key <> ''),
    connector_id TEXT NOT NULL CHECK (connector_id <> ''),
    provider_kind TEXT NOT NULL CHECK (provider_kind IN (
        'static-secret',
        'extraction-api',
        'rotating-gateway'
    )),
    config_sha256 TEXT NOT NULL CHECK (
        length(config_sha256) = 64
        AND config_sha256 NOT GLOB '*[^0-9a-f]*'
    ),
    cache_until TEXT,
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT NOT NULL CHECK (updated_at <> ''),
    UNIQUE (connector_id, config_sha256)
) STRICT;

CREATE TABLE proxy_inventory (
    resource_id TEXT PRIMARY KEY REFERENCES resources (id),
    provider_key TEXT NOT NULL REFERENCES proxy_providers (provider_key),
    configured_id TEXT NOT NULL CHECK (configured_id <> ''),
    tags_json TEXT NOT NULL DEFAULT '[]'
        CHECK (json_valid(tags_json) AND json_type(tags_json) = 'array'),
    site_ids_json TEXT NOT NULL DEFAULT '[]'
        CHECK (json_valid(site_ids_json) AND json_type(site_ids_json) = 'array'),
    capacity INTEGER NOT NULL CHECK (capacity >= 1 AND capacity <= 256),
    success_count INTEGER NOT NULL DEFAULT 0 CHECK (success_count >= 0),
    failure_count INTEGER NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
    failure_streak INTEGER NOT NULL DEFAULT 0 CHECK (failure_streak >= 0),
    cooldown_until TEXT,
    expires_at TEXT,
    last_leased_at TEXT,
    last_outcome_at TEXT,
    created_at TEXT NOT NULL CHECK (created_at <> ''),
    updated_at TEXT NOT NULL CHECK (updated_at <> ''),
    UNIQUE (provider_key, configured_id)
) STRICT;

CREATE INDEX proxy_inventory_eligibility_idx
    ON proxy_inventory (provider_key, cooldown_until, expires_at, last_leased_at);
