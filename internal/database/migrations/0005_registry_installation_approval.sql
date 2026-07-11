ALTER TABLE registry_installations
ADD COLUMN approval_id TEXT NOT NULL DEFAULT 'legacy-unrecorded'
    CHECK (approval_id <> '');
