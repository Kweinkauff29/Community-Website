ALTER TABLE sneak_website_configs ADD COLUMN customization_json TEXT;

CREATE TABLE sneak_website_media (
    object_key TEXT PRIMARY KEY,
    site_id TEXT NOT NULL REFERENCES sneak_sites(id) ON DELETE CASCADE,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX sneak_website_media_by_site ON sneak_website_media(site_id);
