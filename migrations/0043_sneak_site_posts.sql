CREATE TABLE IF NOT EXISTS sneak_site_posts (
    site_id TEXT NOT NULL REFERENCES sneak_sites(id) ON DELETE CASCADE,
    id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    draft TEXT NOT NULL,
    published TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (site_id, id)
);
