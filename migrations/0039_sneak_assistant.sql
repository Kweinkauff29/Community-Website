CREATE TABLE sneak_assistant_sites (
    site_id TEXT PRIMARY KEY REFERENCES sneak_sites(id) ON DELETE CASCADE,
    source_url TEXT NOT NULL,
    active_generation TEXT,
    crawl_generation TEXT,
    last_indexed_at TEXT,
    next_index_at TEXT NOT NULL DEFAULT '1970-01-01T00:00:00Z',
    lease_until INTEGER NOT NULL DEFAULT 0,
    error_count INTEGER NOT NULL DEFAULT 0,
    indexed_pages INTEGER NOT NULL DEFAULT 0,
    crawl_limited INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE sneak_assistant_queue (
    site_id TEXT NOT NULL REFERENCES sneak_assistant_sites(site_id) ON DELETE CASCADE,
    generation TEXT NOT NULL,
    url TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(site_id, generation, url)
);

CREATE INDEX sneak_assistant_queue_pending ON sneak_assistant_queue(site_id, generation, status);

CREATE TABLE sneak_assistant_pages (
    id INTEGER PRIMARY KEY,
    site_id TEXT NOT NULL REFERENCES sneak_assistant_sites(site_id) ON DELETE CASCADE,
    generation TEXT NOT NULL,
    url TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    UNIQUE(site_id, generation, url)
);

CREATE VIRTUAL TABLE sneak_assistant_fts USING fts5(title, body, content='sneak_assistant_pages', content_rowid='id');
CREATE TRIGGER sneak_assistant_fts_insert AFTER INSERT ON sneak_assistant_pages BEGIN
    INSERT INTO sneak_assistant_fts(rowid, title, body) VALUES (new.id, new.title, new.body);
END;
CREATE TRIGGER sneak_assistant_fts_delete AFTER DELETE ON sneak_assistant_pages BEGIN
    INSERT INTO sneak_assistant_fts(sneak_assistant_fts, rowid, title, body) VALUES ('delete', old.id, old.title, old.body);
END;
CREATE TRIGGER sneak_assistant_fts_update AFTER UPDATE OF title, body ON sneak_assistant_pages BEGIN
    INSERT INTO sneak_assistant_fts(sneak_assistant_fts, rowid, title, body) VALUES ('delete', old.id, old.title, old.body);
    INSERT INTO sneak_assistant_fts(rowid, title, body) VALUES (new.id, new.title, new.body);
END;
