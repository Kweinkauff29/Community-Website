CREATE TABLE sneak_listing_pages (
    id TEXT PRIMARY KEY,
    site_id TEXT NOT NULL REFERENCES sneak_sites(id) ON DELETE CASCADE,
    listing_key TEXT NOT NULL,
    slug TEXT NOT NULL,
    published INTEGER NOT NULL DEFAULT 0 CHECK(published IN (0,1)),
    UNIQUE(site_id, slug),
    UNIQUE(site_id, listing_key)
);

CREATE TABLE sneak_listing_page_daily (
    page_id TEXT NOT NULL REFERENCES sneak_listing_pages(id) ON DELETE CASCADE,
    day TEXT NOT NULL,
    views INTEGER NOT NULL DEFAULT 0,
    shares INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (page_id, day)
);

ALTER TABLE sneak_leads ADD COLUMN page_id TEXT REFERENCES sneak_listing_pages(id) ON DELETE SET NULL;
CREATE INDEX idx_sneak_leads_page ON sneak_leads(page_id, created_at) WHERE page_id IS NOT NULL;
