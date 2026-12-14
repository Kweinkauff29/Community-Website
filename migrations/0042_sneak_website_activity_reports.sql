ALTER TABLE sneak_contact_settings ADD COLUMN notification_cc TEXT;
ALTER TABLE sneak_contact_settings ADD COLUMN daily_traffic INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sneak_contact_settings ADD COLUMN daily_account_recap INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sneak_contact_settings ADD COLUMN traffic_started_at TEXT;

-- Pseudonymous browser and session IDs, aggregated in 15-minute buckets.
CREATE TABLE sneak_website_visit_buckets (
    site_id TEXT NOT NULL REFERENCES sneak_sites(id) ON DELETE CASCADE,
    bucket_at INTEGER NOT NULL,
    visitor_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    PRIMARY KEY (site_id, bucket_at, visitor_id, session_id)
) WITHOUT ROWID;
CREATE INDEX idx_sneak_website_visit_retention ON sneak_website_visit_buckets(bucket_at);

UPDATE sneak_contact_settings
SET notification_cc = 'ursula@focus-realestate.com'
WHERE site_id IN (
    SELECT s.id FROM sneak_sites s
    JOIN sneak_sites primary_site ON primary_site.account_id = s.account_id
    WHERE primary_site.site_key = 'ursula-weinkauff'
      AND s.site_key IN ('ursula-weinkauff', 'ursulaweinkauff-com')
);

UPDATE sneak_contact_settings
SET weekly_digest = 1, daily_account_recap = 1, updated_at = CURRENT_TIMESTAMP
WHERE site_id IN (SELECT id FROM sneak_sites WHERE site_key = 'ursula-weinkauff');

-- The primary site rolls up both keys used on ursulaweinkauff.com.
UPDATE sneak_contact_settings
SET weekly_digest = 0
WHERE site_id IN (
    SELECT s.id FROM sneak_sites s
    JOIN sneak_sites primary_site ON primary_site.account_id = s.account_id
    WHERE primary_site.site_key = 'ursula-weinkauff'
      AND s.site_key = 'ursulaweinkauff-com'
);
