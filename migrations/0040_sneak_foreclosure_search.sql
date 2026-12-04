ALTER TABLE sneak_listings ADD COLUMN ForeclosureYN INTEGER NOT NULL DEFAULT 0 CHECK (ForeclosureYN IN (0, 1));
CREATE INDEX idx_sneak_listings_foreclosure ON sneak_listings(StandardStatus, ForeclosureYN) WHERE ForeclosureYN = 1;
