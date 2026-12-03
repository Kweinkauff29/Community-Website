CREATE TABLE sneak_listing_public_details (
    listing_key TEXT PRIMARY KEY REFERENCES sneak_listings(ListingKey) ON DELETE CASCADE,
    details_json TEXT NOT NULL,
    refreshed_at TEXT NOT NULL
);

