-- market-insights app database: member sessions, saved branding and uploaded images.
-- Market data stays in mls-history; this database only holds member-owned settings.

-- Sessions created from a Member Hub launch. Only the SHA-256 of the cookie token is stored.
CREATE TABLE IF NOT EXISTS mi_sessions (
    token_hash   TEXT PRIMARY KEY,
    hub_user_id  TEXT NOT NULL,
    created_at   TEXT NOT NULL,
    expires_at   TEXT NOT NULL,
    last_seen_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_mi_sessions_user ON mi_sessions (hub_user_id);
CREATE INDEX IF NOT EXISTS idx_mi_sessions_exp  ON mi_sessions (expires_at);

-- Each launch token can be used once (stops replay of a copied link).
CREATE TABLE IF NOT EXISTS mi_launch_nonces (
    nonce      TEXT PRIMARY KEY,
    used_at    TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

-- One profile per Member Hub user: identity from the hub plus the member's own branding and export settings.
CREATE TABLE IF NOT EXISTS mi_profiles (
    hub_user_id   TEXT PRIMARY KEY,
    public_id     TEXT NOT NULL UNIQUE,     -- random id used in branded embed links (?agent=)
    member_type   TEXT NOT NULL,            -- realtor | broker | staff
    hub_name      TEXT,
    hub_email     TEXT,
    hub_org       TEXT,
    hub_photo     TEXT,                     -- https URL of the hub profile picture (can be imported as the headshot)
    display_name  TEXT,
    title         TEXT,
    brokerage     TEXT,
    phone         TEXT,
    email         TEXT,
    website       TEXT,
    license       TEXT,
    tagline       TEXT,
    photo_asset   TEXT,
    logo_asset    TEXT,
    primary_color TEXT,
    accent_color  TEXT,
    theme         TEXT NOT NULL DEFAULT 'light',
    export_json   TEXT NOT NULL DEFAULT '{}', -- what flyers, reports and embeds show (photo, logo, contact, disclaimer, defaults)
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    last_login_at TEXT
);

-- Headshots and logos, resized in the browser before upload (small JPEG/PNG/WebP data).
CREATE TABLE IF NOT EXISTS mi_assets (
    id          TEXT PRIMARY KEY,
    hub_user_id TEXT NOT NULL,
    kind        TEXT NOT NULL,              -- photo | logo
    mime        TEXT NOT NULL,
    data_b64    TEXT NOT NULL,
    bytes       INTEGER NOT NULL,
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mi_assets_user ON mi_assets (hub_user_id, kind);
