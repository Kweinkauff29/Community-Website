-- market-history: sale history, daily inventory and market aggregates for Market Insights.
-- Written only by the single Bridge sync worker; every page, embed and Coco reads it.

-- One row per listing (current state). Upserted from the Bridge changed-records pull and the one-time backfill.
CREATE TABLE IF NOT EXISTS listing (
    ListingKey            TEXT PRIMARY KEY,
    ListingId             TEXT,
    StandardStatus        TEXT,
    MlsStatus             TEXT,
    PropertyType          TEXT,
    PropertySubType       TEXT,
    TypeGroup             TEXT,      -- sf | condo | villa | townhouse | manufactured | other
    CountyOrParish        TEXT,
    City                  TEXT,
    PostalCode            TEXT,
    SubdivisionName       TEXT,
    ListPrice             REAL,
    OriginalListPrice     REAL,
    ClosePrice            REAL,
    CloseDate             TEXT,
    ListingContractDate   TEXT,
    ContractDate          TEXT,      -- first of PurchaseContractDate, ContingentDate, BSAOR_PendingSaleDate, ContractStatusChangeDate
    OffMarketDate         TEXT,      -- equals CloseDate on sold listings
    StatusChangeTimestamp TEXT,
    ModificationTimestamp TEXT,
    LivingArea            REAL,
    LotSizeAcres          REAL,
    BedroomsTotal         INTEGER,
    BathroomsTotalInteger INTEGER,
    YearBuilt             INTEGER,
    SoldFinancingType     TEXT,      -- BSAOR_SoldFinancingType
    GulfAccessYN          INTEGER,   -- BSAOR_GulfAccessYN
    WaterfrontYN          INTEGER,
    PoolPrivateYN         INTEGER,
    NewConstructionYN     INTEGER,
    Distressed            INTEGER,   -- SpecialListingConditions present
    Latitude              REAL,      -- BSAOR_Latitude
    Longitude             REAL,      -- BSAOR_Longitude
    ListOfficeKey         TEXT,
    ListAgentKey          TEXT,
    BuyerOfficeKey        TEXT,
    BuyerAgentKey         TEXT,
    Removed               INTEGER NOT NULL DEFAULT 0  -- 1 when the nightly check no longer finds it in Bridge
);
CREATE INDEX IF NOT EXISTS idx_listing_close    ON listing (CloseDate)            WHERE CloseDate IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_listing_listed   ON listing (ListingContractDate);
CREATE INDEX IF NOT EXISTS idx_listing_contract ON listing (ContractDate)         WHERE ContractDate IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_listing_off      ON listing (OffMarketDate);
CREATE INDEX IF NOT EXISTS idx_listing_status   ON listing (StandardStatus);
CREATE INDEX IF NOT EXISTS idx_listing_office   ON listing (ListOfficeKey);

-- Status and price changes seen from go-live on (Bridge keeps only the current status).
CREATE TABLE IF NOT EXISTS status_event (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ListingKey  TEXT NOT NULL,
    seen_at     TEXT NOT NULL,       -- ModificationTimestamp of the record that carried the change
    old_status  TEXT,
    new_status  TEXT,
    old_price   REAL,
    new_price   REAL
);
CREATE INDEX IF NOT EXISTS idx_event_listing ON status_event (ListingKey, seen_at);
CREATE INDEX IF NOT EXISTS idx_event_seen    ON status_event (seen_at);

CREATE TRIGGER IF NOT EXISTS trg_listing_change AFTER UPDATE OF MlsStatus, ListPrice ON listing
WHEN OLD.MlsStatus IS NOT NEW.MlsStatus OR OLD.ListPrice IS NOT NEW.ListPrice
BEGIN
    INSERT INTO status_event (ListingKey, seen_at, old_status, new_status, old_price, new_price)
    VALUES (NEW.ListingKey, NEW.ModificationTimestamp, OLD.MlsStatus, NEW.MlsStatus, OLD.ListPrice, NEW.ListPrice);
END;

-- Point-in-time inventory, one row per day and segment. Fixes past-month pending counts going forward.
CREATE TABLE IF NOT EXISTS inventory_daily (
    snap_date          TEXT NOT NULL,
    seg                TEXT NOT NULL,    -- area|type|band, e.g. county:Lee|sf|500k-1m
    active             INTEGER NOT NULL,
    pending            INTEGER NOT NULL,
    median_list_price  REAL,
    PRIMARY KEY (snap_date, seg)
);

-- Dashboard metrics per period and segment. grain = 'month' (period 2026-11) or 'week' (period = Monday, 2026-11-30).
CREATE TABLE IF NOT EXISTS agg_period (
    grain               TEXT NOT NULL,
    period              TEXT NOT NULL,
    seg                 TEXT NOT NULL,
    units_sold          INTEGER,
    median_sold_price   REAL,
    sold_volume         REAL,
    median_sold_ppsf    REAL,
    avg_sale_to_list    REAL,
    avg_sale_to_orig    REAL,
    pct_above_list      REAL,
    pct_cash            REAL,
    median_days_to_contract REAL,
    median_days_escrow  REAL,
    median_list_to_close REAL,
    median_sold_sqft    REAL,
    new_listings        INTEGER,
    median_orig_price   REAL,
    pct_distressed      REAL,
    new_contracts       INTEGER,
    median_dom_contracts REAL,
    unsold              INTEGER,
    active_inventory    INTEGER,
    pending_inventory   INTEGER,
    months_supply       REAL,
    absorption_rate     REAL,
    computed_at         TEXT NOT NULL,
    PRIMARY KEY (grain, period, seg)
);

-- Per-job cursor and last result.
CREATE TABLE IF NOT EXISTS sync_state (
    job          TEXT PRIMARY KEY,
    cursor       TEXT,
    last_run     TEXT,
    last_rows    INTEGER,
    last_result  TEXT
);

-- Bridge calls per hour and job, so a job can stop before it overruns the daily cap.
CREATE TABLE IF NOT EXISTS api_usage (
    hour   TEXT NOT NULL,   -- 2026-12-03T22
    job    TEXT NOT NULL,
    calls  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (hour, job)
);
