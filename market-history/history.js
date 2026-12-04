/**
 * market-history/history.js
 *
 * Maps Bridge Property records to rows of the market-history `listing` table.
 * Pure functions plus one D1 statement builder; no Bridge calls here.
 */

// Counties the analytics cover (same as the Domus dashboard).
export const HISTORY_COUNTIES = new Set(['Lee', 'Collier', 'Hendry']);
export const HISTORY_PROPERTY_TYPES = new Set(['Residential']);

// Fields to add to the sync's $select so one pull feeds both the site and the history.
export const HISTORY_SELECT_FIELDS = [
    'ListingKey', 'ListingId', 'StandardStatus', 'MlsStatus', 'PropertyType', 'PropertySubType',
    'CountyOrParish', 'City', 'PostalCode', 'SubdivisionName', 'MLSAreaMajor',
    'ListPrice', 'OriginalListPrice', 'ClosePrice', 'CloseDate', 'ListingContractDate',
    'PurchaseContractDate', 'ContingentDate', 'BSAOR_PendingSaleDate', 'ContractStatusChangeDate',
    'OffMarketDate', 'StatusChangeTimestamp', 'ModificationTimestamp',
    'LivingArea', 'LotSizeAcres', 'BedroomsTotal', 'BathroomsTotalInteger', 'YearBuilt',
    'BSAOR_SoldFinancingType', 'BSAOR_GulfAccessYN', 'WaterfrontYN', 'PoolPrivateYN', 'NewConstructionYN',
    'SpecialListingConditions', 'BSAOR_Latitude', 'BSAOR_Longitude', 'Coordinates',
    'ListOfficeKey', 'ListAgentKey', 'BuyerOfficeKey', 'BuyerAgentKey',
];

const CONTRACT_DATE_FIELDS = ['PurchaseContractDate', 'ContingentDate', 'BSAOR_PendingSaleDate', 'ContractStatusChangeDate'];

const TYPE_GROUPS = {
    'Single Family Residence': 'sf',
    'Low Rise (1-3)': 'condo',
    'Mid Rise (4-7)': 'condo',
    'High Rise (8+)': 'condo',
    'Villa Attached': 'villa',
    'Villa Detached': 'villa',
    'Townhouse': 'townhouse',
    'Manufactured Home': 'manufactured',
};

export function typeGroup(subType) {
    return TYPE_GROUPS[subType] || 'other';
}

/** First contract-type date, as YYYY-MM-DD. Covers 100% of residential sales in the reconciliation. */
export function contractDate(rec) {
    for (const f of CONTRACT_DATE_FIELDS) if (rec[f]) return day(rec[f]);
    return null;
}

/** MLS area as the feed gives it ("BN01 - Bonita Beach"), trimmed. Kept whole: some codes repeat across areas. */
export function areaCode(v) {
    const s = String(v ?? '').replace(/\s+/g, ' ').trim();
    return s ? s.slice(0, 80) : null;
}

export function day(v) {
    return v ? String(v).slice(0, 10) : null;
}

function yn(v) {
    if (v === true || v === 1) return 1;
    if (v === false || v === 0) return 0;
    if (typeof v === 'string') {
        const s = v.trim().toLowerCase();
        if (['y', 'yes', 'true', '1'].includes(s)) return 1;
        if (['n', 'no', 'false', '0'].includes(s)) return 0;
    }
    return null;
}

function num(v) {
    const n = typeof v === 'number' ? v : v == null || v === '' ? NaN : Number(v);
    return Number.isFinite(n) ? n : null;
}

function hasValue(v) {
    if (Array.isArray(v)) return v.some(x => x && String(x).trim() && String(x).trim().toLowerCase() !== 'none' && String(x).trim().toLowerCase() !== 'standard');
    if (v == null) return false;
    const s = String(v).trim().toLowerCase();
    return s !== '' && s !== 'none' && s !== 'standard';
}

/** True when a record belongs in market history (residential sale, analytics counties). */
export function isHistoryRecord(rec) {
    return !!rec && !!rec.ListingKey && HISTORY_PROPERTY_TYPES.has(rec.PropertyType) && HISTORY_COUNTIES.has(rec.CountyOrParish);
}

export function toHistoryRow(rec) {
    const lat = num(rec.BSAOR_Latitude) ?? num(rec.Coordinates?.[1]);
    const lng = num(rec.BSAOR_Longitude) ?? num(rec.Coordinates?.[0]);
    return {
        ListingKey: rec.ListingKey,
        ListingId: rec.ListingId ?? null,
        StandardStatus: rec.StandardStatus ?? null,
        MlsStatus: rec.MlsStatus ?? null,
        PropertyType: rec.PropertyType ?? null,
        PropertySubType: rec.PropertySubType ?? null,
        TypeGroup: typeGroup(rec.PropertySubType),
        CountyOrParish: rec.CountyOrParish ?? null,
        City: rec.City ?? null,
        PostalCode: rec.PostalCode ? String(rec.PostalCode).slice(0, 5) : null,
        SubdivisionName: rec.SubdivisionName ?? null,
        MLSAreaMajor: areaCode(rec.MLSAreaMajor),
        ListPrice: num(rec.ListPrice),
        OriginalListPrice: num(rec.OriginalListPrice),
        ClosePrice: num(rec.ClosePrice),
        CloseDate: day(rec.CloseDate),
        ListingContractDate: day(rec.ListingContractDate),
        ContractDate: contractDate(rec),
        OffMarketDate: day(rec.OffMarketDate),
        StatusChangeTimestamp: rec.StatusChangeTimestamp ?? null,
        ModificationTimestamp: rec.ModificationTimestamp ?? null,
        LivingArea: num(rec.LivingArea),
        LotSizeAcres: num(rec.LotSizeAcres),
        BedroomsTotal: num(rec.BedroomsTotal),
        BathroomsTotalInteger: num(rec.BathroomsTotalInteger),
        YearBuilt: num(rec.YearBuilt),
        SoldFinancingType: rec.BSAOR_SoldFinancingType ?? null,
        GulfAccessYN: yn(rec.BSAOR_GulfAccessYN),
        WaterfrontYN: yn(rec.WaterfrontYN),
        PoolPrivateYN: yn(rec.PoolPrivateYN),
        NewConstructionYN: yn(rec.NewConstructionYN),
        Distressed: hasValue(rec.SpecialListingConditions) ? 1 : 0,
        Latitude: lat,
        Longitude: lng,
        ListOfficeKey: rec.ListOfficeKey ?? null,
        ListAgentKey: rec.ListAgentKey ?? null,
        BuyerOfficeKey: rec.BuyerOfficeKey ?? null,
        BuyerAgentKey: rec.BuyerAgentKey ?? null,
    };
}

export const HISTORY_COLUMNS = Object.keys(toHistoryRow({ ListingKey: 'x' }));

// Newer records win; an older or equal ModificationTimestamp never overwrites. A changed listing clears Removed.
export const HISTORY_UPSERT_SQL = `INSERT INTO listing (${HISTORY_COLUMNS.join(', ')}, Removed)
VALUES (${HISTORY_COLUMNS.map(() => '?').join(', ')}, 0)
ON CONFLICT(ListingKey) DO UPDATE SET
${HISTORY_COLUMNS.filter(c => c !== 'ListingKey').map(c => `    ${c} = excluded.${c}`).join(',\n')},
    Removed = 0
WHERE excluded.ModificationTimestamp > listing.ModificationTimestamp OR listing.ModificationTimestamp IS NULL`;

export function historyValues(row) {
    return HISTORY_COLUMNS.map(c => row[c] ?? null);
}

/** D1 statements for the history rows in a page of Bridge records (others are skipped). */
export function historyStatements(db, records) {
    const out = [];
    for (const rec of records || []) {
        if (!isHistoryRecord(rec)) continue;
        out.push(db.prepare(HISTORY_UPSERT_SQL).bind(...historyValues(toHistoryRow(rec))));
    }
    return out;
}

/** SQL literal for the offline backfill files (wrangler d1 execute --file). */
export function sqlLiteral(v) {
    if (v === null || v === undefined) return 'NULL';
    if (typeof v === 'number') return Number.isFinite(v) ? String(v) : 'NULL';
    return `'${String(v).replace(/'/g, "''")}'`;
}

export function historyInsertSql(row) {
    return HISTORY_UPSERT_SQL.replace(/VALUES \([^)]*\)/, `VALUES (${historyValues(row).map(sqlLiteral).join(', ')}, 0)`) + ';';
}
