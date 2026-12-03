/**
 * market-history/metrics.js
 *
 * Dashboard metrics from `listing` rows, using the rules adopted in the Domus reconciliation (Dec 2026):
 * - residential sales only (leases are a separate PropertyType), counties Lee, Collier, Hendry
 * - contract date = first of PurchaseContractDate, ContingentDate, BSAOR_PendingSaleDate, ContractStatusChangeDate
 * - sale-to-list ratios ignore ratios outside 0.5-1.5 (typos)
 * - "% above list" compares to OriginalListPrice (closed ListPrice never exceeds ClosePrice)
 * - unsold = MlsStatus Expired, Terminated, Withdrawn, Canceled with OffMarketDate in the period
 * - inventory at a date = listed by then and still live, or taken off market after it; pending when under contract by then
 *
 * Every metric is computed per segment `area|type|band`. Pure functions, no I/O.
 */

export const LIVE_STATUSES = new Set(['Active', 'Active Under Contract', 'Pending']);
export const UNSOLD_STATUSES = new Set(['Expired', 'Terminated', 'Withdrawn', 'Canceled']);

export const PRICE_BANDS = [
    ['under-300k', 0, 300000],
    ['300k-500k', 300000, 500000],
    ['500k-1m', 500000, 1000000],
    ['1m-2m', 1000000, 2000000],
    ['2m-plus', 2000000, Infinity],
];

export function priceBand(price) {
    if (price == null || !(price > 0)) return null;
    for (const [name, lo, hi] of PRICE_BANDS) if (price >= lo && price < hi) return name;
    return null;
}

function areaKeys(r) {
    const keys = ['all'];
    if (r.CountyOrParish) keys.push(`county:${r.CountyOrParish}`);
    if (r.City) keys.push(`city:${String(r.City).trim().toUpperCase()}`);
    if (r.PostalCode) keys.push(`zip:${r.PostalCode}`);
    return keys;
}

/** All segment keys a row counts toward, banded by the given price. */
export function segmentKeys(r, price) {
    const types = ['all', r.TypeGroup || 'other'];
    const band = priceBand(price);
    const bands = band ? ['all', band] : ['all'];
    const out = [];
    for (const a of areaKeys(r)) for (const t of types) for (const b of bands) out.push(`${a}|${t}|${b}`);
    return out;
}

const DAY = 86400000;
const days = (a, b) => Math.round((Date.parse(b) - Date.parse(a)) / DAY);

export function median(xs) {
    const v = xs.filter(x => x != null && Number.isFinite(x)).sort((a, b) => a - b);
    if (!v.length) return null;
    const m = v.length >> 1;
    return v.length % 2 ? v[m] : (v[m - 1] + v[m]) / 2;
}

function mean(xs) {
    const v = xs.filter(x => x != null && Number.isFinite(x));
    return v.length ? v.reduce((s, x) => s + x, 0) / v.length : null;
}

function ratio(a, b) {
    if (!b || a == null) return null;
    const r = a / b;
    return r >= 0.5 && r <= 1.5 ? r : null;
}

const inRange = (d, a, b) => d != null && d >= a && d <= b;

function bucket(map, keys, row) {
    for (const k of keys) {
        let list = map.get(k);
        if (!list) map.set(k, (list = []));
        list.push(row);
    }
}

/** Whether a row was on the market at the end of `date`, and if so whether it was under contract. */
export function inventoryState(r, date) {
    const listed = r.ListingContractDate;
    if (!listed || listed > date) return null;
    const live = LIVE_STATUSES.has(r.StandardStatus);
    if (!(live || (r.OffMarketDate && r.OffMarketDate > date))) return null;
    return r.ContractDate && r.ContractDate <= date ? 'pending' : 'active';
}

/**
 * Metrics for the period [a, b] (YYYY-MM-DD, inclusive) for every segment.
 * `rows` must include every row that could count: sold, listed, under contract or taken off market in the period,
 * and every row on the market at `b` (see periodRowsSql).
 * Returns Map<seg, metrics>.
 */
export function computePeriod(rows, a, b) {
    const closed = new Map(), listed = new Map(), contracts = new Map(), unsold = new Map(), inv = new Map();
    for (const r of rows) {
        if (r.Removed) continue;
        if (r.StandardStatus === 'Closed' && inRange(r.CloseDate, a, b) && r.ClosePrice != null) bucket(closed, segmentKeys(r, r.ClosePrice), r);
        if (inRange(r.ListingContractDate, a, b)) bucket(listed, segmentKeys(r, r.OriginalListPrice ?? r.ListPrice), r);
        if (inRange(r.ContractDate, a, b)) bucket(contracts, segmentKeys(r, r.ListPrice), r);
        if (r.StandardStatus !== 'Closed' && UNSOLD_STATUSES.has(r.MlsStatus) && inRange(r.OffMarketDate, a, b)) bucket(unsold, segmentKeys(r, r.ListPrice), r);
        const st = inventoryState(r, b);
        if (st) bucket(inv, segmentKeys(r, r.ListPrice), { st });
    }

    const segs = new Set([...closed.keys(), ...listed.keys(), ...contracts.keys(), ...unsold.keys(), ...inv.keys()]);
    const out = new Map();
    for (const seg of segs) {
        const cl = closed.get(seg) || [], li = listed.get(seg) || [], co = contracts.get(seg) || [];
        const un = unsold.get(seg) || [], iv = inv.get(seg) || [];
        const active = iv.filter(x => x.st === 'active').length;
        const pending = iv.length - active;
        const units = cl.length;
        out.set(seg, {
            units_sold: units,
            median_sold_price: median(cl.map(r => r.ClosePrice)),
            sold_volume: units ? cl.reduce((s, r) => s + r.ClosePrice, 0) : 0,
            median_sold_ppsf: median(cl.filter(r => r.LivingArea).map(r => r.ClosePrice / r.LivingArea)),
            avg_sale_to_list: mean(cl.map(r => ratio(r.ClosePrice, r.ListPrice))),
            avg_sale_to_orig: mean(cl.map(r => ratio(r.ClosePrice, r.OriginalListPrice))),
            pct_above_list: units ? cl.filter(r => r.OriginalListPrice && r.ClosePrice > r.OriginalListPrice).length / units : null,
            pct_cash: units ? cl.filter(r => r.SoldFinancingType === 'Cash').length / units : null,
            median_days_to_contract: median(cl.filter(r => r.ContractDate && r.ListingContractDate).map(r => days(r.ListingContractDate, r.ContractDate))),
            median_days_escrow: median(cl.filter(r => r.ContractDate).map(r => days(r.ContractDate, r.CloseDate))),
            median_list_to_close: median(cl.filter(r => r.ListingContractDate).map(r => days(r.ListingContractDate, r.CloseDate))),
            median_sold_sqft: median(cl.map(r => r.LivingArea)),
            new_listings: li.length,
            median_orig_price: median(li.map(r => r.OriginalListPrice)),
            pct_distressed: li.length ? li.filter(r => r.Distressed).length / li.length : null,
            new_contracts: co.length,
            median_dom_contracts: median(co.filter(r => r.ListingContractDate).map(r => days(r.ListingContractDate, r.ContractDate))),
            unsold: un.length,
            active_inventory: active,
            pending_inventory: pending,
            months_supply: units ? active / units : null,
            absorption_rate: active ? units / active : null,
        });
    }
    return out;
}

/** Today's inventory from current statuses (the true snapshot; past dates use inventoryState instead). */
export function computeSnapshot(rows) {
    const segs = new Map();
    for (const r of rows) {
        if (r.Removed || !LIVE_STATUSES.has(r.StandardStatus)) continue;
        const pend = r.StandardStatus !== 'Active';
        for (const k of segmentKeys(r, r.ListPrice)) {
            let s = segs.get(k);
            if (!s) segs.set(k, (s = { active: 0, pending: 0, prices: [] }));
            if (pend) s.pending++; else { s.active++; s.prices.push(r.ListPrice); }
        }
    }
    const out = new Map();
    for (const [k, s] of segs) out.set(k, { active: s.active, pending: s.pending, median_list_price: median(s.prices) });
    return out;
}

/** Inclusive [first, last] day of a YYYY-MM month. */
export function monthRange(period) {
    const [y, m] = period.split('-').map(Number);
    const last = new Date(Date.UTC(y, m, 0)).getUTCDate();
    return [`${period}-01`, `${period}-${String(last).padStart(2, '0')}`];
}

/** Monday-to-Sunday week containing `date`; period id = the Monday. */
export function weekRange(date) {
    const d = new Date(`${date}T00:00:00Z`);
    const mon = new Date(d.getTime() - ((d.getUTCDay() + 6) % 7) * DAY);
    const sun = new Date(mon.getTime() + 6 * DAY);
    return [mon.toISOString().slice(0, 10), sun.toISOString().slice(0, 10)];
}

/** Rows needed for computePeriod over [a, b]. Bind a, b, a, b, a, b, a, b, b, b. */
export const PERIOD_ROWS_SQL = `SELECT * FROM listing WHERE Removed = 0 AND (
    (CloseDate BETWEEN ? AND ?)
 OR (ListingContractDate BETWEEN ? AND ?)
 OR (ContractDate BETWEEN ? AND ?)
 OR (OffMarketDate BETWEEN ? AND ?)
 OR (ListingContractDate <= ? AND (StandardStatus IN ('Active', 'Active Under Contract', 'Pending') OR OffMarketDate > ?))
)`;
