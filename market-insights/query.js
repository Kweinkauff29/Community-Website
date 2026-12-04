/**
 * market-insights/query.js
 *
 * The custom filter engine behind the explorer: any filter combination, any period type, any breakout.
 * Numbers are aggregated in SQL on the mls-history `listing` table (binding HISTORY); rows never come back to
 * the worker. Definitions match market-history/metrics.js (computePeriod) exactly, so a query with no filters
 * returns the same numbers as the precomputed agg_period table. Tests hold the two together.
 *
 * Safety: every request value is checked against a fixed list or pattern and bound as a SQL parameter.
 * The only text put into SQL directly is generated here (dates we built, column names from fixed tables).
 */

import { BadRequest, areaLabel } from './api.js';
import { TYPES } from './metrics-meta.js';

const LIVE = "('Active', 'Active Under Contract', 'Pending')";
const UNSOLD = "('Expired', 'Terminated', 'Withdrawn', 'Canceled')";
const DAY_RE = /^\d{4}-\d{2}-\d{2}$/;
const MONTH_RE = /^\d{4}-\d{2}$/;
const TEXT_RE = /^[A-Za-z0-9 .,'()+&\/#-]{1,80}$/;
const MAX_PERIODS = 160;
const MAX_LIST = 40;

export const SUBTYPES = ['Single Family Residence', 'Low Rise (1-3)', 'Mid Rise (4-7)', 'High Rise (8+)',
    'Villa Attached', 'Villa Detached', 'Townhouse', 'Manufactured Home'];

// Payment assumptions for est. PITI and the affordability index (stated to members under each number).
export const PAYMENT = {
    downPayment: 0.20,      // NAR affordability convention
    taxRate: 0.015,         // property tax, share of price per year (Lee/Collier effective rates run ~1.2–1.8%)
    insuranceRate: 0.010,   // homeowners + wind, share of price per year
    incomeShare: 0.25,      // NAR HAI: P&I may take 25% of gross income
};

// HUD median family income (4-person, used for income limits), by fiscal year. Read from the HUD Income
// Limits Documentation System (huduser.gov .../il{year}/{year}MedCalc.odn) on Dec 4, 2026. FY2026 not yet listed there;
// later years use the newest figure. Lee = Cape Coral-Fort Myers MSA, Collier = Naples(-Immokalee)-Marco Island MSA.
export const HUD_MFI = {
    Lee: { 2019: 67100, 2020: 68700, 2021: 71900, 2022: 83200, 2023: 85900, 2024: 88800, 2025: 92500 },
    Collier: { 2019: 78300, 2020: 82300, 2021: 84300, 2022: 98600, 2023: 100700, 2024: 104300, 2025: 113600 },
    Hendry: { 2019: 46700, 2020: 47400, 2021: 47100, 2022: 50100, 2023: 47800, 2024: 56600, 2025: 62400 },
};

/* ---------------- periods ---------------- */

const pad = n => String(n).padStart(2, '0');
const MONTH_NAMES = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
const iso = d => d.toISOString().slice(0, 10);
const addDays = (s, n) => iso(new Date(Date.parse(`${s}T00:00:00Z`) + n * 86400000));
const lastDay = (y, m) => new Date(Date.UTC(y, m, 0)).getUTCDate();
const isLeap = y => (y % 4 === 0 && y % 100 !== 0) || y % 400 === 0;

export const GRAINS = {
    month: 'Monthly', week: 'Weekly', quarter: 'Quarterly', ytd: 'Year to date', year: 'Full year',
};

/** SQL expression giving the period id of a YYYY-MM-DD column, plus an extra WHERE for YTD. */
function periodSql(grain, col, cutoff) {
    switch (grain) {
        case 'month': return { key: `substr(${col}, 1, 7)`, where: '' };
        case 'quarter': return { key: `substr(${col}, 1, 5) || 'Q' || ((CAST(substr(${col}, 6, 2) AS INTEGER) + 2) / 3)`, where: '' };
        case 'year': return { key: `substr(${col}, 1, 4)`, where: '' };
        case 'ytd': return { key: `substr(${col}, 1, 4)`, where: ` AND substr(${col}, 6, 5) <= '${cutoff}'` };
        case 'week': return { key: `date(${col}, '-' || ((CAST(strftime('%w', ${col}) AS INTEGER) + 6) % 7) || ' days')`, where: '' };
        case 'custom': {  // `cutoff` is the period list: any non-overlapping [a, b] windows, ids sorted by date
            const ps = cutoff;
            return { key: `CASE ${ps.map(p => `WHEN ${col} BETWEEN '${p.a}' AND '${p.b}' THEN '${p.id}'`).join(' ')} END`,
                where: ` AND (${ps.map(p => `${col} BETWEEN '${p.a}' AND '${p.b}'`).join(' OR ')})` };
        }
    }
    throw new BadRequest('unknown period type');
}

/** For inventory: id of the first period whose end is on or after the date (YTD ends are year-cutoff). */
function bucketSql(grain, expr, cutoff) {
    if (grain === 'custom') return `CASE ${cutoff.map(p => `WHEN ${expr} <= '${p.b}' THEN '${p.id}'`).join(' ')} ELSE '9999' END`;
    if (grain !== 'ytd') return periodSql(grain, expr).key;
    return `CASE WHEN substr(${expr}, 6, 5) <= '${cutoff}' THEN substr(${expr}, 1, 4) ELSE CAST(CAST(substr(${expr}, 1, 4) AS INTEGER) + 1 AS TEXT) END`;
}

/**
 * The periods to report, oldest first: [{ id, label, a, b }] with inclusive YYYY-MM-DD bounds.
 * `latest` is the last complete month (YYYY-MM); YTD compares every year up to the same day as its end.
 */
export function buildPeriods(grain, from, to, latest) {
    const out = [];
    const [ly, lm] = latest.split('-').map(Number);
    if (grain === 'month' || grain === 'quarter') {
        if (!MONTH_RE.test(from) || !MONTH_RE.test(to)) throw new BadRequest('from and to must be YYYY-MM');
        let [y, m] = from.split('-').map(Number);
        const [ty, tm] = to.split('-').map(Number);
        if (grain === 'quarter') m = Math.floor((m - 1) / 3) * 3 + 1;
        const step = grain === 'quarter' ? 3 : 1;
        while ((y < ty || (y === ty && m <= tm)) && out.length <= MAX_PERIODS) {
            const em = m + step - 1;
            out.push(grain === 'month'
                ? { id: `${y}-${pad(m)}`, label: `${MONTH_NAMES[m - 1]} ${y}`, a: `${y}-${pad(m)}-01`, b: `${y}-${pad(m)}-${pad(lastDay(y, m))}` }
                : { id: `${y}-Q${(m + 2) / 3}`, label: `Q${(m + 2) / 3} ${y}`, a: `${y}-${pad(m)}-01`, b: `${y}-${pad(em)}-${pad(lastDay(y, em))}` });
            m += step;
            if (m > 12) { m -= 12; y++; }
        }
    } else if (grain === 'year' || grain === 'ytd') {
        const fy = parseInt(String(from).slice(0, 4), 10), ty = parseInt(String(to).slice(0, 4), 10);
        if (!(fy >= 1990 && ty >= fy && ty <= 2100)) throw new BadRequest('from and to must start with a year');
        let cutoff = `${pad(lm)}-${pad(lastDay(ly, lm))}`;
        for (let y = fy; y <= ty && out.length <= MAX_PERIODS; y++) {
            if (grain === 'year') { out.push({ id: String(y), label: String(y), a: `${y}-01-01`, b: `${y}-12-31` }); continue; }
            const c = cutoff === '02-29' && !isLeap(y) ? '02-28' : cutoff;
            out.push({ id: String(y), label: `${y} YTD`, a: `${y}-01-01`, b: `${y}-${c}` });
        }
        if (grain === 'ytd') out.cutoff = cutoff;
    } else if (grain === 'week') {
        if (!DAY_RE.test(from) || !DAY_RE.test(to)) throw new BadRequest('weekly from and to must be YYYY-MM-DD');
        const d = new Date(`${from}T00:00:00Z`);
        let mon = addDays(from, -((d.getUTCDay() + 6) % 7));
        while (mon <= to && out.length <= MAX_PERIODS) {
            out.push({ id: mon, label: `Week of ${MONTH_NAMES[+mon.slice(5, 7) - 1]} ${+mon.slice(8)}, ${mon.slice(0, 4)}`, a: mon, b: addDays(mon, 6) });
            mon = addDays(mon, 7);
        }
    } else throw new BadRequest('unknown period type');
    if (!out.length) throw new BadRequest('no periods in that range');
    if (out.length > MAX_PERIODS) throw new BadRequest(`at most ${MAX_PERIODS} periods per request`);
    return out;
}

/* ---------------- filters ---------------- */

function list(params, name, re = TEXT_RE, split = true) {
    const vals = [];
    for (const raw of params.getAll(name)) for (const v of (split ? raw.split(',') : [raw])) {
        const s = v.trim();
        if (!s) continue;
        if (!re.test(s)) throw new BadRequest(`bad ${name} value`);
        vals.push(s);
    }
    if (vals.length > MAX_LIST) throw new BadRequest(`at most ${MAX_LIST} ${name} values`);
    return [...new Set(vals)];
}

function num(params, name, lo, hi) {
    const v = params.get(name);
    if (v == null || v === '') return null;
    const n = Number(v);
    if (!Number.isFinite(n) || n < lo || n > hi) throw new BadRequest(`${name} must be a number from ${lo} to ${hi}`);
    return n;
}

const RANGES = {
    price: ['price', 0, 1e9], sqft: ['LivingArea', 0, 1e5], beds: ['BedroomsTotal', 0, 50],
    baths: ['BathroomsTotalInteger', 0, 50], year: ['YearBuilt', 1800, 2100], acres: ['LotSizeAcres', 0, 1e5],
};

/** Reads and checks every filter. Returns a plain object (also used for the plain-English summary). */
export function parseFilters(params) {
    const f = {
        county: list(params, 'county', /^(Lee|Collier|Hendry)$/),
        city: list(params, 'city').map(s => s.toUpperCase()),
        zip: list(params, 'zip', /^\d{5}$/),
        sub: list(params, 'sub', TEXT_RE, false).map(s => s.toUpperCase()),
        area: list(params, 'mlsarea', TEXT_RE, false),
        type: list(params, 'type', /^[a-z]+$/).filter(t => t !== 'all'),
        subtype: list(params, 'subtype', TEXT_RE),
        water: list(params, 'water', /^(gulf|nogulf|none)$/),
        newcon: list(params, 'newcon', /^(yes|no)$/),
        pool: list(params, 'pool', /^(yes|no)$/),
        ranges: {},
    };
    for (const t of f.type) if (!(t in TYPES)) throw new BadRequest(`unknown type ${t}`);
    for (const s of f.subtype) if (!SUBTYPES.includes(s)) throw new BadRequest(`unknown subtype ${s}`);
    for (const [k, [, lo, hi]] of Object.entries(RANGES)) {
        const min = num(params, `${k}_min`, lo, hi), max = num(params, `${k}_max`, lo, hi);
        if (min != null || max != null) f.ranges[k] = [min, max];
    }
    return f;
}

/** WHERE fragments + bound values for the filters. `price` is the family's price column. */
function filterSql(f, price) {
    const w = [], b = [];
    const inList = (col, vals) => { if (vals.length) { w.push(`${col} IN (${vals.map(() => '?').join(', ')})`); b.push(...vals); } };
    inList('CountyOrParish', f.county);
    inList('upper(trim(City))', f.city);
    inList('PostalCode', f.zip);
    inList('upper(trim(SubdivisionName))', f.sub);
    inList('MLSAreaMajor', f.area);
    inList('TypeGroup', f.type);
    inList('PropertySubType', f.subtype);
    if (f.water.length) {
        const parts = { gulf: 'GulfAccessYN = 1', nogulf: '(WaterfrontYN = 1 AND coalesce(GulfAccessYN, 0) = 0)', none: '(coalesce(WaterfrontYN, 0) = 0 AND coalesce(GulfAccessYN, 0) = 0)' };
        w.push(`(${f.water.map(x => parts[x]).join(' OR ')})`);
    }
    if (f.newcon.length === 1) w.push(f.newcon[0] === 'yes' ? 'NewConstructionYN = 1' : 'coalesce(NewConstructionYN, 0) = 0');
    if (f.pool.length === 1) w.push(f.pool[0] === 'yes' ? 'PoolPrivateYN = 1' : 'coalesce(PoolPrivateYN, 0) = 0');
    for (const [k, [min, max]] of Object.entries(f.ranges)) {
        const col = k === 'price' ? price : RANGES[k][0];
        if (min != null) { w.push(`${col} >= ?`); b.push(min); }
        if (max != null) { w.push(`${col} <= ?`); b.push(max); }
    }
    if (b.length > 45) throw new BadRequest('too many filter values at once');  // D1 binds at most 100 per query
    return { sql: w.map(x => ` AND ${x}`).join(''), binds: b };
}

const usd = n => n >= 1e6 ? `$${+(n / 1e6).toFixed(2)}M` : `$${Math.round(n / 1000)}K`;

/** "Single family and condo in Naples, $500K–$1M, 3+ beds, Gulf access" */
export function describeFilters(f) {
    const parts = [];
    const types = f.subtype.length ? f.subtype : f.type.map(t => TYPES[t].toLowerCase());
    parts.push(types.length ? types.join(', ') : 'all residential');
    const places = [...f.county.map(c => `${c} County`), ...f.city.map(c => areaLabel(`city:${c}`)), ...f.zip.map(z => `ZIP ${z}`), ...f.area.map(a => `MLS area ${a}`)];
    parts.push(places.length ? `in ${places.join(', ')}` : 'in Lee, Collier & Hendry');
    if (f.sub.length) parts.push(`subdivision ${f.sub.map(s => areaLabel(`city:${s}`)).join(', ')}`);
    const r = f.ranges, rng = (k, fmt, unit) => {
        if (!r[k]) return;
        const [a, b] = r[k];
        parts.push(a != null && b != null ? `${fmt(a)}–${fmt(b)}${unit}` : a != null ? `${fmt(a)}+${unit}` : `up to ${fmt(b)}${unit}`);
    };
    rng('price', usd, ''); rng('beds', String, ' beds'); rng('baths', String, ' baths');
    rng('sqft', n => n.toLocaleString('en-US'), ' sq ft'); rng('acres', String, ' acres'); rng('year', String, ' built');
    if (f.water.length) parts.push(f.water.map(x => ({ gulf: 'Gulf access', nogulf: 'waterfront without Gulf access', none: 'not waterfront' })[x]).join(' or '));
    if (f.newcon.length === 1) parts.push(f.newcon[0] === 'yes' ? 'new construction' : 'resale');
    if (f.pool.length === 1) parts.push(f.pool[0] === 'yes' ? 'private pool' : 'no private pool');
    return parts.join(', ');
}

/* ---------------- breakouts ---------------- */

const SQFT_BANDS = [[0, 1000, 'Under 1,000'], [1000, 1500, '1,000–1,499'], [1500, 2000, '1,500–1,999'], [2000, 2500, '2,000–2,499'], [2500, 3000, '2,500–2,999'], [3000, 4000, '3,000–3,999'], [4000, null, '4,000+']];
const BAND5 = [[0, 300000, 'Under $300K'], [300000, 500000, '$300K–$500K'], [500000, 1000000, '$500K–$1M'], [1000000, 2000000, '$1M–$2M'], [2000000, null, '$2M+']];
const DIST = [[0, 200000], [200000, 300000], [300000, 400000], [400000, 500000], [500000, 600000], [600000, 750000], [750000, 1000000], [1000000, 1500000], [1500000, 2000000], [2000000, 3000000], [3000000, 5000000], [5000000, null]]
    .map(([lo, hi]) => [lo, hi, hi == null ? `${usd(lo)}+` : lo === 0 ? `Under ${usd(hi)}` : `${usd(lo)}–${usd(hi)}`]);
const DOM_BANDS = [[null, 31, '0–30 days'], [31, 61, '31–60 days'], [61, 91, '61–90 days'], [91, 181, '91–180 days'], [181, null, '181+ days']];

/** CASE over [lo, hi) bands; keys are zero-padded indexes so they sort in band order. */
function bandCase(expr, bands) {
    const whens = bands.map(([lo, hi], i) => {
        const c = [lo != null ? `${expr} >= ${lo}` : null, hi != null ? `${expr} < ${hi}` : null].filter(Boolean).join(' AND ');
        return `WHEN ${c} THEN '${pad(i)}'`;
    });
    return `CASE WHEN ${expr} IS NULL THEN 'zz' ${whens.join(' ')} END`;
}
const bandLabels = bands => Object.fromEntries([...bands.map(([, , l], i) => [pad(i), l]), ['zz', 'Not stated']]);
const yesNo = col => `CASE WHEN ${col} = 1 THEN 'yes' WHEN ${col} = 0 THEN 'no' ELSE 'zz' END`;
const YES_NO = { yes: 'Yes', no: 'No', zz: 'Not stated' };
const DAYS_TO_CONTRACT = 'CAST(round(julianday(ContractDate) - julianday(ListingContractDate)) AS INTEGER)';

/**
 * Breakouts: `sql(price)` gives the group expression for a family whose price column is `price`.
 * `closedOnly` breakouts describe a sale, so only sold metrics can be split by them.
 */
export const BREAKOUTS = {
    none: { label: 'None', sql: () => `'all'`, labels: { all: 'All' } },
    type: { label: 'Property type', sql: () => `coalesce(TypeGroup, 'other')`, labels: TYPES },
    subtype: { label: 'Building style', sql: () => `coalesce(PropertySubType, 'Not stated')` },
    county: { label: 'County', sql: () => `coalesce(CountyOrParish, 'Not stated')`, label1: v => `${v} County` },
    city: { label: 'City', sql: () => `coalesce(upper(trim(City)), 'Not stated')`, label1: v => areaLabel(`city:${v}`), top: 10 },
    area: { label: 'MLS area', sql: () => `coalesce(MLSAreaMajor, 'Not stated')`, top: 10 },
    zip: { label: 'ZIP code', sql: () => `coalesce(PostalCode, 'Not stated')`, label1: v => `ZIP ${v}`, top: 10 },
    newcon: { label: 'New construction', sql: () => yesNo('NewConstructionYN'), labels: YES_NO },
    water: { label: 'Waterfront', sql: () => `CASE WHEN GulfAccessYN = 1 THEN 'gulf' WHEN WaterfrontYN = 1 THEN 'nogulf' ELSE 'none' END`,
        labels: { gulf: 'Gulf access', nogulf: 'Waterfront, no Gulf access', none: 'Not waterfront' } },
    pool: { label: 'Private pool', sql: () => yesNo('PoolPrivateYN'), labels: YES_NO },
    beds: { label: 'Bedrooms', sql: () => `CASE WHEN BedroomsTotal IS NULL THEN 'zz' WHEN BedroomsTotal >= 5 THEN '5' ELSE CAST(BedroomsTotal AS TEXT) END`,
        labels: { 0: 'Studio', 1: '1 bed', 2: '2 beds', 3: '3 beds', 4: '4 beds', 5: '5+ beds', zz: 'Not stated' } },
    sqft: { label: 'Square feet', sql: () => bandCase('LivingArea', SQFT_BANDS), labels: bandLabels(SQFT_BANDS) },
    band: { label: 'Price range', sql: p => bandCase(p, BAND5), labels: bandLabels(BAND5) },
    price: { label: 'Price distribution', sql: p => bandCase(p, DIST), labels: bandLabels(DIST) },
    cash: { label: 'Cash sale', closedOnly: true, sql: () => `CASE WHEN SoldFinancingType = 'Cash' THEN 'cash' WHEN SoldFinancingType IS NULL THEN 'zz' ELSE 'financed' END`,
        labels: { cash: 'Cash', financed: 'Financed', zz: 'Not stated' } },
    // vs original list: the MLS resets a closed listing's ListPrice to the sale price, so "above final list" is ~never seen
    premium: { label: 'Close price vs original list', closedOnly: true,
        sql: () => `CASE WHEN OriginalListPrice IS NULL OR OriginalListPrice = 0 THEN 'zz' WHEN ClosePrice > OriginalListPrice THEN 'above' WHEN ClosePrice = OriginalListPrice THEN 'at' ELSE 'below' END`,
        labels: { above: 'Above original list', at: 'At original list', below: 'Below original list', zz: 'Not stated' } },
    dom: { label: 'Days to contract', closedOnly: true, sql: () => `CASE WHEN ContractDate IS NULL OR ListingContractDate IS NULL THEN 'zz' ${DOM_BANDS.map(([lo, hi], i) =>
        `WHEN ${[lo != null ? `${DAYS_TO_CONTRACT} >= ${lo}` : null, hi != null ? `${DAYS_TO_CONTRACT} < ${hi}` : null].filter(Boolean).join(' AND ')} THEN '${pad(i)}'`).join(' ')} END`,
        labels: bandLabels(DOM_BANDS) },
};

/* ---------------- metrics ---------------- */

const median = (src, expr) => `SELECT p, g, AVG(x) AS v FROM (
    SELECT p, g, x, ROW_NUMBER() OVER (PARTITION BY p, g ORDER BY x) AS rn, COUNT(*) OVER (PARTITION BY p, g) AS n
    FROM (SELECT p, g, ${expr} AS x FROM ${src}) WHERE x IS NOT NULL
) WHERE rn IN ((n + 1) / 2, (n + 2) / 2) GROUP BY p, g`;
const days = (a, b) => `CAST(round(julianday(${b}) - julianday(${a})) AS INTEGER)`;
const ratio = (a, b) => `CASE WHEN ${b} IS NOT NULL AND ${b} <> 0 AND ${a} * 1.0 / ${b} BETWEEN 0.5 AND 1.5 THEN ${a} * 1.0 / ${b} END`;

/**
 * Every metric the engine can report. family = which rows it counts; `agg` is a SQL aggregate over that
 * family's CTE, `med` a median expression, `derive` combines other metrics, `rate` needs mortgage rates.
 */
export const QUERY_METRICS = {
    units_sold: { family: 'closed', agg: 'COUNT(*)' },
    median_sold_price: { family: 'closed', med: 'cp' },
    sold_volume: { family: 'closed', agg: 'SUM(cp)' },
    median_sold_ppsf: { family: 'closed', med: 'CASE WHEN la <> 0 THEN cp * 1.0 / la END' },
    median_sold_ppacre: { family: 'closed', med: 'CASE WHEN ac > 0 THEN cp * 1.0 / ac END' },
    avg_sale_to_list: { family: 'closed', agg: `AVG(${ratio('cp', 'lp')})` },
    avg_sale_to_orig: { family: 'closed', agg: `AVG(${ratio('cp', 'op')})` },
    avg_pct_from_list: { family: 'closed', agg: `AVG(CASE WHEN ${ratio('cp', 'lp')} IS NOT NULL THEN (cp - lp) * 1.0 / cp END)` },
    avg_pct_from_orig: { family: 'closed', agg: `AVG(${ratio('cp', 'op')} - 1)` },
    pct_above_list: { family: 'closed', agg: 'SUM(CASE WHEN op <> 0 AND cp > op THEN 1 ELSE 0 END) * 1.0 / COUNT(*)' },
    pct_cash: { family: 'closed', agg: "SUM(CASE WHEN ft = 'Cash' THEN 1 ELSE 0 END) * 1.0 / COUNT(*)" },
    median_days_to_contract: { family: 'closed', med: `CASE WHEN cd IS NOT NULL AND ld IS NOT NULL THEN ${days('ld', 'cd')} END` },
    median_days_escrow: { family: 'closed', med: `CASE WHEN cd IS NOT NULL THEN ${days('cd', 'dd')} END` },
    median_list_to_close: { family: 'closed', med: `CASE WHEN ld IS NOT NULL THEN ${days('ld', 'dd')} END` },
    median_sold_sqft: { family: 'closed', med: 'la' },
    new_listings: { family: 'listed', agg: 'COUNT(*)' },
    median_orig_price: { family: 'listed', med: 'op' },
    pct_distressed: { family: 'listed', agg: 'SUM(CASE WHEN ds THEN 1 ELSE 0 END) * 1.0 / COUNT(*)' },
    new_contracts: { family: 'contracts', agg: 'COUNT(*)' },
    median_dom_contracts: { family: 'contracts', med: `CASE WHEN ld IS NOT NULL THEN ${days('ld', 'cd')} END` },
    unsold: { family: 'unsold', agg: 'COUNT(*)' },
    active_inventory: { family: 'inventory' },
    pending_inventory: { family: 'inventory' },
    // Sales are taken per month (a week, quarter or year is scaled to its monthly average), as Domus does.
    months_supply: { needs: ['active_inventory', 'units_sold'], derive: (m, r, i, mo) => m.units_sold ? m.active_inventory / (m.units_sold / mo) : null },
    absorption_rate: { needs: ['active_inventory', 'units_sold'], derive: (m, r, i, mo) => m.active_inventory ? (m.units_sold / mo) / m.active_inventory : null },
    replenishment_rate: { needs: ['new_listings', 'new_contracts', 'unsold'],
        derive: m => (m.new_contracts || 0) + (m.unsold || 0) ? m.new_listings / ((m.new_contracts || 0) + (m.unsold || 0)) : null },
    mortgage_rate: { rate: true, derive: (m, rate) => rate },
    est_piti: { rate: true, needs: ['median_sold_price'], derive: (m, rate) => piti(m.median_sold_price, rate) },
    hai: { rate: true, needs: ['median_sold_price'], derive: (m, rate, income) => hai(m.median_sold_price, rate, income) },
};

export function monthlyPI(price, rate) {
    if (!price || rate == null) return null;
    const loan = price * (1 - PAYMENT.downPayment), r = rate / 100 / 12;
    return r ? loan * r / (1 - Math.pow(1 + r, -360)) : loan / 360;
}
export function piti(price, rate) {
    const pi = monthlyPI(price, rate);
    return pi == null ? null : pi + price * (PAYMENT.taxRate + PAYMENT.insuranceRate) / 12;
}
export function hai(price, rate, income) {
    const pi = monthlyPI(price, rate);
    if (pi == null || !income) return null;
    return income / (pi * 12 / PAYMENT.incomeShare) * 100;
}

const FAMILY = {
    // "+StandardStatus" keeps SQLite on the close-date index instead of scanning every closed sale by status
    closed: { date: 'CloseDate', price: 'ClosePrice', where: "+StandardStatus = 'Closed' AND ClosePrice IS NOT NULL",
        cols: 'ClosePrice AS cp, ListPrice AS lp, OriginalListPrice AS op, LivingArea AS la, LotSizeAcres AS ac, ListingContractDate AS ld, ContractDate AS cd, CloseDate AS dd, SoldFinancingType AS ft' },
    listed: { date: 'ListingContractDate', price: 'coalesce(OriginalListPrice, ListPrice)', where: '1 = 1',
        cols: 'OriginalListPrice AS op, Distressed AS ds' },
    contracts: { date: 'ContractDate', price: 'ListPrice', where: '1 = 1', cols: 'ListingContractDate AS ld, ContractDate AS cd' },
    unsold: { date: 'OffMarketDate', price: 'ListPrice', where: `coalesce(StandardStatus, '') <> 'Closed' AND MlsStatus IN ${UNSOLD}`, cols: '1 AS one' },
};

/** Expands requested metrics to the stored ones they need, grouped by family. */
function plan(metrics) {
    const all = new Set();
    const add = k => { if (all.has(k)) return; all.add(k); for (const n of QUERY_METRICS[k].needs || []) add(n); };
    metrics.forEach(add);
    const fam = {};
    let rate = false;
    for (const k of all) {
        const m = QUERY_METRICS[k];
        if (m.rate) rate = true;
        if (m.family) (fam[m.family] ||= []).push(k);
    }
    return { all, fam, rate };
}

/** Extra WHERE limiting a wide breakout to the chosen groups. */
function groupSql(ctx, g, f) {
    if (!ctx.groups) return;
    f.sql += ` AND ${g} IN (${ctx.groups.map(() => '?').join(', ')})`;
    f.binds.push(...ctx.groups);
}

/** Biggest groups of a wide breakout (city, ZIP, MLS area) by sales in the range. */
async function topGroups(db, ctx, n) {
    const F = FAMILY.closed;
    const f = filterSql(ctx.filters, F.price);
    const g = ctx.breakout.sql(F.price);
    const { results } = await db.prepare(`SELECT ${g} AS g, COUNT(*) AS n FROM listing
        WHERE Removed = 0 AND ${F.where} AND ${F.date} BETWEEN '${ctx.a}' AND '${ctx.b}'${f.sql}
        GROUP BY 1 ORDER BY n DESC LIMIT ${n + 1}`).bind(...f.binds).all();
    return (results || []).map(r => r.g).filter(x => x !== 'Not stated').slice(0, n);
}

async function runFamily(db, name, keys, ctx) {
    const F = FAMILY[name];
    const ps = periodSql(ctx.grain, F.date, ctx.cutoff);
    const f = filterSql(ctx.filters, F.price);
    const g = ctx.breakout.sql(F.price);
    groupSql(ctx, g, f);
    const aggs = keys.filter(k => QUERY_METRICS[k].agg);
    const meds = keys.filter(k => QUERY_METRICS[k].med);
    const ctes = [`src AS MATERIALIZED (SELECT ${ps.key} AS p, ${g} AS g, ${F.cols} FROM listing
        WHERE Removed = 0 AND ${F.where} AND ${F.date} BETWEEN '${ctx.a}' AND '${ctx.b}'${ps.where}${f.sql})`];
    meds.forEach((k, i) => ctes.push(`m${i} AS (${median('src', QUERY_METRICS[k].med)})`));
    const sql = `WITH ${ctes.join(',\n')}
        SELECT a.p, a.g, a.n_${aggs.length ? ', ' + aggs.map(k => `a.${k}`).join(', ') : ''}${meds.map((k, i) => `, m${i}.v AS ${k}`).join('')}
        FROM (SELECT p, g, COUNT(*) AS n_${aggs.map(k => `, ${QUERY_METRICS[k].agg} AS ${k}`).join('')} FROM src GROUP BY p, g) a
        ${meds.map((k, i) => `LEFT JOIN m${i} ON m${i}.p = a.p AND m${i}.g = a.g`).join('\n')}`;
    const { results } = await db.prepare(sql).bind(...f.binds).all();
    return results || [];
}

/** End-of-period inventory from listing, contract and off-market dates, read in one pass. */
async function runInventory(db, ctx) {
    const f = filterSql(ctx.filters, 'ListPrice');
    const g = ctx.breakout.sql('ListPrice');
    groupSql(ctx, g, f);
    const exit = `CASE WHEN OffMarketDate IS NULL THEN ListingContractDate ELSE max(OffMarketDate, ListingContractDate) END`;
    const pend = `max(ListingContractDate, ContractDate)`;
    // dates before the first period end count from period 0; after the last end, never: clamp both
    const b = e => `CASE WHEN ${e} <= '${ctx.firstEnd}' THEN '0000' WHEN ${e} > '${ctx.b}' THEN '9999' ELSE ${bucketSql(ctx.grain, e, ctx.cutoff)} END`;
    // Two index-friendly halves instead of one OR (which scans every listing): still live, or off the market after period 1
    const cols = `${b('ListingContractDate')} AS kl, CASE WHEN ContractDate IS NULL THEN '9999' ELSE ${b(pend)} END AS kp, ${g} AS g`;
    const sql = `SELECT kl, ke, kp, g, COUNT(*) AS n FROM (
        SELECT ${cols}, '9999' AS ke FROM listing
        WHERE StandardStatus IN ${LIVE} AND Removed = 0 AND +ListingContractDate <= '${ctx.b}'${f.sql}
        UNION ALL
        SELECT ${cols}, ${b(exit)} AS ke FROM listing
        WHERE OffMarketDate > '${ctx.firstEnd}' AND coalesce(+StandardStatus, '') NOT IN ${LIVE} AND Removed = 0 AND +ListingContractDate <= '${ctx.b}'${f.sql}
    ) GROUP BY kl, ke, kp, g`;
    const { results } = await db.prepare(sql).bind(...f.binds, ...f.binds).all();
    const ids = ctx.periods.map(p => p.id), N = ids.length;
    const idx = k => {
        if (k === '0000') return 0; let lo = 0, hi = N; while (lo < hi) { const m = (lo + hi) >> 1; if (ids[m] < k) lo = m + 1; else hi = m; } return lo; };
    const out = new Map();
    for (const r of results || []) {
        let s = out.get(r.g);
        if (!s) out.set(r.g, (s = { inv: new Array(N).fill(0), pend: new Array(N).fill(0) }));
        const il = idx(r.kl), ie = r.ke >= '9999' ? N : idx(r.ke), ip = r.kp >= '9999' ? N : idx(r.kp);
        for (let i = il; i < ie; i++) s.inv[i] += r.n;
        for (let i = Math.max(ip, il); i < ie; i++) s.pend[i] += r.n;
    }
    return out;
}

/** Average 30-year rate per period (FRED MORTGAGE30US, weekly), from the mortgage_rate table. */
async function runRates(db, ctx) {
    const ps = periodSql(ctx.grain, 'week', ctx.cutoff);
    try {
        const { results } = await db.prepare(`SELECT ${ps.key} AS p, AVG(rate) AS v FROM mortgage_rate
            WHERE week BETWEEN '${addDays(ctx.a, -6)}' AND '${ctx.b}'${ps.where} GROUP BY p`).all();
        return new Map((results || []).map(r => [r.p, r.v]));
    } catch { return new Map(); }  // table not created yet
}

/**
 * Runs a query. q = { grain, periods, filters, breakout, metrics, latest, incomes }.
 * Returns { periods, groups: [{ key, label }], values: { groupKey: { metric: [per period] } } }.
 */
/** Months in a period, for monthly rates. A calendar month counts as exactly 1. */
export function monthsIn(grain, p) {
    if (grain === 'month') return 1;
    return ((Date.parse(p.b) - Date.parse(p.a)) / 864e5 + 1) / 30.4375;
}

export async function runQuery(db, q) {
    const breakout = BREAKOUTS[q.breakout || 'none'];
    if (!breakout) throw new BadRequest('unknown breakout');
    for (const k of q.metrics) if (!QUERY_METRICS[k]) throw new BadRequest(`unknown metric: ${k}`);
    if (!q.metrics.length || q.metrics.length > (q.maxMetrics || 8)) throw new BadRequest('ask for 1 to 8 metrics');
    const periods = q.periods;
    const ctx = { grain: q.grain, cutoff: q.grain === 'custom' ? periods : periods.cutoff, filters: q.filters, breakout, periods,
        a: periods[0].a, b: periods[periods.length - 1].b, firstEnd: periods[0].b };
    const { all, fam, rate } = plan(q.metrics);
    if (q.groups && q.groups.length) ctx.groups = q.groups;
    else if (breakout.top) ctx.groups = await topGroups(db, ctx, breakout.top);
    if (ctx.groups && !ctx.groups.length) ctx.groups = ['Not stated'];

    const jobs = [];
    for (const [name, keys] of Object.entries(fam)) {
        if (name === 'inventory') continue;
        if (breakout.closedOnly && name !== 'closed') continue;
        jobs.push(runFamily(db, name, keys, ctx).then(rows => [name, keys, rows]));
    }
    const invJob = fam.inventory && !breakout.closedOnly ? runInventory(db, ctx) : null;
    const rateJob = rate ? runRates(db, ctx) : null;
    const [fams, inv, rates] = await Promise.all([Promise.all(jobs), invJob, rateJob]);
    const ran = new Set(fams.map(([name]) => name));

    const pIndex = new Map(periods.map((p, i) => [p.id, i]));
    const N = periods.length;
    const groups = new Map();  // g -> { stored: { metric: array } }
    const slot = g => {
        let s = groups.get(g);
        if (!s) groups.set(g, (s = {}));
        return s;
    };
    for (const [, keys, rows] of fams) {
        for (const r of rows) {
            const i = pIndex.get(String(r.p));
            if (i == null) continue;
            const s = slot(r.g);
            for (const k of keys) (s[k] ||= new Array(N).fill(null))[i] = r[k];
        }
    }
    if (inv) for (const [g, s] of inv) {
        const t = slot(g);
        t.active_inventory = s.inv.map((n, i) => n - s.pend[i]);
        t.pending_inventory = s.pend;
    }
    // counts are 0, not missing, for periods with no rows
    for (const s of groups.values()) for (const k of all) {
        const m = QUERY_METRICS[k];
        if (ran.has(m.family) && (m.agg === 'COUNT(*)' || m.agg === 'SUM(cp)')) s[k] = (s[k] || new Array(N).fill(null)).map(v => v ?? 0);
    }

    // rank groups and keep the biggest ones for wide breakouts
    const sizeKey = fam.closed ? 'units_sold' : Object.keys(fam).length ? (fam.listed ? 'new_listings' : fam.contracts ? 'new_contracts' : fam.unsold ? 'unsold' : 'active_inventory') : null;
    let keys = [...groups.keys()];
    const size = g => (groups.get(g)[sizeKey] || []).reduce((a, v) => a + (v || 0), 0);
    if (ctx.groups) keys = ctx.groups.filter(g => groups.has(g)).sort((a, b) => size(b) - size(a));
    else keys.sort();
    if (q.breakout === 'none' && !keys.length) { keys = ['all']; slot('all'); }

    const values = {};
    for (const g of keys) {
        const s = groups.get(g), out = {};
        for (const k of q.metrics) {
            const m = QUERY_METRICS[k];
            if (m.family) { out[k] = s[k] || new Array(N).fill(ran.has(m.family) && m.agg === 'COUNT(*)' ? 0 : null); continue; }
            if (breakout.closedOnly && (m.needs || []).some(n => QUERY_METRICS[n].family !== 'closed')) { out[k] = new Array(N).fill(null); continue; }
            out[k] = periods.map((p, i) => {
                const row = {};
                for (const n of m.needs || []) row[n] = s[n] ? s[n][i] : null;
                return m.derive(row, rates ? rates.get(p.id) ?? null : null, incomeFor(q.incomes || HUD_MFI, q.filters, p, q.breakout === 'county' ? g : null), monthsIn(q.grain, p));
            });
        }
        values[g] = out;
    }
    const label = g => breakout.labels?.[g] ?? (breakout.label1 ? breakout.label1(g) : g);
    return {
        grain: q.grain, breakout: q.breakout || 'none',
        periods: periods.map(({ id, label, a, b }) => ({ id, label, a, b })),
        groups: keys.map(g => ({ key: g, label: g === 'Not stated' || g === 'zz' ? 'Not stated' : label(g) })),
        values,
        rates: rates ? periods.map(p => rates.get(p.id) ?? null) : null,
        skipped: breakout.closedOnly ? Object.keys(fam).filter(f => f !== 'closed') : [],
    };
}

/**
 * Median family income for the HAI: the group's county when broken out by county, else the one county the
 * filter names, else Lee (the largest market). The help text says so.
 */
function incomeFor(incomes, filters, p, groupCounty) {
    const year = p.b.slice(0, 4);
    const county = groupCounty && incomes[groupCounty] ? groupCounty : filters.county.length === 1 ? filters.county[0] : 'Lee';
    const byYear = incomes[county] || {};
    const ys = Object.keys(byYear).sort();
    if (!ys.length) return null;
    const y = ys.filter(x => x <= year).pop() || ys[0];
    return byYear[y];
}

/** Parses /api/market/query parameters into a runQuery request. */
export function parseQuery(params, latest) {
    const grain = params.get('grain') || 'month';
    if (!GRAINS[grain]) throw new BadRequest('unknown period type');
    const shift = (m, n) => { const [y, mm] = m.split('-').map(Number); const d = new Date(Date.UTC(y, mm - 1 + n, 1)); return d.toISOString().slice(0, 7); };
    const defaults = {
        month: [shift(latest, -23), latest], quarter: [shift(latest, -35), latest],
        year: [String(+latest.slice(0, 4) - 7), String(+latest.slice(0, 4) - (latest.endsWith('-12') ? 0 : 1))],
        ytd: [String(+latest.slice(0, 4) - 7), latest.slice(0, 4)],
        week: [addDays(`${latest}-${pad(lastDay(...latest.split('-').map(Number)))}`, -7 * 25), `${latest}-${pad(lastDay(...latest.split('-').map(Number)))}`],
    }[grain];
    const periods = buildPeriods(grain, params.get('from') || defaults[0], params.get('to') || defaults[1], latest);
    const metrics = (params.get('metrics') || 'median_sold_price').split(',').filter(Boolean);
    const groups = params.getAll('group').flatMap(v => v.split('|')).filter(v => TEXT_RE.test(v)).slice(0, 12);
    return { grain, periods, filters: parseFilters(params), breakout: params.get('breakout') || 'none', metrics, groups };
}

/* ---------------- listings behind a data point ---------------- */

// Which rows a metric counts, for the drill-down. Derived metrics show the sales they are built on.
const DRILL_FAMILY = {
    months_supply: 'inventory_active', absorption_rate: 'closed', replenishment_rate: 'listed',
    mortgage_rate: 'closed', est_piti: 'closed', hai: 'closed',
    active_inventory: 'inventory_active', pending_inventory: 'inventory_pending',
};
const DRILL_COLS = `ListingId, StandardStatus, MlsStatus, PropertySubType, City, PostalCode, SubdivisionName,
    BedroomsTotal, BathroomsTotalInteger, LivingArea, LotSizeAcres, YearBuilt, ListPrice, OriginalListPrice, ClosePrice,
    ListingContractDate, ContractDate, CloseDate, OffMarketDate, SoldFinancingType, GulfAccessYN, WaterfrontYN, PoolPrivateYN, NewConstructionYN, Distressed`;
const DRILL_LIMIT = 500;

/**
 * The listings counted in one data point: same filters, the period [a, b], optionally one breakout group.
 * Members only (the worker never serves this to embeds). At most 500 rows; `total` says how many there are.
 */
export async function getPointListings(db, params) {
    const metric = params.get('metric') || 'median_sold_price';
    if (!QUERY_METRICS[metric]) throw new BadRequest(`unknown metric: ${metric}`);
    const a = params.get('a'), b = params.get('b');
    if (!DAY_RE.test(a || '') || !DAY_RE.test(b || '') || a > b || Date.parse(b) - Date.parse(a) > 366 * 86400000) throw new BadRequest('a and b must be a date range of a year or less');
    const breakout = BREAKOUTS[params.get('breakout') || 'none'];
    if (!breakout) throw new BadRequest('unknown breakout');
    const group = params.get('group');
    if (group != null && !TEXT_RE.test(group)) throw new BadRequest('bad group');
    const filters = parseFilters(params);
    const fam = DRILL_FAMILY[metric] || QUERY_METRICS[metric].family;

    let where, price, order;
    if (fam === 'inventory_active' || fam === 'inventory_pending') {
        price = 'ListPrice';
        where = `Removed = 0 AND ListingContractDate <= '${b}' AND (StandardStatus IN ${LIVE} OR OffMarketDate > '${b}')
            AND ${fam === 'inventory_pending' ? `ContractDate <= '${b}'` : `(ContractDate IS NULL OR ContractDate > '${b}')`}`;
        order = 'ListPrice DESC';
    } else {
        const F = FAMILY[fam];
        price = F.price;
        where = `Removed = 0 AND ${F.where} AND ${F.date} BETWEEN '${a}' AND '${b}'`;
        order = `${F.date} DESC, ${F.price} DESC`;
    }
    const f = filterSql(filters, price);
    if (group != null && breakout !== BREAKOUTS.none) {
        if (breakout.closedOnly && fam !== 'closed') throw new BadRequest('that breakout only splits sales');
        f.sql += ` AND ${breakout.sql(price)} = ?`;
        f.binds.push(group);
    }
    const [{ results }, cnt] = await Promise.all([
        db.prepare(`SELECT ${DRILL_COLS} FROM listing WHERE ${where}${f.sql} ORDER BY ${order} LIMIT ${DRILL_LIMIT}`).bind(...f.binds).all(),
        db.prepare(`SELECT COUNT(*) AS n FROM listing WHERE ${where}${f.sql}`).bind(...f.binds).first(),
    ]);
    const kind = { closed: 'sold', listed: 'listed', contracts: 'went under contract', unsold: 'came off the market unsold',
        inventory_active: 'were active', inventory_pending: 'were under contract' }[fam];
    return { metric, family: fam, kind, a, b, total: cnt?.n ?? 0, limit: DRILL_LIMIT, summary: describeFilters(filters), listings: results || [] };
}

/* ---------------- year vs year ---------------- */

export const YOY_WINDOWS = { ytd: 'Year to date', '12m': 'Last 12 months', '3m': 'Last 3 months', '1m': 'Last month' };
export const YOY_METRICS = ['new_listings', 'new_contracts', 'units_sold', 'pct_cash', 'unsold', 'median_sold_price',
    'median_days_to_contract', 'avg_sale_to_orig', 'months_supply', 'active_inventory'];

const backYear = d => { const y = +d.slice(0, 4) - 1, md = d.slice(5); return `${y}-${md === '02-29' ? '02-28' : md}`; };
const rangeLabel = (a, b) => {
    const m = d => MONTH_NAMES[+d.slice(5, 7) - 1];
    return a.slice(0, 7) === b.slice(0, 7) ? `${m(a)} ${a.slice(0, 4)}` : a.slice(0, 4) === b.slice(0, 4) ? `${m(a)}–${m(b)} ${b.slice(0, 4)}` : `${m(a)} ${a.slice(0, 4)}–${m(b)} ${b.slice(0, 4)}`;
};

/** This window and the same window a year earlier, ending with the last complete month. */
export function yoyWindows(win, latest) {
    if (!YOY_WINDOWS[win]) throw new BadRequest('unknown window');
    const [y, m] = latest.split('-').map(Number);
    const b = `${latest}-${pad(lastDay(y, m))}`;
    const back = { ytd: null, '12m': 11, '3m': 2, '1m': 0 }[win];
    const a = back == null ? `${y}-01-01` : (() => { const d = new Date(Date.UTC(y, m - 1 - back, 1)); return iso(d); })();
    const cur = { id: '2', a, b, label: rangeLabel(a, b) };
    const pa = backYear(a), pb = backYear(b) === `${y - 1}-02-28` && m === 2 ? `${y - 1}-02-${pad(lastDay(y - 1, 2))}` : backYear(b);
    const prev = { id: '1', a: pa, b: pb, label: rangeLabel(pa, pb) };
    return [prev, cur];
}

/** Counts by week of the window (week 0 = the window's first 7 days) for each window. */
async function weeklyCounts(db, filters, windows, family) {
    const F = FAMILY[family];
    const f = filterSql(filters, F.price);
    const d = F.date;
    const w = `CASE ${windows.map(p => `WHEN ${d} BETWEEN '${p.a}' AND '${p.b}' THEN '${p.id}'`).join(' ')} END`;
    const start = `CASE ${windows.map(p => `WHEN ${d} BETWEEN '${p.a}' AND '${p.b}' THEN '${p.a}'`).join(' ')} END`;
    const { results } = await db.prepare(`SELECT ${w} AS w, CAST((julianday(${d}) - julianday(${start})) / 7 AS INTEGER) AS wk, COUNT(*) AS n
        FROM listing WHERE Removed = 0 AND ${F.where} AND (${windows.map(p => `${d} BETWEEN '${p.a}' AND '${p.b}'`).join(' OR ')})${f.sql}
        GROUP BY 1, 2`).bind(...f.binds).all();
    const weeks = Math.ceil((Date.parse(windows[1].b) - Date.parse(windows[1].a) + 86400000) / (7 * 86400000));
    const out = { '1': new Array(weeks).fill(0), '2': new Array(weeks).fill(0) };
    for (const r of results || []) if (out[r.w] && r.wk < weeks) out[r.w][r.wk] += r.n;
    return out;
}

/** Everything the year-vs-year page shows: headline metrics for both windows and weekly flows. */
export async function getYoy(db, params, latest) {
    const win = params.get('window') || 'ytd';
    const windows = yoyWindows(win, latest);
    const filters = parseFilters(params);
    const periods = windows.slice();
    const [main, ...weekly] = await Promise.all([
        runQuery(db, { grain: 'custom', periods, filters, breakout: 'none', metrics: YOY_METRICS, maxMetrics: YOY_METRICS.length }),
        ...['listed', 'contracts', 'closed'].map(fam => weeklyCounts(db, filters, windows, fam)),
    ]);
    const v = main.values.all || {};
    const values = Object.fromEntries(YOY_METRICS.map(k => [k, { prev: v[k]?.[0] ?? null, cur: v[k]?.[1] ?? null }]));
    // months of supply over a window = active at its end ÷ average monthly sales in it
    const months = w => (+w.b.slice(0, 4) - +w.a.slice(0, 4)) * 12 + (+w.b.slice(5, 7) - +w.a.slice(5, 7)) + 1;
    for (const [k, w] of [['prev', windows[0]], ['cur', windows[1]]]) {
        const u = values.units_sold[k], act = values.active_inventory[k];
        values.months_supply[k] = u ? act / (u / months(w)) : null;
    }
    const wk = (o) => ({ prev: o['1'], cur: o['2'] });
    return {
        window: win, windowLabel: YOY_WINDOWS[win], windows: YOY_WINDOWS,
        prev: windows[0], cur: windows[1], summary: describeFilters(filters), values,
        weekly: { new_listings: wk(weekly[0]), new_contracts: wk(weekly[1]), units_sold: wk(weekly[2]) },
    };
}

/* ---------------- API ---------------- */

/** Filter choices: cities, ZIPs and MLS areas with sales in the last two years (cleaned, no stray places). */
export async function getLists(db, latest) {
    const from = `${+latest.slice(0, 4) - 2}${latest.slice(4)}-01`;
    const q = async (expr) => (await db.prepare(`SELECT ${expr} AS v, COUNT(*) AS n FROM listing
        WHERE Removed = 0 AND StandardStatus = 'Closed' AND CloseDate >= ? AND ${expr} IS NOT NULL GROUP BY 1 HAVING n >= 5 ORDER BY 1`).bind(from).all()).results || [];
    let areas = [];
    try { areas = await q('MLSAreaMajor'); } catch { /* column not migrated yet */ }
    const [cities, zips] = await Promise.all([q('upper(trim(City))'), q('PostalCode')]);
    return {
        cities: cities.map(r => ({ value: r.v, label: areaLabel(`city:${r.v}`), sales: r.n })),
        zips: zips.filter(r => /^\d{5}$/.test(r.v)).map(r => ({ value: r.v, label: r.v, sales: r.n })),
        areas: areas.map(r => ({ value: r.v, label: r.v, sales: r.n })),
        subtypes: SUBTYPES, types: TYPES, grains: GRAINS,
        breakouts: Object.fromEntries(Object.entries(BREAKOUTS).map(([k, b]) => [k, { label: b.label, closedOnly: !!b.closedOnly }])),
        mortgageRateNote: 'Freddie Mac PMMS via FRED (MORTGAGE30US)',
    };
}

/** Subdivision search for the filter box (2+ characters, top 20 by sales). */
export async function searchSubdivisions(db, text) {
    const t = String(text || '').trim().toUpperCase();
    if (t.length < 2 || !TEXT_RE.test(t)) return { results: [] };
    const like = `%${t.replace(/[\\%_]/g, c => '\\' + c)}%`;
    const { results } = await db.prepare(`SELECT upper(trim(SubdivisionName)) AS v, COUNT(*) AS n FROM listing
        WHERE Removed = 0 AND upper(SubdivisionName) LIKE ? ESCAPE '\\' GROUP BY 1 ORDER BY n DESC LIMIT 20`).bind(like).all();
    return { results: (results || []).map(r => ({ value: r.v, label: areaLabel(`city:${r.v}`), listings: r.n })) };
}

/** Routes /api/market/query, /lists, /subdivisions and /listings. Returns null for other paths. */
/* ---------------- one-page report (Market Review, Infographic) ---------------- */

export const REPORT_METRICS = ['median_sold_price', 'units_sold', 'median_days_to_contract', 'avg_sale_to_list',
    'median_sold_ppsf', 'new_listings', 'active_inventory', 'months_supply'];
const PER_YEAR = { month: 12, quarter: 4, week: 52, ytd: 1, year: 1 };
const SPARK = 13;

/** The report period (latest complete one by default) and the range to fetch for its sparkline and last-year value. */
export function reportRange(grain, period, latest) {
    const shift = (m, n) => { const [y, mm] = m.split('-').map(Number); const d = new Date(Date.UTC(y, mm - 1 + n, 1)); return d.toISOString().slice(0, 7); };
    const monthEnd = `${latest}-${pad(lastDay(...latest.split('-').map(Number)))}`;
    if (grain === 'month') {
        const to = MONTH_RE.test(period || '') && period <= latest ? period : latest;
        return { from: shift(to, -(SPARK - 1)), to };
    }
    if (grain === 'quarter') {
        let to = MONTH_RE.test(period || '') && period <= latest ? period : latest;
        const [y, m] = to.split('-').map(Number);
        to = `${y}-${pad(Math.floor((m - 1) / 3) * 3 + 1)}`;
        if (shift(to, 2) > latest) to = shift(to, -3);  // whole quarters only
        return { from: shift(to, -3 * (SPARK - 1)), to };
    }
    if (grain === 'week') {
        // weeks run Monday to Sunday; the latest is the last one that ends by the end of the latest month
        let to = DAY_RE.test(period || '') && period <= monthEnd ? period : monthEnd;
        const d = new Date(`${to}T00:00:00Z`);
        to = addDays(to, -((d.getUTCDay() + 6) % 7));
        if (addDays(to, 6) > monthEnd) to = addDays(to, -7);
        return { from: addDays(to, -7 * PER_YEAR.week), to };
    }
    const ly = +latest.slice(0, 4), lastYear = grain === 'year' && !latest.endsWith('-12') ? ly - 1 : ly;
    const y = /^\d{4}$/.test(period || '') && +period <= lastYear && +period >= 2019 ? +period : lastYear;
    return { from: String(Math.max(2018, y - (SPARK - 1))), to: String(y) };
}

export async function getReport(db, params, latest) {
    const grain = params.get('grain') || 'month';
    if (!PER_YEAR[grain]) throw new BadRequest('unknown period type');
    const { from, to } = reportRange(grain, params.get('period'), latest);
    const periods = buildPeriods(grain, from, to, latest);
    const filters = parseFilters(params);
    const r = await runQuery(db, { grain, periods, filters, breakout: 'none', metrics: REPORT_METRICS, groups: [] });
    const vals = r.values[r.groups[0].key];
    const n = periods.length, i = n - 1, step = PER_YEAR[grain];
    const at = j => j >= 0 && j < n ? periods[j] : null;
    const metrics = {};
    for (const k of REPORT_METRICS) {
        const v = vals[k];
        metrics[k] = { cur: v[i], prev: i >= 1 ? v[i - 1] : null, ly: i >= step ? v[i - step] : null, spark: v.slice(-SPARK) };
    }
    const strip = p => p && { id: p.id, label: p.label, a: p.a, b: p.b };
    return {
        grain, summary: describeFilters(filters), metrics,
        period: strip(at(i)), prev: grain === 'ytd' || grain === 'year' ? null : strip(at(i - 1)), ly: strip(at(i - step)),
        spark: periods.slice(-SPARK).map(strip),
    };
}

export async function handleExplore(db, url, latest) {
    const path = url.pathname.replace(/^\/api\/market\/?/, '');
    if (path === 'query') {
        const q = parseQuery(url.searchParams, latest);
        const out = await runQuery(db, q);
        out.summary = describeFilters(q.filters);
        return out;
    }
    if (path === 'lists') return getLists(db, latest);
    if (path === 'subdivisions') return searchSubdivisions(db, url.searchParams.get('q'));
    if (path === 'listings') return getPointListings(db, url.searchParams);
    if (path === 'yoy') return getYoy(db, url.searchParams, latest);
    if (path === 'report') return getReport(db, url.searchParams, latest);
    return null;
}
