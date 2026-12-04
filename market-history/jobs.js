/**
 * market-history/jobs.js
 *
 * Jobs the single Bridge sync worker runs against the market-history D1 database (binding HISTORY).
 * Only writeHistoryPage and markRemoved take Bridge data; the nightly jobs read D1 and make no Bridge calls.
 */

import { historyStatements } from './history.js';
import { computePeriod, computeSnapshot, monthRange, weekRange, LIVE_STATUSES, PERIOD_ROWS_SQL } from './metrics.js';

const BATCH = 50;
export const AGG_COLUMNS = [
    'units_sold', 'median_sold_price', 'sold_volume', 'median_sold_ppsf', 'avg_sale_to_list', 'avg_sale_to_orig',
    'pct_above_list', 'pct_cash', 'median_days_to_contract', 'median_days_escrow', 'median_list_to_close',
    'median_sold_sqft', 'new_listings', 'median_orig_price', 'pct_distressed', 'new_contracts', 'median_dom_contracts',
    'unsold', 'active_inventory', 'pending_inventory', 'months_supply', 'absorption_rate',
];

async function runBatches(db, statements) {
    for (let i = 0; i < statements.length; i += BATCH) await db.batch(statements.slice(i, i + BATCH));
    return statements.length;
}

/** Upserts the history rows from one page of Bridge Property records (any status). Returns rows written. */
export async function writeHistoryPage(db, records) {
    return runBatches(db, historyStatements(db, records));
}

/**
 * Nightly removal check: `liveKeys` = every ListingKey Bridge reports as Active, Active Under Contract or Pending.
 * Live rows here that Bridge no longer has are flagged Removed (kept for audit, left out of every metric).
 */
export async function markRemoved(db, liveKeys) {
    const keys = liveKeys instanceof Set ? liveKeys : new Set(liveKeys);
    if (keys.size === 0) return 0; // an empty answer from Bridge is a failure, never "everything was removed"
    const { results } = await db.prepare(
        `SELECT ListingKey FROM listing WHERE Removed = 0 AND StandardStatus IN (${[...LIVE_STATUSES].map(() => '?').join(', ')})`
    ).bind(...LIVE_STATUSES).all();
    const gone = (results || []).map(r => r.ListingKey).filter(k => !keys.has(k));
    const stmts = [];
    for (let i = 0; i < gone.length; i += BATCH) {
        const chunk = gone.slice(i, i + BATCH);
        stmts.push(db.prepare(`UPDATE listing SET Removed = 1 WHERE ListingKey IN (${chunk.map(() => '?').join(', ')})`).bind(...chunk));
    }
    await runBatches(db, stmts);
    return gone.length;
}

async function periodRows(db, a, b) {
    const { results } = await db.prepare(PERIOD_ROWS_SQL).bind(a, b, a, b, a, b, a, b, b, b).all();
    return results || [];
}

async function writeAggregates(db, grain, period, metrics) {
    const now = new Date().toISOString();
    const sql = `INSERT OR REPLACE INTO agg_period (grain, period, seg, ${AGG_COLUMNS.join(', ')}, computed_at)
        VALUES (?, ?, ?, ${AGG_COLUMNS.map(() => '?').join(', ')}, ?)`;
    const stmts = [db.prepare('DELETE FROM agg_period WHERE grain = ? AND period = ?').bind(grain, period)];
    for (const [seg, m] of metrics) stmts.push(db.prepare(sql).bind(grain, period, seg, ...AGG_COLUMNS.map(c => m[c] ?? null), now));
    return runBatches(db, stmts) - 1;
}

/** Recomputes one month (YYYY-MM) for every segment. */
export async function runMonthlyAggregates(db, period) {
    const [a, b] = monthRange(period);
    return writeAggregates(db, 'month', period, computePeriod(await periodRows(db, a, b), a, b));
}

/** Weekly numbers skip ZIP segments: a week of one ZIP is mostly noise, and it would double the table. */
export function weeklySegments(metrics) {
    return new Map([...metrics].filter(([seg]) => !seg.startsWith('zip:')));
}

/** Recomputes the Monday-to-Sunday week containing `date` (YYYY-MM-DD). */
export async function runWeeklyAggregates(db, date) {
    const [a, b] = weekRange(date);
    return writeAggregates(db, 'week', a, weeklySegments(computePeriod(await periodRows(db, a, b), a, b)));
}

/** Records today's inventory per segment from current statuses. */
export async function runDailySnapshot(db, snapDate) {
    const { results } = await db.prepare(
        `SELECT * FROM listing WHERE Removed = 0 AND StandardStatus IN ('Active', 'Active Under Contract', 'Pending')`
    ).all();
    const snap = computeSnapshot(results || []);
    const stmts = [];
    for (const [seg, s] of snap) {
        stmts.push(db.prepare('INSERT OR REPLACE INTO inventory_daily (snap_date, seg, active, pending, median_list_price) VALUES (?, ?, ?, ?, ?)')
            .bind(snapDate, seg, s.active, s.pending, s.median_list_price));
    }
    return runBatches(db, stmts);
}

/** Nightly: snapshot today, then this and last month, then this and last week. `now` = Date. */
export async function runNightly(db, now = new Date()) {
    const today = now.toISOString().slice(0, 10);
    const thisMonth = today.slice(0, 7);
    const lastMonth = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth() - 1, 1)).toISOString().slice(0, 7);
    const lastWeekDay = new Date(now.getTime() - 7 * 86400000).toISOString().slice(0, 10);
    const result = {
        snapshot: await runDailySnapshot(db, today),
        months: { [lastMonth]: await runMonthlyAggregates(db, lastMonth), [thisMonth]: await runMonthlyAggregates(db, thisMonth) },
        weeks: { [weekRange(lastWeekDay)[0]]: await runWeeklyAggregates(db, lastWeekDay), [weekRange(today)[0]]: await runWeeklyAggregates(db, today) },
    };
    await db.prepare(`INSERT OR REPLACE INTO sync_state (job, cursor, last_run, last_rows, last_result) VALUES ('nightly', ?, ?, ?, 'success')`)
        .bind(today, now.toISOString(), result.snapshot).run();
    return result;
}

/**
 * Counts Bridge calls per hour and job. Returns false (and counts nothing) when the call would pass `dailyCap`,
 * so a runaway query stops instead of burning the shared allowance.
 */
export async function takeApiCall(db, job, dailyCap, now = new Date()) {
    const hour = now.toISOString().slice(0, 13);
    const row = await db.prepare('SELECT COALESCE(SUM(calls), 0) AS n FROM api_usage WHERE substr(hour, 1, 10) = ?').bind(hour.slice(0, 10)).first();
    if ((row?.n || 0) >= dailyCap) return false;
    await db.prepare('INSERT INTO api_usage (hour, job, calls) VALUES (?, ?, 1) ON CONFLICT(hour, job) DO UPDATE SET calls = calls + 1')
        .bind(hour, job).run();
    return true;
}

export const FRED_RATE_URL = 'https://fred.stlouisfed.org/graph/fredgraph.csv?id=MORTGAGE30US';

/** Parses FRED's CSV ("observation_date,MORTGAGE30US" then "2026-11-26,6.21"). Skips "." (missing) rows. */
export function parseFredCsv(text) {
    const out = [];
    for (const line of String(text).split(/\r?\n/).slice(1)) {
        const [d, v] = line.split(',');
        const rate = Number(v);
        if (/^\d{4}-\d{2}-\d{2}$/.test(d) && Number.isFinite(rate) && rate > 0 && rate < 30) out.push([d, rate]);
    }
    return out;
}

/**
 * Refreshes the weekly 30-year rate from FRED (one small public request; not Bridge).
 * Keeps the last 10 years. Returns rows written; an empty or failed answer changes nothing.
 */
export async function updateMortgageRates(db, fetchFn = fetch) {
    const res = await fetchFn(FRED_RATE_URL, { headers: { 'User-Agent': 'market-insights' } });
    if (!res.ok) throw new Error(`FRED ${res.status}`);
    const cutoff = `${new Date().getUTCFullYear() - 10}-01-01`;
    const rows = parseFredCsv(await res.text()).filter(([d]) => d >= cutoff);
    if (!rows.length) return 0;
    return runBatches(db, rows.map(([d, r]) => db.prepare('INSERT OR REPLACE INTO mortgage_rate (week, rate) VALUES (?, ?)').bind(d, r)));
}
