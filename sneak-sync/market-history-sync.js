/**
 * sneak-sync/market-history-sync.js
 *
 * Feeds the market-history database (binding HISTORY) from the pulls sneak-idx-sync already makes,
 * so Market Insights adds no Bridge calls of its own except a small catch-up after a failed history write.
 *
 * With no HISTORY binding every function here is a no-op, so staging and tests run unchanged.
 * A history failure never fails the listing sync: the missed time window is recorded and the nightly
 * job pulls just that window again.
 */

import { BRIDGE_PROPERTY_ENDPOINT, fetchBridgeOData } from './bridge.js';
import { HISTORY_SELECT_FIELDS, HISTORY_COUNTIES } from '../market-history/history.js';
import { writeHistoryPage, markRemoved, runNightly, updateMortgageRates } from '../market-history/jobs.js';

const CATCH_UP_MAX_PAGES = 50;   // 10,000 records; a normal day changes about 2,800 in the three counties and beyond
const PAGE = 200;

async function recordGap(db, fromTs) {
    await db.prepare(`INSERT INTO sync_state (job, cursor, last_run, last_result) VALUES ('history_gap', ?, ?, 'pending')
        ON CONFLICT(job) DO UPDATE SET
            cursor = CASE WHEN sync_state.cursor IS NULL OR excluded.cursor < sync_state.cursor THEN excluded.cursor ELSE sync_state.cursor END,
            last_run = excluded.last_run, last_result = 'pending'`).bind(fromTs, new Date().toISOString()).run();
}

/**
 * Writes one page of Bridge records (any status) to history. `fromTs` = the pull's lower ModificationTimestamp bound,
 * recorded as a gap if the write fails. Returns rows written, or 0.
 */
export async function writeHistorySafely(env, records, fromTs) {
    if (!env?.HISTORY) return 0;
    try {
        return await writeHistoryPage(env.HISTORY, records);
    } catch (err) {
        console.error(JSON.stringify({ job: 'market_history', status: 'write_failure', fromTs, error: err.message }));
        if (fromTs) {
            try { await recordGap(env.HISTORY, fromTs); } catch (e) { console.error('[HISTORY GAP RECORD ERROR]:', e.message); }
        }
        return 0;
    }
}

/** After a successful reconciliation: flag history listings Bridge no longer reports as live. */
export async function markHistoryRemovedSafely(env, liveKeys) {
    if (!env?.HISTORY) return 0;
    try {
        return await markRemoved(env.HISTORY, liveKeys);
    } catch (err) {
        console.error(JSON.stringify({ job: 'market_history', status: 'removal_failure', error: err.message }));
        return 0;
    }
}

export const CATCH_UP_FILTER_BASE = [
    "OriginatingSystemKey eq 'bsaor'",
    "PropertyType eq 'Residential'",
    `(${[...HISTORY_COUNTIES].map(c => `CountyOrParish eq '${c}'`).join(' or ')})`,
].join(' and ');

/** Re-pulls a recorded gap window (history counties only), oldest first, at most CATCH_UP_MAX_PAGES calls. */
export async function catchUpHistoryGap(env) {
    const gap = await env.HISTORY.prepare("SELECT cursor FROM sync_state WHERE job = 'history_gap' AND last_result = 'pending'").first();
    if (!gap?.cursor) return { pages: 0, rows: 0 };
    let from = gap.cursor, pages = 0, rows = 0, skip = 0, last = null;
    const upper = new Date().toISOString();
    while (pages < CATCH_UP_MAX_PAGES) {
        pages++;
        const data = await fetchBridgeOData(BRIDGE_PROPERTY_ENDPOINT, {
            '$filter': `${CATCH_UP_FILTER_BASE} and ModificationTimestamp ge ${from} and ModificationTimestamp lt ${upper}`,
            '$select': HISTORY_SELECT_FIELDS.join(','),
            '$orderby': 'ModificationTimestamp asc,ListingKey asc',
            '$top': PAGE,
            '$skip': skip || undefined,
        }, env);
        const value = data.value || [];
        rows += await writeHistoryPage(env.HISTORY, value);
        if (value.length) last = value.at(-1).ModificationTimestamp;
        if (value.length < PAGE) {
            await env.HISTORY.prepare("UPDATE sync_state SET cursor = NULL, last_run = ?, last_rows = ?, last_result = 'caught_up' WHERE job = 'history_gap'")
                .bind(new Date().toISOString(), rows).run();
            return { pages, rows, done: true };
        }
        skip += PAGE;
    }
    // Out of pages for tonight: move the gap start forward to the newest record written; tomorrow continues from there.
    if (last) await env.HISTORY.prepare("UPDATE sync_state SET cursor = ?, last_run = ?, last_rows = ? WHERE job = 'history_gap'")
        .bind(last, new Date().toISOString(), rows).run();
    return { pages, rows, done: false };
}

/** Nightly: catch up any gap, then snapshot and aggregates. Never throws into the cron. */
export async function runMarketHistoryNightly(env, now = new Date()) {
    if (!env?.HISTORY) return { status: 'skipped', reason: 'no HISTORY binding' };
    const out = { job: 'market_history_nightly', startedAt: now.toISOString() };
    try {
        out.catchUp = await catchUpHistoryGap(env);
    } catch (err) {
        out.catchUpError = err.message;
    }
    try {
        out.nightly = await runNightly(env.HISTORY, now);
        out.status = 'success';
    } catch (err) {
        out.status = 'failure';
        out.error = err.message;
    }
    try {
        out.mortgageRates = await updateMortgageRates(env.HISTORY);
    } catch (err) {
        out.mortgageRatesError = err.message;  // the overlay just shows the last rates we have
    }
    (out.status === 'success' ? console.log : console.error)(JSON.stringify(out));
    return out;
}
