#!/usr/bin/env node
/**
 * One-time backfill of the market-history `listing` table from Bridge (run from a laptop).
 *
 * Pulls residential listings in Lee, Collier and Hendry listed since --since (plus everything live now) through the
 * Bridge replication endpoint, 2,000 records a call, and writes SQL files for `wrangler d1 execute --file`.
 * About 320 calls for 2018 to today. Resumable: progress is saved after every call.
 *
 *   source ~/.bridge_env
 *   node scripts/backfill-market-history.mjs --out backfill-out --count-only      # 1 call: how many records
 *   node scripts/backfill-market-history.mjs --out backfill-out                   # the pull
 *   node scripts/backfill-market-history.mjs --out backfill-out --sqlite check.db # also load a local SQLite copy
 *   for f in backfill-out/*.sql; do npx wrangler d1 execute mls-history --remote --file "$f"; done
 *
 * The token goes in an Authorization header, never in a URL, a file or the log.
 */
import { mkdirSync, writeFileSync, readFileSync, existsSync, readdirSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { execFileSync } from 'node:child_process';
import { HISTORY_SELECT_FIELDS, HISTORY_COUNTIES, isHistoryRecord, toHistoryRow, historyInsertSql } from '../market-history/history.js';

const args = Object.fromEntries(process.argv.slice(2).reduce((acc, a, i, all) => {
    if (a.startsWith('--')) acc.push([a.slice(2), all[i + 1] && !all[i + 1].startsWith('--') ? all[i + 1] : true]);
    return acc;
}, []));
const OUT = args.out;
const SINCE = args.since || '2017-01-01'; // a year before 2018 so early-2018 inventory is complete
const MAX_CALLS = args['max-calls'] === undefined ? 450 : Number(args['max-calls']);
const ROWS_PER_FILE = Number(args['rows-per-file'] || 5000);
const TOKEN = process.env.BRIDGE_TOKEN;
const DATASET = process.env.BRIDGE_DATASET || 'bsaor';
if (!OUT || !TOKEN) {
    console.error('usage: source ~/.bridge_env && node scripts/backfill-market-history.mjs --out <dir> [--since 2017-01-01] [--count-only] [--sqlite <file>] [--max-calls 450]');
    process.exit(2);
}

const BASE = `https://api.bridgedataoutput.com/api/v2/OData/${DATASET}/Property`;
const FILTER = [
    "PropertyType eq 'Residential'",
    `(${[...HISTORY_COUNTIES].map(c => `CountyOrParish eq '${c}'`).join(' or ')})`,
    `(ListingContractDate ge ${SINCE} or StandardStatus eq 'Active' or StandardStatus eq 'Active Under Contract' or StandardStatus eq 'Pending')`,
].join(' and ');

let calls = 0;
async function get(url) {
    if (calls >= MAX_CALLS) return null; // cap reached: stop cleanly, resume later
    calls++;
    for (let attempt = 1; ; attempt++) {
        const res = await fetch(url, { headers: { Authorization: `Bearer ${TOKEN}`, Accept: 'application/json' } });
        if (res.ok) return res.json();
        if ((res.status === 429 || res.status >= 500) && attempt < 5) {
            const wait = Number(res.headers.get('retry-after')) * 1000 || 15000 * attempt;
            console.log(`Bridge ${res.status}; waiting ${Math.round(wait / 1000)}s`);
            await new Promise(r => setTimeout(r, wait));
            continue;
        }
        throw new Error(`Bridge HTTP ${res.status}`);
    }
}

function withoutToken(link) {
    const u = new URL(link);
    u.searchParams.delete('access_token');
    return u.toString();
}

mkdirSync(OUT, { recursive: true });
const statePath = join(OUT, 'state.json');
const state = existsSync(statePath) ? JSON.parse(readFileSync(statePath, 'utf8')) : { next: null, file: 0, rows: 0, done: false };

if (args['count-only']) {
    const q = new URLSearchParams({ $filter: FILTER, $top: '0', $count: 'true' });
    const d = await get(`${BASE}?${q}`);
    if (!d) process.exit(1);
    const n = d['@odata.count'];
    console.log(`${n} records since ${SINCE}; about ${Math.ceil(n / 2000)} replication calls`);
    process.exit(0);
}

if (!state.done) {
    let next = state.next || `${BASE}/replication?${new URLSearchParams({ $filter: FILTER, $select: HISTORY_SELECT_FIELDS.join(','), $top: '2000' })}`;
    let pending = [];
    const flush = () => {
        if (!pending.length) return;
        state.file++;
        writeFileSync(join(OUT, `listing-${String(state.file).padStart(4, '0')}.sql`), pending.join('\n') + '\n');
        state.rows += pending.length;
        pending = [];
    };
    try {
        while (next) {
            const d = await get(next);
            if (!d) break;
            for (const r of d.value || []) if (isHistoryRecord(r)) pending.push(historyInsertSql(toHistoryRow(r)));
            next = d['@odata.nextLink'] ? withoutToken(d['@odata.nextLink']) : null;
            if (pending.length >= ROWS_PER_FILE || !next) {
                // Progress is saved only together with a written file, so a stop never skips records.
                flush();
                state.next = next;
                state.done = !next;
                writeFileSync(statePath, JSON.stringify(state));
            }
            if (calls % 10 === 0) console.log(`${calls} calls, ${state.rows + pending.length} rows`);
        }
    } finally {
        if (!state.done) console.log(`paused after ${calls} calls; run the same command to resume from the last written file`);
    }
    console.log(`pull complete: ${state.rows} rows in ${state.file} files, ${calls} calls this run`);
}

if (args.sqlite) {
    const here = dirname(fileURLToPath(import.meta.url));
    execFileSync('sqlite3', [args.sqlite, `.read ${join(here, '..', 'market-history', 'migrations', '0001_market_history.sql')}`]);
    for (const f of readdirSync(OUT).filter(f => f.endsWith('.sql')).sort()) execFileSync('sqlite3', [args.sqlite, `.read ${join(OUT, f)}`]);
    console.log(`loaded into ${args.sqlite}: ${execFileSync('sqlite3', [args.sqlite, 'SELECT count(*) FROM listing']).toString().trim()} rows`);
}
