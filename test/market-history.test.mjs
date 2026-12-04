/**
 * test/market-history.test.mjs
 *
 * Market-history mapping, metric rules, schema/trigger and nightly jobs.
 * The D1 parts run against a real SQLite database through a small D1-shaped shim over the sqlite3 CLI.
 */
import { test, describe } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { toHistoryRow, isHistoryRecord, contractDate, typeGroup, historyInsertSql, sqlLiteral, HISTORY_SELECT_FIELDS } from '../market-history/history.js';
import { computePeriod, computeSnapshot, inventoryState, segmentKeys, priceBand, median, monthRange, weekRange } from '../market-history/metrics.js';
import { writeHistoryPage, markRemoved, runNightly, runMonthlyAggregates, takeApiCall, updateMortgageRates, parseFredCsv, FRED_RATE_URL } from '../market-history/jobs.js';

const here = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = join(here, '..', 'market-history', 'migrations');
const SCHEMA_FILES = readdirSync(MIGRATIONS).filter(f => f.endsWith('.sql')).sort().map(f => join(MIGRATIONS, f));
let hasSqlite = true;
try { execFileSync('sqlite3', ['--version']); } catch { hasSqlite = false; }

// Minimal D1 stand-in: prepare/bind/all/first/run/batch over a SQLite file.
function d1(file) {
    const exec = sql => {
        const out = execFileSync('sqlite3', ['-json', file, sql]).toString().trim();
        return out ? JSON.parse(out) : [];
    };
    const stmt = (sql, params = []) => ({
        sql, params,
        bind: (...p) => stmt(sql, p),
        text() { let i = 0; return sql.replace(/\?/g, () => sqlLiteral(this.params[i++])); },
        async all() { return { results: exec(this.text()) }; },
        async first() { return exec(this.text())[0] || null; },
        async run() { exec(this.text()); return { success: true }; },
    });
    return {
        prepare: sql => stmt(sql),
        async batch(list) { exec(`BEGIN;\n${list.map(s => s.text() + ';').join('\n')}\nCOMMIT;`); return []; },
    };
}

function freshDb() {
    const file = join(mkdtempSync(join(tmpdir(), 'mh-')), 'h.db');
    for (const f of SCHEMA_FILES) execFileSync('sqlite3', [file, `.read ${f}`]);
    return { file, db: d1(file) };
}

const bridge = (o) => ({
    ListingKey: 'k1', ListingId: 'L1', StandardStatus: 'Closed', MlsStatus: 'Sold', PropertyType: 'Residential',
    PropertySubType: 'Single Family Residence', CountyOrParish: 'Lee', City: 'Bonita Springs', PostalCode: '34135-1234',
    ListPrice: 500000, OriginalListPrice: 520000, ClosePrice: 490000, CloseDate: '2026-11-20',
    ListingContractDate: '2026-09-01', ContingentDate: '2026-10-15', OffMarketDate: '2026-11-20',
    ModificationTimestamp: '2026-11-20T10:00:00Z', LivingArea: 2000, BSAOR_SoldFinancingType: 'Cash',
    BSAOR_GulfAccessYN: 'Yes', SpecialListingConditions: [], Coordinates: [-81.8, 26.3],
    ...o,
});

describe('history mapping', () => {
    test('maps a Bridge record to a history row', () => {
        const r = toHistoryRow(bridge({ PurchaseContractDate: '2026-10-10T00:00:00Z' }));
        assert.equal(r.ContractDate, '2026-10-10');            // PurchaseContractDate wins the coalesce
        assert.equal(r.TypeGroup, 'sf');
        assert.equal(r.PostalCode, '34135');
        assert.equal(r.GulfAccessYN, 1);
        assert.equal(r.Distressed, 0);
        assert.equal(r.Latitude, 26.3);                         // falls back to Coordinates
        assert.equal(r.Longitude, -81.8);
        assert.equal(r.SoldFinancingType, 'Cash');
    });
    test('contract date coalesces in the adopted order', () => {
        assert.equal(contractDate({ ContractStatusChangeDate: '2026-01-04', BSAOR_PendingSaleDate: '2026-01-03' }), '2026-01-03');
        assert.equal(contractDate({}), null);
    });
    test('distressed only for real conditions', () => {
        assert.equal(toHistoryRow(bridge({ SpecialListingConditions: ['Short Sale'] })).Distressed, 1);
        assert.equal(toHistoryRow(bridge({ SpecialListingConditions: ['Standard'] })).Distressed, 0);
    });
    test('keeps residential sales in the three counties only', () => {
        assert.ok(isHistoryRecord(bridge({})));
        assert.ok(!isHistoryRecord(bridge({ PropertyType: 'Residential Lease' })));
        assert.ok(!isHistoryRecord(bridge({ CountyOrParish: 'Charlotte' })));
    });
    test('type groups', () => {
        assert.equal(typeGroup('High Rise (8+)'), 'condo');
        assert.equal(typeGroup('Villa Detached'), 'villa');
        assert.equal(typeGroup(undefined), 'other');
    });
    test('select list carries every source field the mapping reads', () => {
        for (const f of ['BSAOR_SoldFinancingType', 'BSAOR_PendingSaleDate', 'ContingentDate', 'OffMarketDate', 'MlsStatus']) {
            assert.ok(HISTORY_SELECT_FIELDS.includes(f), f);
        }
    });
});

describe('metric rules', () => {
    const row = o => toHistoryRow(bridge(o));
    const rows = [
        row({ ListingKey: 'a', ClosePrice: 400000, ListPrice: 400000, OriginalListPrice: 380000 }),           // above original list
        row({ ListingKey: 'b', ClosePrice: 600000, ListPrice: 600000, OriginalListPrice: 600000, BSAOR_SoldFinancingType: 'Conventional' }),
        row({ ListingKey: 'c', ClosePrice: 50000, ListPrice: 500000 }),                                       // ratio 0.1 ignored
        row({ ListingKey: 'lease', PropertyType: 'Residential Lease' }),
        row({ ListingKey: 'act', StandardStatus: 'Active', MlsStatus: 'Active', ClosePrice: null, CloseDate: null, OffMarketDate: null, ContingentDate: null, ListingContractDate: '2026-11-05', ListPrice: 700000 }),
        row({ ListingKey: 'pend', StandardStatus: 'Pending', MlsStatus: 'Pending', ClosePrice: null, CloseDate: null, OffMarketDate: null, ContingentDate: '2026-11-25', ListingContractDate: '2026-10-01' }),
        row({ ListingKey: 'exp', StandardStatus: 'Expired', MlsStatus: 'Expired', ClosePrice: null, CloseDate: null, ContingentDate: null, OffMarketDate: '2026-11-10', ListingContractDate: '2026-05-01' }),
        row({ ListingKey: 'gone', StandardStatus: 'Active', MlsStatus: 'Active', ClosePrice: null, CloseDate: null, OffMarketDate: null, ListingContractDate: '2026-11-02' }),
    ].filter((r, i) => i !== 3); // the lease never reaches the table (isHistoryRecord)
    rows.find(r => r.ListingKey === 'gone').Removed = 1;
    const m = computePeriod(rows, '2026-11-01', '2026-11-30').get('all|all|all');

    test('sales', () => {
        assert.equal(m.units_sold, 3);
        assert.equal(m.median_sold_price, 400000);
        assert.equal(m.sold_volume, 1050000);
        assert.ok(Math.abs(m.avg_sale_to_list - 1) < 1e-9);          // 0.1 typo dropped, two ratios of 1.0
        assert.equal(m.pct_above_list, 1 / 3);
        assert.equal(m.pct_cash, 2 / 3);
        assert.equal(m.median_days_escrow, 36);                      // Oct 15 -> Nov 20
    });
    test('listings, contracts, unsold, inventory', () => {
        assert.equal(m.new_listings, 1);                             // 'act'; the removed one is left out
        assert.equal(m.new_contracts, 1);                            // 'pend'
        assert.equal(m.unsold, 1);
        assert.equal(m.active_inventory, 1);
        assert.equal(m.pending_inventory, 1);
        assert.equal(m.months_supply, 1 / 3);
    });
    test('inventory state at a past date', () => {
        const p = rows.find(r => r.ListingKey === 'pend');
        assert.equal(inventoryState(p, '2026-11-01'), 'active');
        assert.equal(inventoryState(p, '2026-11-30'), 'pending');
        assert.equal(inventoryState(p, '2026-09-30'), null);         // not listed yet
        const e = rows.find(r => r.ListingKey === 'exp');
        assert.equal(inventoryState(e, '2026-11-09'), 'active');
        assert.equal(inventoryState(e, '2026-11-10'), null);
    });
    test('segments and bands', () => {
        const keys = segmentKeys(rows[0], 400000);
        assert.equal(keys.length, 16);
        assert.ok(keys.includes('city:BONITA SPRINGS|sf|300k-500k'));
        assert.ok(keys.includes('zip:34135|all|all'));
        assert.equal(priceBand(2000000), '2m-plus');
        assert.equal(priceBand(null), null);
        const sf = computePeriod(rows, '2026-11-01', '2026-11-30').get('county:Lee|sf|500k-1m');
        assert.equal(sf.units_sold, 1);
    });
    test('snapshot uses current statuses', () => {
        const s = computeSnapshot(rows).get('all|all|all');
        assert.deepEqual(s, { active: 1, pending: 1, median_list_price: 700000 });
    });
    test('helpers', () => {
        assert.equal(median([3, 1, 2, 10]), 2.5);
        assert.deepEqual(monthRange('2026-02'), ['2026-02-01', '2026-02-28']);
        assert.deepEqual(weekRange('2026-12-03'), ['2026-11-30', '2026-12-06']);
    });
});

describe('market-history database', { skip: !hasSqlite && 'sqlite3 not installed' }, () => {
    test('upsert keeps the newest record and logs status and price changes', async () => {
        const { db, file } = freshDb();
        await writeHistoryPage(db, [bridge({ StandardStatus: 'Active', MlsStatus: 'Active', ClosePrice: null, CloseDate: null, ModificationTimestamp: '2026-11-01T00:00:00Z' })]);
        await writeHistoryPage(db, [bridge({ ModificationTimestamp: '2026-11-20T10:00:00Z' })]);          // sold
        await writeHistoryPage(db, [bridge({ MlsStatus: 'Active', ModificationTimestamp: '2026-11-10T00:00:00Z' })]); // stale, ignored
        await writeHistoryPage(db, [bridge({ ListingKey: 'lease', PropertyType: 'Residential Lease' })]);   // skipped
        const rows = JSON.parse(execFileSync('sqlite3', ['-json', file, 'SELECT ListingKey, MlsStatus FROM listing']).toString());
        assert.deepEqual(rows, [{ ListingKey: 'k1', MlsStatus: 'Sold' }]);
        const ev = JSON.parse(execFileSync('sqlite3', ['-json', file, 'SELECT old_status, new_status, old_price, new_price FROM status_event']).toString());
        assert.deepEqual(ev, [{ old_status: 'Active', new_status: 'Sold', old_price: 500000, new_price: 500000 }]);
    });

    test('backfill SQL loads the same row as the Worker upsert', () => {
        const { file } = freshDb();
        execFileSync('sqlite3', [file, historyInsertSql(toHistoryRow(bridge({ SubdivisionName: "O'Hara Estates" })))]);
        const r = JSON.parse(execFileSync('sqlite3', ['-json', file, 'SELECT SubdivisionName, ContractDate, Removed FROM listing']).toString());
        assert.deepEqual(r, [{ SubdivisionName: "O'Hara Estates", ContractDate: '2026-10-15', Removed: 0 }]);
    });

    test('removal check flags missing live listings and ignores an empty answer', async () => {
        const { db, file } = freshDb();
        await writeHistoryPage(db, [
            bridge({ ListingKey: 'live', StandardStatus: 'Active', MlsStatus: 'Active' }),
            bridge({ ListingKey: 'dropped', StandardStatus: 'Active', MlsStatus: 'Active' }),
            bridge({ ListingKey: 'sold' }),
        ]);
        assert.equal(await markRemoved(db, new Set()), 0);
        assert.equal(await markRemoved(db, new Set(['live'])), 1);
        const r = execFileSync('sqlite3', [file, 'SELECT ListingKey FROM listing WHERE Removed = 1']).toString().trim();
        assert.equal(r, 'dropped');
    });

    test('nightly job writes snapshot, months and weeks', async () => {
        const { db, file } = freshDb();
        await writeHistoryPage(db, [
            bridge({ ListingKey: 's1' }),
            bridge({ ListingKey: 's2', ClosePrice: 900000 }),
            bridge({ ListingKey: 'a1', StandardStatus: 'Active', MlsStatus: 'Active', ClosePrice: null, CloseDate: null, OffMarketDate: null, ContingentDate: null }),
        ]);
        const res = await runNightly(db, new Date('2026-12-03T07:00:00Z'));
        assert.ok(res.snapshot > 0);
        const nov = JSON.parse(execFileSync('sqlite3', ['-json', file,
            "SELECT units_sold, median_sold_price, active_inventory FROM agg_period WHERE grain = 'month' AND period = '2026-11' AND seg = 'all|all|all'"]).toString());
        assert.deepEqual(nov, [{ units_sold: 2, median_sold_price: 695000, active_inventory: 1 }]);
        const snap = execFileSync('sqlite3', [file, "SELECT active FROM inventory_daily WHERE snap_date = '2026-12-03' AND seg = 'all|all|all'"]).toString().trim();
        assert.equal(snap, '1');
        // Recomputing replaces rows instead of adding to them.
        await runMonthlyAggregates(db, '2026-11');
        const n = execFileSync('sqlite3', [file, "SELECT count(*) FROM agg_period WHERE grain = 'month' AND period = '2026-11' AND seg = 'all|all|all'"]).toString().trim();
        assert.equal(n, '1');
    });

    test('API call cap stops a job at the daily limit', async () => {
        const { db } = freshDb();
        const now = new Date('2026-12-03T10:00:00Z');
        assert.equal(await takeApiCall(db, 'delta', 2, now), true);
        assert.equal(await takeApiCall(db, 'nightly', 2, now), true);
        assert.equal(await takeApiCall(db, 'delta', 2, now), false);
        assert.equal(await takeApiCall(db, 'delta', 2, new Date('2026-12-04T00:30:00Z')), true); // new day
    });
});

describe('sneak-idx-sync wiring', { skip: !hasSqlite && 'sqlite3 not installed' }, async () => {
    const { SELECT_PARAM, SITE_SELECT_FIELDS } = await import('../sneak-sync/bridge.js');
    const { writeHistorySafely, markHistoryRemovedSafely, catchUpHistoryGap, runMarketHistoryNightly } = await import('../sneak-sync/market-history-sync.js');

    test('one $select carries the site fields and the history fields', () => {
        const sel = SELECT_PARAM.split(',');
        for (const f of [...SITE_SELECT_FIELDS, ...HISTORY_SELECT_FIELDS]) assert.ok(sel.includes(f), f);
        assert.equal(new Set(sel).size, sel.length);
    });

    test('no HISTORY binding: everything is a no-op', async () => {
        assert.equal(await writeHistorySafely({}, [bridge({})], '2026-12-01T00:00:00Z'), 0);
        assert.equal(await markHistoryRemovedSafely({}, new Set(['x'])), 0);
        assert.equal((await runMarketHistoryNightly({})).status, 'skipped');
    });

    test('a failed history write records a gap instead of failing the sync', async () => {
        const { db, file } = freshDb();
        const broken = { prepare: db.prepare, batch: async () => { throw new Error('D1 down'); } };
        const env = { HISTORY: broken };
        assert.equal(await writeHistorySafely(env, [bridge({})], '2026-12-03T10:00:00Z'), 0);
        assert.equal(await writeHistorySafely(env, [bridge({})], '2026-12-03T09:00:00Z'), 0);  // earlier start wins
        assert.equal(await writeHistorySafely(env, [bridge({})], '2026-12-03T11:00:00Z'), 0);
        const gap = execFileSync('sqlite3', [file, "SELECT cursor || ' ' || last_result FROM sync_state WHERE job = 'history_gap'"]).toString().trim();
        assert.equal(gap, '2026-12-03T09:00:00Z pending');
    });

    test('nightly catch-up re-pulls only the gap window, then clears it', async () => {
        const { db, file } = freshDb();
        execFileSync('sqlite3', [file, "INSERT INTO sync_state (job, cursor, last_result) VALUES ('history_gap', '2026-12-03T09:00:00Z', 'pending')"]);
        const seen = [];
        const realFetch = globalThis.fetch;
        globalThis.fetch = async (url) => {
            seen.push(new URL(url));
            return new Response(JSON.stringify({ value: [bridge({ ListingKey: 'g1', ModificationTimestamp: '2026-12-03T09:30:00Z' })] }), { status: 200 });
        };
        try {
            const res = await catchUpHistoryGap({ HISTORY: db, BRIDGE_TOKEN: 'test-token' });
            assert.deepEqual(res, { pages: 1, rows: 1, done: true });
        } finally {
            globalThis.fetch = realFetch;
        }
        assert.equal(seen.length, 1);
        const f = seen[0].searchParams.get('$filter');
        assert.match(f, /ModificationTimestamp ge 2026-12-03T09:00:00Z/);
        assert.match(f, /PropertyType eq 'Residential'/);
        const state = execFileSync('sqlite3', [file, "SELECT ifnull(cursor, 'null') || ' ' || last_result FROM sync_state WHERE job = 'history_gap'"]).toString().trim();
        assert.equal(state, 'null caught_up');
        assert.equal(execFileSync('sqlite3', [file, 'SELECT ListingKey FROM listing']).toString().trim(), 'g1');
    });

    test('nightly with a binding and no gap makes no Bridge call', async () => {
        const { db } = freshDb();
        const realFetch = globalThis.fetch;
        let calls = 0;
        let fred = 0;
        globalThis.fetch = async (url) => {
            if (String(url).startsWith(FRED_RATE_URL)) { fred++; return new Response('observation_date,MORTGAGE30US\n2026-11-26,6.21\n2026-11-19,.\n'); }
            calls++; throw new Error('should not call Bridge');
        };
        try {
            const res = await runMarketHistoryNightly({ HISTORY: db }, new Date('2026-12-03T07:30:00Z'));
            assert.equal(res.status, 'success');
            assert.equal(res.mortgageRates, 1);
        } finally {
            globalThis.fetch = realFetch;
        }
        assert.equal(calls, 0);
        assert.equal(fred, 1);
    });

    test('FRED rates: bad rows skipped, a failed fetch changes nothing', async () => {
        assert.deepEqual(parseFredCsv('observation_date,MORTGAGE30US\n2026-11-26,6.21\n2026-11-19,.\nbad,7\n2026-11-12,99'), [['2026-11-26', 6.21]]);
        const { db } = freshDb();
        await assert.rejects(updateMortgageRates(db, async () => new Response('no', { status: 500 })));
        assert.equal(await updateMortgageRates(db, async () => new Response('observation_date,MORTGAGE30US\n')), 0);
    });
});
