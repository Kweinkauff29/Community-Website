/**
 * test/market-insights.test.mjs
 *
 * Market Insights API, branding and page rendering, against real SQLite through the D1 shim.
 */
import { test, describe } from 'node:test';
import assert from 'node:assert/strict';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { hasSqlite, freshDb } from './helpers/d1-sqlite.mjs';
import { handleApi, parseSeg, segLabel, areaLabel, latestCompleteMonth, BadRequest } from '../market-insights/api.js';
import worker, { loadBranding } from '../market-insights/worker.js';
import { renderPage } from '../market-insights/ui.js';
import { renderEmbed } from '../market-insights/embed.js';
import { METRIC_KEYS } from '../market-insights/metrics-meta.js';
import { AGG_COLUMNS } from '../market-history/jobs.js';

const here = dirname(fileURLToPath(import.meta.url));
const MIG = ['0001_market_history.sql', '0002_agg_seg_index.sql'].map(f => join(here, '..', 'market-history', 'migrations', f));
const NOW = new Date('2026-12-04T12:00:00Z');

function seed(db) {
    const rows = [];
    const add = (period, seg, vals) => rows.push(`('month', '${period}', '${seg}', ${AGG_COLUMNS.map(c => vals[c] ?? 'NULL').join(', ')}, '2026-12-04')`);
    add('2025-11', 'all|all|all', { median_sold_price: 396000, units_sold: 1954, active_inventory: 19754 });
    add('2026-10', 'all|all|all', { median_sold_price: 410000, units_sold: 2239 });
    add('2026-11', 'all|all|all', { median_sold_price: 400000, units_sold: 1896, active_inventory: 16645 });
    add('2026-12', 'all|all|all', { median_sold_price: 390000, units_sold: 200 });
    add('2026-11', 'city:NAPLES|all|all', { median_sold_price: 750000, units_sold: 400 });
    add('2026-11', 'city:ESTERO|all|all', { median_sold_price: 490000, units_sold: 110 });
    add('2026-11', 'city:TINY|all|all', { median_sold_price: 100000, units_sold: 1 });
    add('2026-11', 'city:NAPLES|sf|all', { median_sold_price: 900000, units_sold: 150 });
    add('2026-11', 'zip:34135|all|all', { median_sold_price: 480000, units_sold: 60 });
    db.exec(`INSERT INTO agg_period (grain, period, seg, ${AGG_COLUMNS.join(', ')}, computed_at) VALUES ${rows.join(',\n')}`);
    return db;
}

const call = (db, path) => handleApi(db, new URL('https://x' + path), NOW);

describe('segments and labels', () => {
    test('accepts known segments and rejects anything else', () => {
        assert.equal(parseSeg('city:BONITA SPRINGS|sf|500k-1m'), 'city:BONITA SPRINGS|sf|500k-1m');
        assert.equal(parseSeg(''), 'all|all|all');
        for (const bad of ["all|all|all' OR 1=1", 'city:NAPLES|castle|all', 'zip:123|all|all', 'state:FL|all|all', 'all|all|9m']) {
            assert.throws(() => parseSeg(bad), BadRequest, bad);
        }
    });
    test('labels', () => {
        assert.equal(areaLabel('city:FORT MYERS BEACH'), 'Fort Myers Beach');
        assert.equal(areaLabel('county:Lee'), 'Lee County');
        assert.equal(segLabel('zip:34135|sf|1m-2m'), 'ZIP 34135 · Single family · $1M–$2M');
        assert.equal(latestCompleteMonth(NOW), '2026-11');
    });
});

describe('market API', { skip: !hasSqlite() && 'sqlite3 not installed' }, () => {
    test('options: last complete month, areas with enough sales, metric dictionary', async () => {
        const o = await call(seed(freshDb(...MIG)), '/api/market/options');
        assert.equal(o.latestComplete, '2026-11');
        assert.deepEqual(o.months, { first: '2025-11', last: '2026-12' });
        const keys = o.areas.map(a => a.key);
        assert.deepEqual(keys, ['all', 'city:ESTERO', 'city:NAPLES', 'zip:34135']); // TINY has under 12 sales a year
        assert.equal(Object.keys(o.metrics).length, METRIC_KEYS.length);
    });
    test('summary defaults to the last complete month, with month-before and year-before', async () => {
        const s = await call(seed(freshDb(...MIG)), '/api/market/summary');
        assert.equal(s.period, '2026-11');
        assert.deepEqual(s.metrics.median_sold_price, { value: 400000, prev: 410000, yoy: 396000 });
        assert.equal(s.found, true);
    });
    test('series and compare', async () => {
        const db = seed(freshDb(...MIG));
        const s = await call(db, '/api/market/series?metrics=median_sold_price,units_sold&from=2026-10&to=2026-11');
        assert.deepEqual(s.periods, ['2026-10', '2026-11']);
        assert.deepEqual(s.series.units_sold, [2239, 1896]);
        const c = await call(db, '/api/market/compare?segs=all|all|all,city:NAPLES|all|all&metric=median_sold_price&from=2026-11&to=2026-11');
        assert.deepEqual(c.series.map(x => x.values[0]), [400000, 750000]);
    });
    test('ranking sorts areas of one kind and respects type', async () => {
        const db = seed(freshDb(...MIG));
        const r = await call(db, '/api/market/ranking?metric=median_sold_price&period=2026-11&kind=city');
        assert.deepEqual(r.rows.map(x => x.label), ['Naples', 'Estero', 'Tiny']);
        const sf = await call(db, '/api/market/ranking?metric=median_sold_price&period=2026-11&kind=city&type=sf');
        assert.deepEqual(sf.rows.map(x => x.value), [900000]);
    });
    test('bad input is a 400, never SQL', async () => {
        const db = seed(freshDb(...MIG));
        await assert.rejects(call(db, '/api/market/series?metrics=units_sold;DROP TABLE agg_period'), BadRequest);
        await assert.rejects(call(db, '/api/market/summary?period=2026-13x'), BadRequest);
        await assert.rejects(call(db, '/api/market/ranking?kind=state'), BadRequest);
        assert.equal(await call(db, '/api/market/nope'), null);
    });
});

describe('worker', { skip: !hasSqlite() && 'sqlite3 not installed' }, () => {
    const sneak = () => {
        const db = freshDb();
        db.exec(`CREATE TABLE sneak_sites (id TEXT PRIMARY KEY, site_key TEXT, status TEXT);
            CREATE TABLE sneak_branding (site_id TEXT PRIMARY KEY, display_name TEXT, brokerage TEXT, logo_url TEXT, agent_photo_url TEXT, primary_color TEXT, secondary_color TEXT, phone TEXT, email TEXT, website_url TEXT);
            INSERT INTO sneak_sites VALUES ('s1', 'jane', 'active'), ('s2', 'gone', 'suspended');
            INSERT INTO sneak_branding VALUES ('s1', 'Jane <script>', 'Sun Realty', 'javascript:alert(1)', 'https://img.example/p.jpg', 'red;}body{x:y', '#c2417a', '239', NULL, 'http://insecure.example');
            INSERT INTO sneak_branding VALUES ('s2', 'Suspended', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);`);
        return db;
    };
    test('branding: active sites only, unsafe URLs and colors dropped', async () => {
        const env = { DB: sneak() };
        const b = await loadBranding(env, 'jane');
        assert.equal(b.name, 'Jane <script>');
        assert.equal(b.logo, null);
        assert.equal(b.website, null);
        assert.equal(b.photo, 'https://img.example/p.jpg');
        assert.equal(b.primary, null);
        assert.equal(b.secondary, '#c2417a');
        assert.equal(await loadBranding(env, 'gone'), null);
        assert.equal(await loadBranding(env, "x' OR '1'='1"), null);
    });
    test('pages escape branding text and keep it out of script context', () => {
        const brand = { site: 'jane', name: 'Jane </script><script>alert(1)</script>', brokerage: 'A & B', photo: null, primary: null, secondary: null };
        const page = renderPage({ brand });
        assert.ok(!page.includes('<script>alert(1)'));
        assert.ok(page.includes('Jane &lt;/script&gt;'));
        assert.ok(page.includes('\\u003c/script>'));
        assert.ok(!renderEmbed({ brand }).includes('<script>alert(1)'));
    });
    test('routes, headers and read-only', async () => {
        const env = { HISTORY: seed(freshDb(...MIG)), DB: sneak() };
        const api = await worker.fetch(new Request('https://m/api/market/summary?seg=all|all|all&period=2026-11'), env, {});
        assert.equal(api.status, 200);
        assert.match(api.headers.get('Cache-Control'), /s-maxage=3600/);
        assert.equal((await worker.fetch(new Request('https://m/api/market/summary?seg=bad'), env, {})).status, 400);
        const page = await worker.fetch(new Request('https://m/?site=jane'), env, {});
        assert.match(page.headers.get('Content-Security-Policy'), /frame-ancestors 'self'/);
        assert.match(await page.text(), /Sun Realty/);
        const embed = await worker.fetch(new Request('https://m/embed'), env, {});
        assert.match(embed.headers.get('Content-Security-Policy'), /frame-ancestors \*/);
        assert.equal((await worker.fetch(new Request('https://m/api/market/options', { method: 'POST' }), env, {})).status, 405);
        assert.equal((await worker.fetch(new Request('https://m/admin'), env, {})).status, 404);
        const h = await (await worker.fetch(new Request('https://m/health'), env, {})).json();
        assert.equal(h.lastMonth, '2026-12');
    });
});
