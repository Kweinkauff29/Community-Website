/**
 * test/market-query.test.mjs
 *
 * The explorer engine (market-insights/query.js) must give exactly the numbers market-history/metrics.js
 * (computePeriod) gives, for every period type, filter and breakout. Checked on generated listings with
 * awkward cases on purpose: missing dates, blank statuses, typo prices, listings off the market before listing.
 */
import { test, describe } from 'node:test';
import assert from 'node:assert/strict';
import { join, dirname } from 'node:path';
import { readdirSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { hasSqlite, freshDb } from './helpers/d1-sqlite.mjs';
import { computePeriod, priceBand } from '../market-history/metrics.js';
import { runQuery, buildPeriods, parseFilters, parseQuery, describeFilters, monthlyPI, piti, hai, handleExplore, getPointListings, getYoy, yoyWindows, getReport, reportRange, monthsIn, REPORT_METRICS, HUD_MFI, QUERY_METRICS } from '../market-insights/query.js';
import { BadRequest } from '../market-insights/api.js';
import { ALL_METRICS } from '../market-insights/metrics-meta.js';
import { renderExplore } from '../market-insights/explore.js';
import vm from 'node:vm';

const here = dirname(fileURLToPath(import.meta.url));
const MIGS = readdirSync(join(here, '..', 'market-history', 'migrations')).filter(f => f.endsWith('.sql')).sort()
    .map(f => join(here, '..', 'market-history', 'migrations', f));

const COLS = ['ListingKey', 'StandardStatus', 'MlsStatus', 'PropertyType', 'PropertySubType', 'TypeGroup', 'CountyOrParish', 'City', 'PostalCode',
    'SubdivisionName', 'ListPrice', 'OriginalListPrice', 'ClosePrice', 'CloseDate', 'ListingContractDate', 'ContractDate', 'OffMarketDate',
    'LivingArea', 'LotSizeAcres', 'BedroomsTotal', 'BathroomsTotalInteger', 'YearBuilt', 'SoldFinancingType', 'GulfAccessYN', 'WaterfrontYN',
    'PoolPrivateYN', 'NewConstructionYN', 'Distressed', 'Removed'];

/** Deterministic pseudo-random listings covering 2024-2026. */
function makeRows(n = 900) {
    let seed = 7;
    const rnd = () => (seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648;
    const pick = a => a[Math.floor(rnd() * a.length)];
    const day = (y0, span) => new Date(Date.UTC(y0, 0, 1) + Math.floor(rnd() * span) * 86400000).toISOString().slice(0, 10);
    const add = (d, n) => new Date(Date.parse(d + 'T00:00:00Z') + n * 86400000).toISOString().slice(0, 10);
    const sub = [['Single Family Residence', 'sf'], ['Low Rise (1-3)', 'condo'], ['High Rise (8+)', 'condo'], ['Villa Attached', 'villa'], ['Townhouse', 'townhouse']];
    const places = [['Lee', 'CAPE CORAL', '33914'], ['Lee', 'FORT MYERS', '33908'], ['Collier', 'NAPLES', '34102'], ['Collier', 'NAPLES', '34110'], ['Hendry', 'LABELLE', '33935']];
    const rows = [];
    for (let i = 0; i < n; i++) {
        const [st, tg] = pick(sub), [county, city, zip] = pick(places);
        const listed = day(2024, 1000);
        const lp = Math.round((150000 + rnd() * 2500000) / 1000) * 1000;
        const kind = rnd();
        const r = { ListingKey: 'k' + i, PropertyType: 'Residential', PropertySubType: st, TypeGroup: tg, CountyOrParish: county, City: rnd() < 0.05 ? ' ' + city.toLowerCase() : city,
            PostalCode: zip, SubdivisionName: pick(['PELICAN LANDING', 'Pelican Bay', 'CORAL LAKES', null]),
            ListPrice: lp, OriginalListPrice: rnd() < 0.05 ? null : Math.round(lp * (1 + rnd() * 0.15)), ClosePrice: null, CloseDate: null,
            ListingContractDate: rnd() < 0.02 ? null : listed, ContractDate: null, OffMarketDate: null,
            LivingArea: rnd() < 0.05 ? 0 : Math.round(800 + rnd() * 3500), LotSizeAcres: rnd() < 0.3 ? null : +(rnd() * 2).toFixed(2),
            BedroomsTotal: Math.floor(1 + rnd() * 6), BathroomsTotalInteger: Math.floor(1 + rnd() * 4), YearBuilt: Math.floor(1960 + rnd() * 66),
            SoldFinancingType: pick(['Cash', 'Conventional', 'FHA', null]), GulfAccessYN: pick([1, 0, null]), WaterfrontYN: pick([1, 0, null]),
            PoolPrivateYN: pick([1, 0, null]), NewConstructionYN: pick([1, 0, null]), Distressed: rnd() < 0.1 ? 1 : 0, Removed: rnd() < 0.02 ? 1 : 0,
            StandardStatus: 'Active', MlsStatus: 'Active' };
        if (kind < 0.45) {
            r.ContractDate = rnd() < 0.03 ? null : add(listed, Math.floor(rnd() * 120));
            r.CloseDate = add(r.ContractDate || listed, 20 + Math.floor(rnd() * 60));
            r.ClosePrice = rnd() < 0.02 ? lp * 10 : Math.round(lp * (0.85 + rnd() * 0.2));  // some typo prices
            r.StandardStatus = 'Closed'; r.MlsStatus = 'Sold'; r.OffMarketDate = rnd() < 0.5 ? r.CloseDate : null;
        } else if (kind < 0.7) {
            r.StandardStatus = pick(['Expired', 'Canceled', 'Withdrawn', null]); r.MlsStatus = pick(['Expired', 'Terminated', 'Withdrawn', 'Canceled']);
            r.OffMarketDate = rnd() < 0.05 ? add(listed, -5) : add(listed, Math.floor(rnd() * 200));
            if (rnd() < 0.3) r.ContractDate = add(listed, Math.floor(rnd() * 60));
        } else if (kind < 0.85) {
            r.StandardStatus = pick(['Pending', 'Active Under Contract']); r.MlsStatus = r.StandardStatus;
            r.ContractDate = add(listed, Math.floor(rnd() * 90));
        }
        rows.push(r);
    }
    return rows;
}

function load(db, rows) {
    const lit = v => v == null ? 'NULL' : typeof v === 'number' ? String(v) : `'${String(v).replace(/'/g, "''")}'`;
    db.exec(`INSERT INTO listing (${COLS.join(', ')}) VALUES ${rows.map(r => `(${COLS.map(c => lit(r[c])).join(', ')})`).join(',\n')}`);
}

const STORED = Object.keys(QUERY_METRICS).filter(k => QUERY_METRICS[k].family || ['months_supply', 'absorption_rate'].includes(k))
    .filter(k => !['median_sold_ppacre', 'avg_pct_from_list', 'avg_pct_from_orig'].includes(k));

function close(a, b) {
    if (a == null || b == null) return a == null && b == null;
    return Math.abs(a - b) <= 1e-9 * Math.max(1, Math.abs(b));
}

/** computePeriod's segment key for a filter set the engine can also express. */
async function compare(db, rows, grain, from, to, qs, seg, breakout = 'none', groupKey = 'all') {
    const periods = buildPeriods(grain, from, to, '2026-11');
    const metrics = STORED;
    const out = {};
    for (let i = 0; i < metrics.length; i += 8) {
        const r = await runQuery(db, { grain, periods, filters: parseFilters(new URLSearchParams(qs)), breakout, metrics: metrics.slice(i, i + 8) });
        Object.assign(out, r.values[groupKey] || {});
    }
    let n = 0;
    periods.forEach((p, i) => {
        const ref = computePeriod(rows, p.a, p.b).get(seg) || {};
        for (const k of metrics) {
            n++;
            let want = ref[k] ?? (['units_sold', 'new_listings', 'new_contracts', 'unsold', 'active_inventory', 'pending_inventory', 'sold_volume'].includes(k) ? 0 : null);
            // computePeriod divides by the period's sales; the engine uses the monthly average for longer periods
            if (want != null && k === 'months_supply') want *= monthsIn(grain, p);
            if (want != null && k === 'absorption_rate') want /= monthsIn(grain, p);
            assert.ok(close(out[k]?.[i] ?? null, want), `${grain} ${p.id} ${seg} ${k}: engine ${out[k]?.[i]} vs reference ${want}`);
        }
    });
    return n;
}

describe('explorer engine matches computePeriod', { skip: !hasSqlite() && 'sqlite3 not installed' }, () => {
    const rows = makeRows();
    const db = freshDb(...MIGS);
    load(db, rows);

    test('every stored metric, monthly, no filters', async () => {
        assert.ok(await compare(db, rows, 'month', '2025-01', '2025-06', '', 'all|all|all') > 100);
    });
    test('quarterly, YTD, full year and weekly', async () => {
        await compare(db, rows, 'quarter', '2024-01', '2025-12', '', 'all|all|all');
        await compare(db, rows, 'ytd', '2024', '2026', '', 'all|all|all');
        await compare(db, rows, 'year', '2024', '2025', '', 'all|all|all');
        await compare(db, rows, 'week', '2025-03-03', '2025-04-06', '', 'all|all|all');
    });
    test('county, city, ZIP and type filters', async () => {
        await compare(db, rows, 'month', '2025-03', '2025-05', 'county=Collier&type=condo', 'county:Collier|condo|all');
        await compare(db, rows, 'month', '2025-03', '2025-05', 'city=Naples', 'city:NAPLES|all|all');
        await compare(db, rows, 'quarter', '2025-01', '2025-06', 'zip=33914&type=sf', 'zip:33914|sf|all');
    });
    test('price band breakout equals band segments', async () => {
        await compare(db, rows, 'month', '2025-04', '2025-06', 'county=Lee', 'county:Lee|all|500k-1m', 'band', '02');
        await compare(db, rows, 'ytd', '2025', '2026', '', 'all|all|2m-plus', 'band', '04');
    });
    test('filters the segments cannot express match a hand filter', async () => {
        const keep = r => r.BedroomsTotal >= 3 && r.PoolPrivateYN === 1 && r.GulfAccessYN === 1 && r.YearBuilt <= 2000;
        const sub = rows.filter(keep);
        await compare(db, sub, 'month', '2025-02', '2025-04', 'beds_min=3&pool=yes&water=gulf&year_max=2000', 'all|all|all');
        const subd = rows.filter(r => r.SubdivisionName && r.SubdivisionName.toUpperCase() === 'PELICAN BAY');
        await compare(db, subd, 'quarter', '2024-07', '2025-06', 'sub=Pelican Bay', 'all|all|all');
    });
    test('price range filters each family by its own price', async () => {
        // ClosePrice for sales, original list for new listings, list price for the rest: same rule as bands
        const r = await runQuery(db, { grain: 'month', periods: buildPeriods('month', '2025-05', '2025-05', '2026-11'), filters: parseFilters(new URLSearchParams('price_min=500000&price_max=999999.99')), breakout: 'none', metrics: ['units_sold', 'new_listings', 'active_inventory'] });
        const ref = computePeriod(rows, '2025-05-01', '2025-05-31').get('all|all|500k-1m');
        assert.equal(r.values.all.units_sold[0], ref.units_sold);
        assert.equal(r.values.all.new_listings[0], ref.new_listings);
        assert.equal(r.values.all.active_inventory[0], ref.active_inventory);
    });
    test('closed-only breakouts split sales and leave other metrics empty', async () => {
        const r = await runQuery(db, { grain: 'month', periods: buildPeriods('month', '2025-05', '2025-05', '2026-11'), filters: parseFilters(new URLSearchParams()), breakout: 'cash', metrics: ['units_sold', 'new_listings'] });
        const sold = computePeriod(rows, '2025-05-01', '2025-05-31').get('all|all|all').units_sold;
        assert.equal(Object.values(r.values).reduce((s, v) => s + v.units_sold[0], 0), sold);
        assert.ok(Object.values(r.values).every(v => v.new_listings[0] === null));
        assert.deepEqual(r.skipped, ['listed']);
    });
    test('wide breakouts keep the biggest groups', async () => {
        const r = await runQuery(db, { grain: 'month', periods: buildPeriods('month', '2025-01', '2025-12', '2026-11'), filters: parseFilters(new URLSearchParams()), breakout: 'zip', metrics: ['units_sold'] });
        assert.ok(r.groups.length <= 10 && r.groups.length >= 4);
        const tot = g => r.values[g.key].units_sold.reduce((a, b) => a + b, 0);
        for (let i = 1; i < r.groups.length; i++) assert.ok(tot(r.groups[i - 1]) >= tot(r.groups[i]));
    });
});

describe('explorer inputs', () => {
    test('periods', () => {
        assert.deepEqual(buildPeriods('quarter', '2025-02', '2025-06', '2026-11').map(p => [p.id, p.a, p.b]), [['2025-Q1', '2025-01-01', '2025-03-31'], ['2025-Q2', '2025-04-01', '2025-06-30']]);
        const ytd = buildPeriods('ytd', '2023', '2024', '2026-11');
        assert.deepEqual(ytd.map(p => p.b), ['2023-11-30', '2024-11-30']);
        assert.equal(buildPeriods('week', '2026-11-04', '2026-11-10', '2026-11')[0].id, '2026-11-02');
        assert.equal(buildPeriods('month', '2026-01', '2026-01', '2026-11')[0].label, 'Jan 2026');
        assert.throws(() => buildPeriods('month', '2010-01', '2026-01', '2026-11'), BadRequest);
        assert.throws(() => buildPeriods('month', "2025-01' OR 1=1", '2026-01', '2026-11'), BadRequest);
    });
    test('filters reject anything off the lists', () => {
        assert.throws(() => parseFilters(new URLSearchParams('county=Dade')), BadRequest);
        assert.throws(() => parseFilters(new URLSearchParams('zip=3391')), BadRequest);
        assert.throws(() => parseFilters(new URLSearchParams('type=castle')), BadRequest);
        assert.throws(() => parseFilters(new URLSearchParams('subtype=Igloo')), BadRequest);
        assert.throws(() => parseFilters(new URLSearchParams('city=Naples;DROP TABLE listing')), BadRequest);
        assert.throws(() => parseFilters(new URLSearchParams('price_min=abc')), BadRequest);
        assert.throws(() => parseFilters(new URLSearchParams('beds_max=500')), BadRequest);
        assert.throws(() => parseQuery(new URLSearchParams('grain=hourly'), '2026-11'), BadRequest);
        const f = parseFilters(new URLSearchParams('city=naples&type=sf,condo&price_min=500000&water=gulf&pool=yes'));
        assert.deepEqual(f.city, ['NAPLES']);
        assert.equal(describeFilters(f), 'single family, condo, in Naples, $500K+, Gulf access, private pool');
    });
    test('payment math', () => {
        // $400K, 20% down, 7% -> $2,129/mo P&I (standard amortization)
        assert.equal(Math.round(monthlyPI(400000, 7)), 2129);
        assert.equal(Math.round(piti(400000, 7)), 2129 + 833);
        // HAI = income / (P&I * 12 / 0.25) * 100
        assert.equal(Math.round(hai(400000, 7, 92500)), Math.round(92500 / (monthlyPI(400000, 7) * 48) * 100));
        assert.equal(hai(null, 7, 92500), null);
        assert.ok(HUD_MFI.Lee[2025] === 92500 && HUD_MFI.Collier[2025] === 113600 && HUD_MFI.Hendry[2025] === 62400);
    });
    test('every engine metric has a label and an explanation', () => {
        for (const k of Object.keys(QUERY_METRICS)) assert.ok(ALL_METRICS[k]?.label && ALL_METRICS[k]?.how, k);
    });
    test('explorer page scripts parse', () => {
        const html = renderExplore({ member: { name: 'Test' } });
        const scripts = [...html.matchAll(/<script[^>]*>([\s\S]*?)<\/script>/g)].map(m => m[1]);
        assert.ok(scripts.length >= 1);
        for (const s of scripts) new vm.Script(s);
    });
});

describe('explorer API', { skip: !hasSqlite() && 'sqlite3 not installed' }, () => {
    const db = freshDb(...MIGS);
    load(db, makeRows(300));
    db.exec("INSERT INTO mortgage_rate (week, rate) VALUES ('2025-05-01', 6.8), ('2025-05-08', 7.0), ('2025-06-05', 6.5)");
    test('query, lists and subdivision search', async () => {
        const q = await handleExplore(db, new URL('http://x/api/market/query?grain=month&from=2025-05&to=2025-06&metrics=mortgage_rate,est_piti,hai'), '2026-11');
        assert.deepEqual(q.values.all.mortgage_rate, [6.9, 6.5]);
        assert.ok(q.values.all.est_piti[0] > 0 && q.values.all.hai[0] > 0);
        const l = await handleExplore(db, new URL('http://x/api/market/lists'), '2026-11');
        assert.ok(l.cities.some(c => c.value === 'NAPLES') && l.zips.length);
        const s = await handleExplore(db, new URL('http://x/api/market/subdivisions?q=pel%25'), '2026-11');
        assert.deepEqual(s.results, []);  // % is literal, not a wildcard
        const s2 = await handleExplore(db, new URL('http://x/api/market/subdivisions?q=pelican'), '2026-11');
        assert.ok(s2.results.length === 2);
        assert.equal(await handleExplore(db, new URL('http://x/api/market/nope'), '2026-11'), null);
    });
});

describe('listings behind a data point', { skip: !hasSqlite() && 'sqlite3 not installed' }, () => {
    const rows = makeRows();
    const db = freshDb(...MIGS);
    load(db, rows);
    const ref = computePeriod(rows, '2025-05-01', '2025-05-31');
    const get = qs => getPointListings(db, new URLSearchParams(qs));
    test('counts match the chart for each kind of metric', async () => {
        const all = ref.get('all|all|all');
        assert.equal((await get('metric=median_sold_price&a=2025-05-01&b=2025-05-31')).total, all.units_sold);
        assert.equal((await get('metric=new_listings&a=2025-05-01&b=2025-05-31')).total, all.new_listings);
        assert.equal((await get('metric=new_contracts&a=2025-05-01&b=2025-05-31')).total, all.new_contracts);
        assert.equal((await get('metric=unsold&a=2025-05-01&b=2025-05-31')).total, all.unsold);
        assert.equal((await get('metric=active_inventory&a=2025-05-01&b=2025-05-31')).total, all.active_inventory);
        assert.equal((await get('metric=pending_inventory&a=2025-05-01&b=2025-05-31')).total, all.pending_inventory);
        assert.equal((await get('metric=months_supply&a=2025-05-01&b=2025-05-31')).total, all.active_inventory);
    });
    test('filters and one breakout group', async () => {
        const seg = ref.get('county:Collier|condo|all');
        const d = await get('metric=units_sold&a=2025-05-01&b=2025-05-31&county=Collier&type=condo');
        assert.equal(d.total, seg.units_sold);
        assert.ok(d.listings.every(x => x.StandardStatus === 'Closed' && x.CloseDate >= '2025-05-01' && x.CloseDate <= '2025-05-31'));
        const band = await get('metric=units_sold&a=2025-05-01&b=2025-05-31&breakout=band&group=02');
        assert.equal(band.total, ref.get('all|all|500k-1m').units_sold);
    });
    test('rejects bad input', async () => {
        await assert.rejects(get('metric=units_sold&a=2025-05-01&b=2027-05-31'), BadRequest);
        await assert.rejects(get("metric=units_sold&a=2025-05-01'&b=2025-05-31"), BadRequest);
        await assert.rejects(get('metric=nope&a=2025-05-01&b=2025-05-31'), BadRequest);
        await assert.rejects(get('metric=new_listings&a=2025-05-01&b=2025-05-31&breakout=cash&group=cash'), BadRequest);
    });
});

describe('year vs year', { skip: !hasSqlite() && 'sqlite3 not installed' }, () => {
    const rows = makeRows();
    const db = freshDb(...MIGS);
    load(db, rows);
    test('windows', () => {
        assert.deepEqual(yoyWindows('ytd', '2026-05').map(w => [w.a, w.b]), [['2025-01-01', '2025-05-31'], ['2026-01-01', '2026-05-31']]);
        assert.deepEqual(yoyWindows('12m', '2026-05').map(w => [w.a, w.b]), [['2024-06-01', '2025-05-31'], ['2025-06-01', '2026-05-31']]);
        assert.deepEqual(yoyWindows('1m', '2028-02').map(w => [w.a, w.b]), [['2027-02-01', '2027-02-28'], ['2028-02-01', '2028-02-29']]);
        assert.throws(() => yoyWindows('5y', '2026-05'), BadRequest);
    });
    test('both windows match computePeriod; weekly counts add up', async () => {
        for (const [win, qs, seg] of [['ytd', '', 'all|all|all'], ['3m', 'county=Collier&type=condo', 'county:Collier|condo|all']]) {
            const d = await getYoy(db, new URLSearchParams(`window=${win}&${qs}`), '2025-11');
            for (const [k, w] of [['prev', d.prev], ['cur', d.cur]]) {
                const ref = computePeriod(rows, w.a, w.b).get(seg) || {};
                for (const m of ['new_listings', 'new_contracts', 'units_sold', 'unsold', 'pct_cash', 'median_sold_price', 'median_days_to_contract', 'avg_sale_to_orig', 'active_inventory']) {
                    assert.ok(close(d.values[m][k], ref[m] ?? (['new_listings', 'new_contracts', 'units_sold', 'unsold', 'active_inventory'].includes(m) ? 0 : null)), `${win} ${k} ${m}: ${d.values[m][k]} vs ${ref[m]}`);
                }
                const months = win === 'ytd' ? 11 : 3;
                assert.ok(close(d.values.months_supply[k], ref.units_sold ? ref.active_inventory / (ref.units_sold / months) : null));
                for (const [m, fam] of [['new_listings', 'new_listings'], ['new_contracts', 'new_contracts'], ['units_sold', 'units_sold']]) {
                    assert.equal(d.weekly[m][k].reduce((a, b) => a + b, 0), ref[fam] ?? 0, `${win} ${k} weekly ${m}`);
                }
            }
        }
    });
});

describe('one-page report', { skip: !hasSqlite() && 'sqlite3 not installed' }, () => {
    const rows = makeRows();
    const db = freshDb(...MIGS);
    load(db, rows);
    test('report periods', () => {
        assert.deepEqual(reportRange('month', null, '2026-11'), { from: '2025-11', to: '2026-11' });
        assert.deepEqual(reportRange('month', '2027-01', '2026-11'), { from: '2025-11', to: '2026-11' });
        assert.deepEqual(reportRange('quarter', null, '2026-11'), { from: '2023-07', to: '2026-07' });
        assert.deepEqual(reportRange('quarter', null, '2026-12'), { from: '2023-10', to: '2026-10' });
        assert.deepEqual(reportRange('week', null, '2026-11'), { from: '2025-11-24', to: '2026-11-23' });
        assert.deepEqual(reportRange('year', null, '2026-11'), { from: '2018', to: '2025' });
        assert.deepEqual(reportRange('ytd', '2024', '2026-11'), { from: '2018', to: '2024' });
    });
    test('values match computePeriod for the period, the one before and last year', async () => {
        const d = await getReport(db, new URLSearchParams('grain=month&period=2025-10&county=Collier&type=condo'), '2025-11');
        assert.equal(d.period.id, '2025-10'); assert.equal(d.prev.id, '2025-09'); assert.equal(d.ly.id, '2024-10');
        assert.equal(d.spark.length, 13);
        for (const [k, w] of [['cur', d.period], ['prev', d.prev], ['ly', d.ly]]) {
            const ref = computePeriod(rows, w.a, w.b).get('county:Collier|condo|all') || {};
            for (const m of REPORT_METRICS) {
                const want = ref[m] ?? (['units_sold', 'new_listings', 'active_inventory'].includes(m) ? 0 : null);
                assert.ok(close(d.metrics[m][k], want), `${k} ${m}: ${d.metrics[m][k]} vs ${want}`);
            }
        }
        assert.equal(d.metrics.units_sold.spark[12], d.metrics.units_sold.cur);
        const q = await getReport(db, new URLSearchParams('grain=quarter'), '2025-11');
        const ref = computePeriod(rows, q.period.a, q.period.b).get('all|all|all');
        assert.ok(close(q.metrics.months_supply.cur, ref.units_sold ? ref.active_inventory / (ref.units_sold / monthsIn('quarter', q.period)) : null));
        assert.equal(q.ly.id, q.spark[8].id);
        const y = await getReport(db, new URLSearchParams('grain=ytd'), '2025-11');
        assert.equal(y.prev, null); assert.equal(y.period.label, '2025 YTD');
        await assert.rejects(getReport(db, new URLSearchParams('grain=decade'), '2025-11'), BadRequest);
    });
});
