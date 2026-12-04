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
import vm from 'node:vm';
import worker, { loadBranding } from '../market-insights/worker.js';
import { renderPage } from '../market-insights/ui.js';
import { renderEmbed } from '../market-insights/embed.js';
import { renderFlyers } from '../market-insights/flyers.js';
import { renderBranding } from '../market-insights/branding.js';
import { renderSignin } from '../market-insights/shell.js';
import { verifyLaunch, signLaunch, safeNext } from '../market-insights/auth.js';
import { validateProfile, parseDataUrl, profileView, Invalid } from '../market-insights/profile.js';
import { signMarketInsightsLaunch } from '../market-insights/hub-launch/market-insights-launch.js';
import { METRIC_KEYS } from '../market-insights/metrics-meta.js';
import { AGG_COLUMNS } from '../market-history/jobs.js';

const here = dirname(fileURLToPath(import.meta.url));
const MIG = ['0001_market_history.sql', '0002_agg_seg_index.sql'].map(f => join(here, '..', 'market-history', 'migrations', f));
const APP_MIG = join(here, '..', 'market-insights', 'migrations', '0001_members.sql');
const SECRET = 'test-secret-that-is-long-enough-for-hmac-0123456789';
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


const sneak = () => {
    const db = freshDb();
    db.exec(`CREATE TABLE sneak_sites (id TEXT PRIMARY KEY, site_key TEXT, status TEXT);
        CREATE TABLE sneak_branding (site_id TEXT PRIMARY KEY, display_name TEXT, brokerage TEXT, logo_url TEXT, agent_photo_url TEXT, primary_color TEXT, secondary_color TEXT, phone TEXT, email TEXT, website_url TEXT);
        INSERT INTO sneak_sites VALUES ('s1', 'jane', 'active'), ('s2', 'gone', 'suspended');
        INSERT INTO sneak_branding VALUES ('s1', 'Jane <script>', 'Sun Realty', 'javascript:alert(1)', 'https://img.example/p.jpg', 'red;}body{x:y', '#c2417a', '239', NULL, 'http://insecure.example');
        INSERT INTO sneak_branding VALUES ('s2', 'Suspended', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);`);
    return db;
};

const nowS = () => Math.floor(Date.now() / 1000);
const launchPayload = (over = {}) => ({
    v: 1, aud: 'market-insights', sub: '42', name: 'Pat Agent', email: 'pat@example.com', org: 'Sun Realty',
    type: 'realtor', status: 'Active', photo: 'https://img.example/pat.jpg', iat: nowS(), exp: nowS() + 60,
    nonce: 'abcdefghijklmnopqrstuv' + Math.random().toString(36).slice(2, 10), ...over,
});

describe('member sign-in tokens', () => {
    test('accepts a fresh token from the hub signer', async () => {
        const v = await verifyLaunch(await signMarketInsightsLaunch(launchPayload(), SECRET), SECRET);
        assert.equal(v.ok, true);
        assert.deepEqual(v.member, { id: '42', type: 'realtor', name: 'Pat Agent', email: 'pat@example.com', org: 'Sun Realty', photo: 'https://img.example/pat.jpg' });
    });
    test('rejects tampering, the wrong secret, expiry, long lifetimes and other audiences', async () => {
        const good = await signLaunch(launchPayload(), SECRET);
        const [body, sig] = good.split('.');
        const forged = Buffer.from(JSON.stringify({ ...launchPayload(), type: 'staff' })).toString('base64url') + '.' + sig;
        assert.equal((await verifyLaunch(forged, SECRET)).reason, 'invalid');
        assert.equal((await verifyLaunch(good, SECRET.replace('0', '1'))).reason, 'invalid');
        assert.equal((await verifyLaunch(body + '.' + sig + '.x', SECRET)).reason, 'invalid');
        assert.equal((await verifyLaunch(await signLaunch(launchPayload({ iat: nowS() - 200, exp: nowS() - 100 }), SECRET), SECRET)).reason, 'expired');
        assert.equal((await verifyLaunch(await signLaunch(launchPayload({ exp: nowS() + 3600 }), SECRET), SECRET)).reason, 'invalid');
        assert.equal((await verifyLaunch(await signLaunch(launchPayload({ aud: 'other-tool' }), SECRET), SECRET)).reason, 'invalid');
        assert.equal((await verifyLaunch(good, 'short')).reason, 'invalid');
        assert.equal((await verifyLaunch(undefined, SECRET)).reason, 'invalid');
    });
    test('only active REALTORS, brokers and staff', async () => {
        for (const [type, status] of [['affiliate', 'Active'], ['realtor', 'Inactive'], ['public', 'Active'], ['', '']]) {
            assert.equal((await verifyLaunch(await signLaunch(launchPayload({ type, status }), SECRET), SECRET)).reason, 'not-eligible', type + '/' + status);
        }
        assert.equal((await verifyLaunch(await signLaunch(launchPayload({ type: 'Broker' }), SECRET), SECRET)).ok, true);
    });
    test('photos must be https and next must stay on this site', async () => {
        const v = await verifyLaunch(await signLaunch(launchPayload({ photo: 'javascript:alert(1)' }), SECRET), SECRET);
        assert.equal(v.member.photo, null);
        assert.equal(safeNext('/flyers?area=all'), '/flyers?area=all');
        for (const bad of ['//evil.example', 'https://evil.example', '/\\evil.example', 'flyers', null]) assert.equal(safeNext(bad), '/', String(bad));
    });
});

describe('branding validation', () => {
    test('cleans text, normalises websites, and rejects bad colors and links', () => {
        const v = validateProfile({ display_name: '  Pat  ', website: 'pat.example', primary_color: '#AABBCC', export: { showPhoto: false, template: 'bold', size: 'nope', disclaimer: 'x'.repeat(500) } });
        assert.equal(v.display_name, 'Pat');
        assert.equal(v.website, 'https://pat.example/');
        assert.equal(v.primary_color, '#aabbcc');
        const x = JSON.parse(v.export_json);
        assert.equal(x.showPhoto, false);
        assert.equal(x.template, 'bold');
        assert.equal(x.size, 'letter');
        assert.equal(x.disclaimer.length, 400);
        assert.throws(() => validateProfile({ primary_color: 'red;}' }), Invalid);
        assert.throws(() => validateProfile({ website: 'http://insecure.example' }), Invalid);
        assert.throws(() => validateProfile({ website: 'javascript:alert(1)' }), Invalid);
        assert.throws(() => validateProfile({ email: 'not-an-email' }), Invalid);
        assert.throws(() => validateProfile({ display_name: 'x'.repeat(81) }), Invalid);
    });
    test('images: PNG, JPEG or WebP with a real file signature, 400 KB at most', () => {
        const png = 'data:image/png;base64,' + Buffer.from([0x89, 0x50, 0x4e, 0x47, 13, 10, 26, 10, 0, 0, 0, 0]).toString('base64');
        assert.equal(parseDataUrl(png).mime, 'image/png');
        assert.throws(() => parseDataUrl('data:image/svg+xml;base64,' + Buffer.from('<svg onload=alert(1)>').toString('base64')), Invalid);
        assert.throws(() => parseDataUrl('data:image/png;base64,' + Buffer.from('<html>not a png').toString('base64')), Invalid);
        assert.throws(() => parseDataUrl('data:image/jpeg;base64,' + Buffer.alloc(500 * 1024, 0xff).toString('base64')), Invalid);
    });
});

describe('pages', () => {
    const row = {
        hub_user_id: '1', public_id: 'pubid12345678', member_type: 'realtor', hub_name: 'Pat </script><script>alert(1)</script>', hub_email: 'pat@example.com',
        display_name: 'Jane </script><script>alert(1)</script>', brokerage: 'A & B', primary_color: '#112233', export_json: JSON.stringify({ disclaimer: '<b>bold</b>' }),
    };
    const me = profileView(row);
    const pages = {
        dashboard: renderPage({ member: row, me, hubUrl: 'https://hub.example' }),
        flyers: renderFlyers({ member: row, me }),
        branding: renderBranding({ member: row, me }),
        embed: renderEmbed({ brand: { name: 'Jane </script><script>alert(1)</script>', brokerage: 'A & B' }, data: null }),
        signin: renderSignin({ hubLaunchUrl: 'https://hub.example/launch', reason: 'not-eligible' }),
    };
    test('member text is escaped and kept out of script context', () => {
        for (const [name, html] of Object.entries(pages)) {
            assert.ok(!html.includes('<script>alert(1)'), name);
        }
        assert.ok(pages.dashboard.includes('Jane &lt;/script&gt;'));
        assert.ok(pages.dashboard.includes('&lt;b&gt;bold&lt;/b&gt;'));
        assert.ok(pages.flyers.includes('\\u003c/script>'));
    });
    test('every inline script parses', () => {
        for (const [name, html] of Object.entries(pages)) {
            const scripts = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map(m => m[1]);
            assert.ok(scripts.length, name);
            scripts.forEach(code => assert.doesNotThrow(() => new vm.Script(code), name));
        }
    });
    test('white by default with a theme switch', () => {
        assert.match(pages.dashboard, /<html lang="en" data-theme="light">/);
        assert.match(pages.dashboard, /id="theme-btn"/);
    });
});

describe('worker', { skip: !hasSqlite() && 'sqlite3 not installed' }, () => {
    const makeEnv = () => ({ HISTORY: seed(freshDb(...MIG)), DB: sneak(), APP: freshDb(APP_MIG), HUB_LAUNCH_SECRET: SECRET, HUB_URL: 'https://hub.example' });
    const go = (env, path, init = {}) => worker.fetch(new Request('https://m.example' + path, { redirect: 'manual', ...init }), env, {});
    async function signIn(env, over) {
        const t = await signMarketInsightsLaunch(launchPayload(over), SECRET);
        const res = await go(env, '/auth/launch?t=' + encodeURIComponent(t) + '&next=' + encodeURIComponent('/flyers'));
        return { res, t, cookie: (res.headers.get('Set-Cookie') || '').split(';')[0] };
    }

    test('branding from SNEAK: active sites only, unsafe URLs and colors dropped', async () => {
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
    test('member pages and the market API need a session', async () => {
        const env = makeEnv();
        const page = await go(env, '/flyers?size=story');
        assert.equal(page.status, 303);
        assert.equal(page.headers.get('Location'), '/signin?next=%2Fflyers%3Fsize%3Dstory');
        assert.equal((await go(env, '/api/market/summary')).status, 401);
        assert.equal((await go(env, '/api/me')).status, 401);
        const signin = await go(env, '/signin?next=/flyers');
        assert.equal(signin.status, 200);
        assert.match(await signin.text(), /hub\.example\/api\/tools\/market-insights\/launch\?next=%2Fflyers/);
        assert.equal((await go(env, '/auth/dev')).status, 404); // dev sign-in is off unless DEV_LOGIN=1 on localhost
    });
    test('hub launch opens a session once; the link cannot be reused', async () => {
        const env = makeEnv();
        const { res, t, cookie } = await signIn(env);
        assert.equal(res.status, 303);
        assert.equal(res.headers.get('Location'), '/flyers');
        assert.match(res.headers.get('Set-Cookie'), /^mi_session=[\w-]+; Path=\/; HttpOnly; Secure; SameSite=Lax; Max-Age=604800$/);
        const again = await go(env, '/auth/launch?t=' + encodeURIComponent(t));
        assert.equal(again.headers.get('Location'), '/signin?reason=invalid');
        const dash = await go(env, '/', { headers: { Cookie: cookie } });
        assert.equal(dash.status, 200);
        assert.match(dash.headers.get('Cache-Control'), /no-store/);
        assert.match(dash.headers.get('Content-Security-Policy'), /frame-ancestors 'self'/);
        assert.match(await dash.text(), /Pat Agent/);
        const api = await go(env, '/api/market/summary?seg=all|all|all&period=2026-11', { headers: { Cookie: cookie } });
        assert.equal(api.status, 200);
        assert.match(api.headers.get('Cache-Control'), /^private/);
        assert.equal((await go(env, '/api/market/summary?seg=bad', { headers: { Cookie: cookie } })).status, 400);
        const notEligible = await signIn(env, { type: 'affiliate' });
        assert.equal(notEligible.res.headers.get('Location'), '/signin?reason=not-eligible');
    });
    test('saving branding: same-origin JSON only, validated, and images served publicly', async () => {
        const env = makeEnv();
        const { cookie } = await signIn(env);
        const send = (method, path, body, origin = 'https://m.example') => go(env, path, { method, headers: { Cookie: cookie, 'Content-Type': 'application/json', ...(origin ? { Origin: origin } : {}) }, body: JSON.stringify(body) });
        assert.equal((await send('PUT', '/api/me', { display_name: 'X' }, null)).status, 403);
        assert.equal((await send('PUT', '/api/me', { display_name: 'X' }, 'https://evil.example')).status, 403);
        assert.equal((await send('PUT', '/api/me', { primary_color: 'url(x)' })).status, 400);
        const ok = await send('PUT', '/api/me', { display_name: 'Pat A.', brokerage: 'Sun Realty', phone: '239-555-0100', primary_color: '#0f2a4a', export: { showPhone: false } });
        assert.equal(ok.status, 200);
        const me = await ok.json();
        assert.equal(me.brand.display_name, 'Pat A.');
        assert.equal(me.export.showPhone, false);
        const png = 'data:image/png;base64,' + Buffer.from([0x89, 0x50, 0x4e, 0x47, 13, 10, 26, 10, 1, 2, 3]).toString('base64');
        const up = await (await send('POST', '/api/me/asset', { kind: 'logo', data: png })).json();
        assert.match(up.url, /^\/asset\/[\w-]{16,32}$/);
        const img = await go(env, up.url);
        assert.equal(img.headers.get('Content-Type'), 'image/png');
        assert.match(img.headers.get('Content-Security-Policy'), /sandbox/);
        assert.equal((await send('DELETE', '/api/me/asset/logo', undefined)).status, 200);
        assert.equal((await go(env, up.url)).status, 404);
        // The embed shows saved branding (phone hidden by the export setting) without any session.
        const embed = await go(env, '/embed?area=city:NAPLES&agent=' + me.publicId);
        assert.equal(embed.status, 200);
        assert.match(embed.headers.get('Content-Security-Policy'), /frame-ancestors \*/);
        const html = await embed.text();
        assert.match(html, /Pat A\./);
        assert.ok(!html.includes('239-555-0100'));
        assert.match(html, /"value":750000/);
    });
    test('embed is public and never fails a card on bad parameters', async () => {
        const env = makeEnv();
        const res = await go(env, '/embed?area=state:XX&metric=nope&site=jane');
        assert.equal(res.status, 200);
        const html = await res.text();
        assert.match(html, /Sun Realty/);
        assert.match(html, /"seg":"all\|all\|all"/);
    });
    test('sign out ends the session; unknown routes and methods are refused', async () => {
        const env = makeEnv();
        const { cookie } = await signIn(env);
        const out = await go(env, '/auth/logout', { method: 'POST', headers: { Cookie: cookie, Origin: 'https://m.example' } });
        assert.equal(out.headers.get('Location'), '/signin?reason=signed-out');
        assert.match(out.headers.get('Set-Cookie'), /Max-Age=0/);
        assert.equal((await go(env, '/', { headers: { Cookie: cookie } })).status, 303);
        assert.equal((await go(env, '/api/market/options', { method: 'POST', headers: { Origin: 'https://m.example' } })).status, 405);
        assert.equal((await go(env, '/admin')).status, 404);
        const h = await (await go(env, '/health')).json();
        assert.equal(h.lastMonth, '2026-12');
    });
});
