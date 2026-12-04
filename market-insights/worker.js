/**
 * market-insights/worker.js
 *
 * Market Insights: the Domus replacement. Makes no Bridge calls.
 * Members only (signed in through the CCOR Member Hub, see auth.js):
 *   /                 dashboard          /flyers   flyer studio          /branding  saved branding
 *   /api/market/*     market JSON (api.js)          /api/me*  branding + export settings (profile.js)
 * Public:
 *   /embed            chart card for agent and broker websites (numbers rendered on the server)
 *   /asset/<id>       a member's uploaded headshot or logo (random ids, used by embeds)
 *   /signin, /auth/launch, /auth/logout, /health
 * Bindings: HISTORY (mls-history, read), APP (market-insights-app: sessions, profiles, images),
 *           DB (sneak-idx-production, read: SNEAK branding for ?site=).
 * Vars/secrets: HUB_URL, HUB_LAUNCH_SECRET (shared with the Member Hub), DEV_LOGIN (local only).
 */

import { handleApi, getEmbedData, BadRequest, latestCompleteMonth, areaLabel } from './api.js';
import { handleExplore, getReport } from './query.js';
import { renderReview, renderReviewShare, renderInfographic } from './review.js';
import { renderPage } from './ui.js';
import { renderEmbed } from './embed.js';
import { renderSignin } from './shell.js';
import { renderBranding } from './branding.js';
import { renderFlyers } from './flyers.js';
import { renderExplore } from './explore.js';
import { verifyLaunch, startSession, currentMember, endSession, sessionCookie, safeNext, devLoginAllowed, randomToken } from './auth.js';
import { handleMe, profileView, loadAgentBrand, serveAsset, Invalid } from './profile.js';

const API_TTL = 3600;          // aggregates change once a night
const EMBED_TTL = 1800;

const SITE_RE = /^[A-Za-z0-9_-]{1,64}$/;
const COLOR_RE = /^#[0-9a-fA-F]{3}([0-9a-fA-F]{3})?$/;

function safeUrl(v) {
    try {
        const u = new URL(v);
        return u.protocol === 'https:' ? u.toString() : null;
    } catch { return null; }
}

/** Agent/broker branding from the SNEAK profile, sanitised. Null when absent or invalid. */
export async function loadBranding(env, siteId) {
    if (!siteId || !SITE_RE.test(siteId) || !env.DB) return null;
    // ?site= is the public site_key the SNEAK embeds already use (data-site); only active sites are branded.
    const r = await env.DB.prepare(
        `SELECT b.display_name, b.brokerage, b.logo_url, b.agent_photo_url, b.primary_color, b.secondary_color, b.phone, b.email, b.website_url
         FROM sneak_sites s JOIN sneak_branding b ON b.site_id = s.id WHERE s.site_key = ? AND s.status = 'active'`
    ).bind(siteId).first().catch(() => null);
    if (!r) return null;
    const str = (v, n) => (typeof v === 'string' && v.trim() ? v.trim().slice(0, n) : null);
    return {
        site: siteId,
        name: str(r.display_name, 80),
        brokerage: str(r.brokerage, 80),
        logo: safeUrl(r.logo_url),
        photo: safeUrl(r.agent_photo_url),
        primary: COLOR_RE.test(r.primary_color || '') ? r.primary_color : null,
        secondary: COLOR_RE.test(r.secondary_color || '') ? r.secondary_color : null,
        phone: str(r.phone, 30),
        email: str(r.email, 120),
        website: safeUrl(r.website_url),
    };
}

const BASE_HEADERS = {
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'strict-origin-when-cross-origin',
};

function csp(frameAncestors, extraConnect = '') {
    return [
        "default-src 'self'",
        "script-src 'self' 'unsafe-inline'",
        "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com",
        "font-src https://fonts.gstatic.com data:",
        "img-src 'self' https: data: blob:",
        `connect-src 'self'${extraConnect}`,
        `frame-ancestors ${frameAncestors}`,
        "base-uri 'none'",
        "form-action 'self'",
    ].join('; ');
}

function json(body, status = 200, extra = {}) {
    return new Response(JSON.stringify(body), {
        status,
        headers: { ...BASE_HEADERS, 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', ...extra },
    });
}

function html(body, { frameAncestors = "'none'", cache = 'private, no-store', connect = '', status = 200, cookie } = {}) {
    const headers = new Headers({ ...BASE_HEADERS, 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': cache, 'Content-Security-Policy': csp(frameAncestors, connect) });
    if (cookie) headers.append('Set-Cookie', cookie);
    return new Response(body, { status, headers });
}

function redirect(location, cookie) {
    const headers = new Headers({ ...BASE_HEADERS, Location: location, 'Cache-Control': 'no-store' });
    if (cookie) headers.append('Set-Cookie', cookie);
    return new Response(null, { status: 303, headers });
}

/** Shared edge cache for market JSON. Only reached after the member check; the browser copy stays private. */
async function cachedApi(req, ctx, make) {
    const cache = typeof caches !== 'undefined' ? caches.default : null;
    const key = new Request(new URL(req.url).toString(), { method: 'GET' });
    let res = cache && await cache.match(key);
    if (!res) {
        res = await make();
        if (cache && res.ok && ctx?.waitUntil) {
            const shared = new Response(res.clone().body, res);
            shared.headers.set('Cache-Control', `public, s-maxage=${API_TTL}`);
            ctx.waitUntil(cache.put(key, shared));
        }
    }
    const out = new Response(res.body, res);
    out.headers.set('Cache-Control', res.ok ? 'private, max-age=300' : 'no-store');
    return out;
}

const hubUrl = env => (env.HUB_URL && /^https:\/\//.test(env.HUB_URL) ? env.HUB_URL.replace(/\/$/, '') : null);
function hubLaunchUrl(env, next) {
    const hub = hubUrl(env);
    return hub ? `${hub}/api/tools/market-insights/launch?next=${encodeURIComponent(safeNext(next))}` : '/signin';
}

const MEMBER_PAGES = { '/': renderPage, '/explore': renderExplore, '/review': renderReview, '/infographic': renderInfographic, '/flyers': renderFlyers, '/branding': renderBranding };
const WRITE_ROUTES = /^\/(auth\/logout|api\/me(\/asset(\/(photo|logo|hub-photo))?)?)$/;

export default {
    async fetch(req, env, ctx) {
        const url = new URL(req.url);
        const path = url.pathname;
        const method = req.method;

        if (!['GET', 'HEAD'].includes(method)) {
            if (!WRITE_ROUTES.test(path)) return json({ error: 'method not allowed' }, 405);
            // Writes only from our own pages (SameSite=Lax already blocks cross-site cookies; this is the second lock).
            if (req.headers.get('Origin') !== url.origin) return json({ error: 'cross-site request refused' }, 403);
        }

        if (path === '/health') {
            try {
                // One segment only, so the (grain, seg, period) index answers it.
                const r = await env.HISTORY.prepare("SELECT period AS last, computed_at AS computed FROM agg_period WHERE grain = 'month' AND seg = 'all|all|all' ORDER BY period DESC LIMIT 1").first();
                return json({ service: 'market-insights', status: 'ok', lastMonth: r?.last || null, computedAt: r?.computed || null });
            } catch (err) {
                console.error(JSON.stringify({ path: '/health', error: err.message }));
                return json({ service: 'market-insights', status: 'degraded', error: 'market data unavailable' }, 503);
            }
        }

        // ---------- public ----------
        if (path === '/embed') {
            const cache = typeof caches !== 'undefined' ? caches.default : null;
            const key = new Request(url.toString(), { method: 'GET' });
            const hit = cache && await cache.match(key);
            if (hit) return hit;
            let data = null;
            try { data = await getEmbedData(env.HISTORY, url.searchParams); } catch (err) { console.error(JSON.stringify({ path, error: err.message })); }
            const brand = await loadAgentBrand(env.APP, url.searchParams.get('agent')) || await loadBranding(env, url.searchParams.get('site'));
            const res = html(renderEmbed({ brand, data, theme: url.searchParams.get('theme') }), { frameAncestors: '*', cache: data ? `public, max-age=300, s-maxage=${EMBED_TTL}` : 'no-store' });
            if (cache && data && ctx?.waitUntil) ctx.waitUntil(cache.put(key, res.clone()));
            return res;
        }
        if (path === '/share/review') {
            // Public Market Review a member sends to clients. Numbers come from the server, cached at the edge.
            const cache = typeof caches !== 'undefined' ? caches.default : null;
            const key = new Request(url.toString(), { method: 'GET' });
            const hit = cache && await cache.match(key);
            if (hit) return hit;
            const area = url.searchParams.get('area') || 'all';
            const q = new URLSearchParams(url.searchParams);
            ['area', 'agent', 'theme', 'site'].forEach(k => q.delete(k));
            const m = /^(county|city|zip):(.{1,40})$/.exec(area);
            if (m) q.set(m[1], m[2]);
            let data = null;
            try { data = await getReport(env.HISTORY, q, latestCompleteMonth()); }
            catch (err) { if (!(err instanceof BadRequest)) console.error(JSON.stringify({ path, error: err.message })); }
            const brand = await loadAgentBrand(env.APP, url.searchParams.get('agent'));
            const res = html(renderReviewShare({ data, areaLabel: m ? areaLabel(area) : 'Lee, Collier & Hendry', brand, theme: url.searchParams.get('theme') }),
                { frameAncestors: '*', cache: data ? `public, max-age=300, s-maxage=${EMBED_TTL}` : 'no-store' });
            if (cache && data && ctx?.waitUntil) ctx.waitUntil(cache.put(key, res.clone()));
            return res;
        }
        const asset = /^\/asset\/([A-Za-z0-9_-]{16,32})$/.exec(path);
        if (asset) return (await serveAsset(env.APP, asset[1])) || new Response('Not found', { status: 404, headers: BASE_HEADERS });

        if (path === '/signin') {
            const next = safeNext(url.searchParams.get('next') || '/');
            if (await currentMember(req, env.APP)) return redirect(next);
            return html(renderSignin({ hubLaunchUrl: hubLaunchUrl(env, next), reason: url.searchParams.get('reason'), devLogin: devLoginAllowed(env, url) }));
        }
        if (path === '/auth/launch') {
            const v = await verifyLaunch(url.searchParams.get('t'), env.HUB_LAUNCH_SECRET);
            if (!v.ok) return redirect('/signin?reason=' + v.reason);
            let token;
            try { token = await startSession(env.APP, v.member, v.nonce, v.exp); }
            catch (err) {
                // A reused nonce is the usual cause (link opened twice); ask the member to launch again.
                console.error(JSON.stringify({ path, error: err.message }));
                return redirect('/signin?reason=invalid');
            }
            return redirect(safeNext(url.searchParams.get('next') || '/'), sessionCookie(token));
        }
        if (path === '/auth/dev' && devLoginAllowed(env, url)) {
            const token = await startSession(env.APP, { id: 'dev-member', type: 'realtor', name: 'Test Member', email: 'test.member@example.com', org: 'Sample Realty', photo: null }, randomToken(16), Math.floor(Date.now() / 1000) + 60);
            return redirect('/', sessionCookie(token));
        }
        if (path === '/auth/logout' && method === 'POST') {
            await endSession(req, env.APP);
            return redirect('/signin?reason=signed-out', sessionCookie('', 0));
        }

        // ---------- members only ----------
        const isApi = path.startsWith('/api/');
        if (!MEMBER_PAGES[path] && !isApi) return new Response('Not found', { status: 404, headers: BASE_HEADERS });
        const member = await currentMember(req, env.APP);
        if (!member) {
            return isApi ? json({ error: 'sign in required' }, 401) : redirect('/signin?next=' + encodeURIComponent(path + url.search));
        }

        if (path.startsWith('/api/market/')) {
            if (method !== 'GET' && method !== 'HEAD') return json({ error: 'method not allowed' }, 405);
            return cachedApi(req, ctx, async () => {
                try {
                    const body = await handleApi(env.HISTORY, url) ?? await handleExplore(env.HISTORY, url, latestCompleteMonth());
                    return body ? json(body) : json({ error: 'not found' }, 404);
                } catch (err) {
                    if (err instanceof BadRequest) return json({ error: err.message }, 400);
                    console.error(JSON.stringify({ path, error: err.message }));
                    return json({ error: 'market data unavailable' }, 503);
                }
            });
        }
        if (path === '/api/me' || path.startsWith('/api/me/')) {
            try {
                const r = await handleMe(req, env.APP, member, path);
                return r ? json(r.body, r.status) : json({ error: 'not found' }, 404);
            } catch (err) {
                if (err instanceof Invalid) return json({ error: err.message }, 400);
                console.error(JSON.stringify({ path, error: err.message }));
                return json({ error: 'could not save' }, 500);
            }
        }
        if (isApi) return json({ error: 'not found' }, 404);

        const page = MEMBER_PAGES[path]({ member, me: profileView(member), hubUrl: hubUrl(env) });
        return html(page, { frameAncestors: "'self'", connect: path === '/flyers' || path === '/infographic' ? ' https://fonts.googleapis.com https://fonts.gstatic.com' : '' });
    },
};
