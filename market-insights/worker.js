/**
 * market-insights/worker.js
 *
 * Market Insights: the Domus replacement. Read-only; makes no Bridge calls.
 *   /                 dashboard page (?area=&type=&band=&metric=&period=&site=)
 *   /embed            chart card for agent and broker websites (iframe)
 *   /api/market/*     JSON (see api.js)
 *   /health
 * Bindings: HISTORY (mls-history, read), DB (sneak-idx-production, read: agent branding for ?site=).
 */

import { handleApi, BadRequest } from './api.js';
import { renderPage } from './ui.js';
import { renderEmbed } from './embed.js';

const API_TTL = 3600;          // aggregates change once a night
const PAGE_TTL = 300;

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

function csp(frameAncestors) {
    return [
        "default-src 'self'",
        "script-src 'self' 'unsafe-inline'",
        "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com",
        "font-src https://fonts.gstatic.com",
        "img-src 'self' https: data:",
        "connect-src 'self'",
        `frame-ancestors ${frameAncestors}`,
        "base-uri 'none'",
        "form-action 'self'",
    ].join('; ');
}

function json(body, status = 200, ttl = 0) {
    return new Response(JSON.stringify(body), {
        status,
        headers: {
            ...BASE_HEADERS,
            'Content-Type': 'application/json; charset=utf-8',
            'Cache-Control': ttl ? `public, max-age=300, s-maxage=${ttl}` : 'no-store',
        },
    });
}

function html(body, frameAncestors, ttl = PAGE_TTL) {
    return new Response(body, {
        headers: {
            ...BASE_HEADERS,
            'Content-Type': 'text/html; charset=utf-8',
            'Cache-Control': `public, max-age=60, s-maxage=${ttl}`,
            'Content-Security-Policy': csp(frameAncestors),
        },
    });
}

async function cached(req, ctx, make) {
    if (req.method !== 'GET') return make();
    const cache = typeof caches !== 'undefined' ? caches.default : null;
    const key = new Request(new URL(req.url).toString(), { method: 'GET' });
    const hit = cache && await cache.match(key);
    if (hit) return hit;
    const res = await make();
    if (cache && res.ok && ctx?.waitUntil) ctx.waitUntil(cache.put(key, res.clone()));
    return res;
}

export default {
    async fetch(req, env, ctx) {
        const url = new URL(req.url);
        if (req.method !== 'GET' && req.method !== 'HEAD') return json({ error: 'read-only' }, 405);

        if (url.pathname === '/health') {
            try {
                // One segment only, so the (grain, seg, period) index answers it.
                const r = await env.HISTORY.prepare("SELECT period AS last, computed_at AS computed FROM agg_period WHERE grain = 'month' AND seg = 'all|all|all' ORDER BY period DESC LIMIT 1").first();
                return json({ service: 'market-insights', status: 'ok', lastMonth: r?.last || null, computedAt: r?.computed || null });
            } catch (err) {
                console.error(JSON.stringify({ path: '/health', error: err.message }));
                return json({ service: 'market-insights', status: 'degraded', error: 'market data unavailable' }, 503);
            }
        }

        if (url.pathname.startsWith('/api/market/')) {
            return cached(req, ctx, async () => {
                try {
                    const body = await handleApi(env.HISTORY, url);
                    return body ? json(body, 200, API_TTL) : json({ error: 'not found' }, 404);
                } catch (err) {
                    if (err instanceof BadRequest) return json({ error: err.message }, 400);
                    console.error(JSON.stringify({ path: url.pathname, error: err.message }));
                    return json({ error: 'market data unavailable' }, 503);
                }
            });
        }

        if (url.pathname === '/' || url.pathname === '/embed') {
            return cached(req, ctx, async () => {
                const brand = await loadBranding(env, url.searchParams.get('site'));
                return url.pathname === '/'
                    ? html(renderPage({ brand }), "'self'")
                    : html(renderEmbed({ brand }), '*');
            });
        }

        return new Response('Not found', { status: 404, headers: BASE_HEADERS });
    },
};
