import { readPublicPropertyDetails, publicPropertySections, publicHttps } from './sneak-shared/property-fields.js';
/**
 * SNEAK IDX Worker (sneak-idx-worker)
 * Multi-tenant IDX API & Service — Phase 2.1 Production Hardened Foundation
 * 
 * Provides versioned /idx/v1/... endpoints for multi-tenant real estate search,
 * lightweight map viewport queries, tenant configuration, dynamic branding,
 * parameterized D1 SQL search, listing detail & media retrieval, lead capture,
 * embed session bootstrap, and event-routed cron synchronization.
 * 
 * Isolated & Production-Safe: Connects to sneak_listings and sneak_* tables in
 * community-idx D1 without modifying legacy ListingsWorker or existing production routes.
 */

import {
    buildTenantListingScope,
    isListingIdxEligible,
    applyListingDisplayControls,
    buildCommonListingFilters,
    buildListingOrderClause,
    countyNameSQL,
    escapeLocationLike,
    normalizeLocationText
} from './sneak-shared/idx-query.js';
import { renderPropertyPage } from './sneak-shared/property-page.js';
import { publicListingPage, publishedListingLinks } from './sneak-shared/listing-pages.js';
import { getListingMediaUrls } from './sneak-shared/listing-media.js';
export { getListingMediaUrls };
import { notifyOwner } from './sneak-shared/notify-owner.js';
import { buyerPortalPath, matchBuyerPortal } from './sneak-shared/buyer-routes.js';
import { isAccountEntitled } from './sneak-shared/entitlement.js';
import { recordWebsiteVisit } from './sneak-shared/website-traffic.js';

export const SNEAK_IDX_BUILD = '2026.12.14.1';

function capabilityEnabled(value, defaultValue = true) {
    if (value === undefined || value === null || value === '') return defaultValue;
    return ['1', 'true', 'yes', 'on'].includes(String(value).trim().toLowerCase());
}

function safePublicWorkerUrl(value) {
    if (!value) return '';
    try {
        const parsed = new URL(String(value));
        return parsed.protocol === 'https:' ? parsed.origin : '';
    } catch {
        return '';
    }
}

export default {
    async fetch(req, env, ctx) {
        const url = new URL(req.url);
        const origin = req.headers.get('Origin') || '';
        const referer = req.headers.get('Referer') || '';

        if (url.pathname === '/idx/v1/website-visit' && req.method === 'POST') {
            try {
                return await recordWebsiteVisit(req, env.DB, env.WEBSITE_VISIT_LIMIT);
            } catch (error) {
                console.error('website_visit_failed', error?.name);
                return new Response(null, { status: 503, headers: { 'Cache-Control': 'no-store' } });
            }
        }

        const property = url.pathname.match(/^\/property\/([^/]+)\/([a-z0-9-]{1,64})(?:\/(view|share|inquiry))?$/);
        if (property) return publicListingPage(req, env, ctx, property, renderPropertyPage, handleLeadSubmission);

        // 1. Handle CORS Preflight Requests
        if (req.method === 'OPTIONS') {
            return await handleCorsPreflight(req, url, env);
        }

        // 2. Public Health Check (Does not require tenant auth or session)
        if (url.pathname === '/idx/v1/health') {
            return jsonResponse({
                status: 'ok',
                service: 'sneak-idx-worker',
                version: '2.1.0',
                build: SNEAK_IDX_BUILD,
                dataset: 'sneak_listings',
                environment: env.SNEAK_ENV || 'staging',
                timestamp: new Date().toISOString()
            }, 200, '*');
        }

        // 2b. Public HMAC-signed Unsubscribe & Browser View for Email Studio
        if (url.pathname === '/idx/v1/email-studio/unsubscribe' && req.method === 'GET') {
            return await handleEmailStudioUnsubscribe(url, env);
        }
        const studioViewMatch = url.pathname.match(/^\/idx\/v1\/email-studio\/view\/([a-zA-Z0-9-]+)$/);
        if (studioViewMatch && req.method === 'GET') {
            return await handleEmailStudioView(studioViewMatch[1], env);
        }

        const buyerPortal = matchBuyerPortal(url.pathname);
        if (buyerPortal?.signIn) {
            if (!env.BUYER_AUTH) return new Response('Sign-in is temporarily unavailable.', { status: 503 });
            return env.BUYER_AUTH.fetch(new Request(req, { redirect: 'manual' }));
        }
        if ((buyerPortal || url.pathname === '/portal') && req.method === 'GET') {
            return handleHostedPortal(req, env, buyerPortal?.siteKey);
        }

        // 3. Static Assets & Dynamic CSP Worker-First Handling
        if (!url.pathname.startsWith('/idx/v1/')) {
            if (env.ASSETS) {
                // Intercept search and quick-search UI HTML to dynamically attach strict frame-ancestors CSP
                const isSearchHtml = url.pathname === '/' || url.pathname === '/search' || url.pathname === '/search/' || url.pathname.startsWith('/capture') || url.pathname.startsWith('/quick-search') || url.pathname.endsWith('/search/index.html') || url.pathname.endsWith('.html');
                const siteKey = url.searchParams.get('site');

                if (isSearchHtml && siteKey) {
                    return await handleStaticWithCSP(req, siteKey, env);
                }
                return await env.ASSETS.fetch(req);
            }
            return jsonResponse({ error: 'NotFound', message: 'SNEAK IDX API endpoints are under /idx/v1/' }, 404);
        }

        // 4. Route: GET /idx/v1/bootstrap?site=SITE_KEY
        // Special endpoint called directly from member host via embed.js to authenticate domain and issue session
        if (url.pathname === '/idx/v1/bootstrap' && req.method === 'GET') {
            return await handleBootstrap(req, url, env);
        }

        // 5. Extract Site Key
        let siteKey = url.searchParams.get('site');
        if (!siteKey && req.method === 'POST') {
            siteKey = await peekSiteKeyFromPost(req.clone());
        }

        if (!siteKey) {
            return jsonResponse({
                error: 'MissingSiteKey',
                message: 'A valid SNEAK site key (?site=...) is required.'
            }, 400);
        }

        let allowedOrigin = origin || null;
        try {
            // 6. Tenant Resolution & Session Authorization
            const authResult = await resolveAndAuthorizeRequest(req, siteKey, origin, referer, env);
            if (!authResult.authorized) {
                return jsonResponse({
                    error: authResult.error || 'Unauthorized',
                    message: authResult.message || 'Access denied for this site key or session.'
                }, authResult.status || 403);
            }

            const { site, branding } = authResult;
            allowedOrigin = authResult.allowedOrigin;

            // --- ROUTE: GET /idx/v1/config ---
            if (url.pathname === '/idx/v1/config' && req.method === 'GET') {
                return await handleGetConfig(url, site, branding, env, allowedOrigin);
            }

            // --- ROUTE: GET /idx/v1/locations (Autocomplete / Quick Search) ---
            if ((url.pathname === '/idx/v1/locations' || url.pathname === '/idx/v1/autocomplete') && req.method === 'GET') {
                return await handleLocations(url, site, env, allowedOrigin);
            }

            // --- ROUTE: GET /idx/v1/search ---
            if (url.pathname === '/idx/v1/search' && req.method === 'GET') {
                return await handleSearch(url, site, branding, env, ctx, allowedOrigin);
            }

            // --- ROUTE: GET /idx/v1/map ---
            if (url.pathname === '/idx/v1/map' && req.method === 'GET') {
                return await handleMap(url, site, env, ctx, allowedOrigin);
            }

            // --- ROUTE: GET /idx/v1/listings/summary?keys=key1,key2 ---
            if (url.pathname === '/idx/v1/listings/summary' && req.method === 'GET') {
                return await handleListingSummaries(url, site, env, allowedOrigin);
            }

            // --- ROUTE: GET /idx/v1/shared-list/:publicSlug ---
            const sharedListMatch = url.pathname.match(/^\/idx\/v1\/shared-list\/([^/]+)$/);
            if (sharedListMatch && req.method === 'GET') {
                return await handlePublicSharedList(decodeURIComponent(sharedListMatch[1]), site, env, allowedOrigin);
            }

            // --- ROUTE: GET /idx/v1/listing/:listingKey/media ---
            const mediaMatch = url.pathname.match(/^\/idx\/v1\/listing\/([^/]+)\/media$/);
            if (mediaMatch && req.method === 'GET') {
                const listingKey = decodeURIComponent(mediaMatch[1]);
                return await handleListingMedia(listingKey, site, req, env, ctx, allowedOrigin);
            }

            // --- ROUTE: GET /idx/v1/listing/:listingKey ---
            const listingMatch = url.pathname.match(/^\/idx\/v1\/listing\/([^/]+)$/);
            if (listingMatch && req.method === 'GET') {
                const listingKey = decodeURIComponent(listingMatch[1]);
                return await handleListingDetail(listingKey, site, req, env, ctx, allowedOrigin);
            }

            // --- ROUTE: GET /idx/v1/agent/:mlsId/listings ---
            const agentMatch = url.pathname.match(/^\/idx\/v1\/agent\/([^/]+)\/listings$/);
            if (agentMatch && req.method === 'GET') {
                const agentMlsId = decodeURIComponent(agentMatch[1]);
                return await handleAgentListings(agentMlsId, url, site, env, allowedOrigin);
            }

            // --- ROUTE: GET /idx/v1/open-houses ---
            if (url.pathname === '/idx/v1/open-houses' && req.method === 'GET') {
                return await handleOpenHouses(url, site, env, allowedOrigin);
            }

            // --- ROUTE: POST /idx/v1/lead ---
            if (url.pathname === '/idx/v1/lead' && req.method === 'POST') {
                return await handleLeadSubmission(req, site, env, ctx, allowedOrigin);
            }

            // --- ROUTE: POST /idx/v1/email-studio/send-test ---
            if (url.pathname === '/idx/v1/email-studio/send-test' && req.method === 'POST') {
                return await handleEmailStudioSendTest(req, site, branding, env, allowedOrigin);
            }

            // --- ROUTE: GET/POST /idx/v1/email-studio/lists ---
            if (url.pathname === '/idx/v1/email-studio/lists' && req.method === 'GET') {
                return await handleEmailStudioGetLists(site, env, allowedOrigin);
            }
            if (url.pathname === '/idx/v1/email-studio/lists' && req.method === 'POST') {
                return await handleEmailStudioCreateList(req, site, env, allowedOrigin);
            }

            // --- ROUTE: GET/POST /idx/v1/email-studio/lists/:listId/contacts ---
            const listContactsMatch = url.pathname.match(/^\/idx\/v1\/email-studio\/lists\/([^/]+)\/contacts$/);
            if (listContactsMatch && req.method === 'GET') {
                return await handleEmailStudioGetContacts(decodeURIComponent(listContactsMatch[1]), site, env, allowedOrigin);
            }
            if (listContactsMatch && req.method === 'POST') {
                return await handleEmailStudioAddContact(req, decodeURIComponent(listContactsMatch[1]), site, env, allowedOrigin);
            }

            // --- ROUTE: DELETE /idx/v1/email-studio/lists/:listId/contacts/:contactId ---
            const delContactMatch = url.pathname.match(/^\/idx\/v1\/email-studio\/lists\/([^/]+)\/contacts\/([^/]+)$/);
            if (delContactMatch && req.method === 'DELETE') {
                return await handleEmailStudioDeleteContact(
                    decodeURIComponent(delContactMatch[1]),
                    decodeURIComponent(delContactMatch[2]),
                    site,
                    env,
                    allowedOrigin
                );
            }

            // --- ROUTE: POST /idx/v1/email-studio/send-list ---
            if (url.pathname === '/idx/v1/email-studio/send-list' && req.method === 'POST') {
                return await handleEmailStudioSendList(req, url, site, branding, env, allowedOrigin);
            }

            // --- ROUTE: GET/POST /idx/v1/email-studio/drafts ---
            if (url.pathname === '/idx/v1/email-studio/drafts' && req.method === 'GET') {
                return await handleEmailStudioGetDrafts(site, env, allowedOrigin);
            }
            if (url.pathname === '/idx/v1/email-studio/drafts' && req.method === 'POST') {
                return await handleEmailStudioSaveDraft(req, site, env, allowedOrigin);
            }
            const draftMatch = url.pathname.match(/^\/idx\/v1\/email-studio\/drafts\/([^/]+)$/);
            if (draftMatch && req.method === 'GET') {
                return await handleEmailStudioGetDraft(decodeURIComponent(draftMatch[1]), site, env, allowedOrigin);
            }
            if (draftMatch && req.method === 'DELETE') {
                return await handleEmailStudioDeleteDraft(decodeURIComponent(draftMatch[1]), site, env, allowedOrigin);
            }

            return jsonResponse({ error: 'NotFound', message: 'Endpoint not found.' }, 404, allowedOrigin);
        } catch (err) {
            console.error('Unhandled SNEAK Worker Error:', err);
            if (/D1(?:_ERROR|_EXEC_ERROR).*overload/i.test(String(err?.message))) {
                const response = jsonResponse({
                    error: 'InventoryBusy',
                    message: 'Property inventory is temporarily busy. Please try again.'
                }, 503, allowedOrigin);
                response.headers.set('Retry-After', '1');
                return response;
            }
            return jsonResponse({
                error: 'InternalServerError',
                message: 'An unexpected error occurred while processing your request.'
            }, 500, allowedOrigin);
        }
    },

    /**
     * Event-routed Scheduled Cron Handler
     * Dispatches tasks strictly according to event.cron trigger.
     */
    async scheduled(event, env, ctx) {
        console.log(`Starting SNEAK Scheduled Event for cron trigger: ${event.cron}`);
        if (!env.DB) {
            console.warn("DB binding missing, skipping scheduled sync.");
            return;
        }

        switch (event.cron) {
            case "0 */2 * * *":
                try {
                    await syncSneakListings(env);
                } catch (err) {
                    console.error("SNEAK Listing Sync Cron Error:", err);
                }
                break;

            case "*/15 * * * *":
                try {
                    await syncSneakOpenHouses(env);
                } catch (err) {
                    console.error("SNEAK Open House Sync Cron Error:", err);
                }
                break;

            default:
                console.warn(`Unrecognized cron schedule: ${event.cron}. No jobs executed.`);
        }
    }
};

/* ==========================================================================
   WEB CRYPTO HMAC-SHA256 SIGNING & SESSION TOKENS
   ========================================================================== */

function base64UrlEncode(str) {
    const base64 = btoa(str);
    return base64.replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

function base64UrlDecode(str) {
    let base64 = str.replace(/-/g, '+').replace(/_/g, '/');
    while (base64.length % 4) base64 += '=';
    return atob(base64);
}

function arrayBufferToBase64Url(buffer) {
    const bytes = new Uint8Array(buffer);
    let binary = '';
    for (let i = 0; i < bytes.byteLength; i++) {
        binary += String.fromCharCode(bytes[i]);
    }
    return base64UrlEncode(binary);
}

async function getSigningKey(secret) {
    const enc = new TextEncoder();
    return await crypto.subtle.importKey(
        'raw',
        enc.encode(secret),
        { name: 'HMAC', hash: 'SHA-256' },
        false,
        ['sign', 'verify']
    );
}

async function signSessionToken(payload, secret) {
    const header = { alg: 'HS256', typ: 'SNEAK-SESSION' };
    const encodedHeader = base64UrlEncode(JSON.stringify(header));
    const encodedPayload = base64UrlEncode(JSON.stringify(payload));
    const dataToSign = `${encodedHeader}.${encodedPayload}`;

    const key = await getSigningKey(secret);
    const enc = new TextEncoder();
    const signatureBuffer = await crypto.subtle.sign('HMAC', key, enc.encode(dataToSign));
    const encodedSignature = arrayBufferToBase64Url(signatureBuffer);

    return `${dataToSign}.${encodedSignature}`;
}

async function verifySessionToken(token, secret) {
    if (!token || typeof token !== 'string') return null;
    const parts = token.split('.');
    if (parts.length !== 3) return null;

    const [encodedHeader, encodedPayload, encodedSignature] = parts;
    const dataToSign = `${encodedHeader}.${encodedPayload}`;

    try {
        const key = await getSigningKey(secret);
        const enc = new TextEncoder();

        const sigBinary = base64UrlDecode(encodedSignature);
        const sigBytes = new Uint8Array(sigBinary.length);
        for (let i = 0; i < sigBinary.length; i++) {
            sigBytes[i] = sigBinary.charCodeAt(i);
        }

        const isValid = await crypto.subtle.verify('HMAC', key, sigBytes, enc.encode(dataToSign));
        if (!isValid) return null;

        const payload = JSON.parse(base64UrlDecode(encodedPayload));
        const now = Math.floor(Date.now() / 1000);
        if (payload.exp && payload.exp < now) {
            return null; // Expired
        }

        return payload;
    } catch {
        return null;
    }
}

/* ==========================================================================
   TENANT RESOLUTION, BOOTSTRAP & DOMAIN VERIFICATION
   ========================================================================== */

function getSigningSecret(env) {
    if (!env || !env.SNEAK_SIGNING_SECRET || typeof env.SNEAK_SIGNING_SECRET !== 'string' || !env.SNEAK_SIGNING_SECRET.trim()) {
        throw new Error('SNEAK_SIGNING_SECRET is not configured.');
    }
    return env.SNEAK_SIGNING_SECRET.trim();
}

const SENSITIVE_SHARE_QUERY_PARAMS = new Set([
    'auth_code',
    'session',
    'consumer_session',
    'consumersession',
    'member_session',
    'token',
    'access_token',
    'bearer',
    'authorization',
    'bootstrap',
    'bootstrap_token',
    'magic_token',
    'magic_link_token',
    'csess',
    'ccor_listing',
    'ccor_list'
]);

/**
 * Validates a frontend-supplied host-page candidate against active verified
 * tenant domains, then removes every authentication and stale deep-link value.
 * The candidate is never trusted solely because it came from embed.js.
 */
export async function sanitizeMemberShareBaseUrl(db, siteId, candidate, isDev = false) {
    if (!db || !siteId || typeof candidate !== 'string' || !candidate || candidate.length > 2048) return null;
    let parsed;
    try {
        parsed = new URL(candidate);
    } catch {
        return null;
    }
    if (parsed.username || parsed.password) return null;

    const hostname = parsed.hostname.toLowerCase();
    const isLocal = hostname === 'localhost' || hostname === '127.0.0.1' || hostname === '::1';
    if (isLocal) {
        if (!isDev || (parsed.protocol !== 'http:' && parsed.protocol !== 'https:')) return null;
    } else if (parsed.protocol !== 'https:') {
        return null;
    }

    if (!isLocal) {
        const domains = await db.prepare(`
            SELECT domain FROM sneak_domains
            WHERE site_id = ? AND status = 'active' AND verified = 1
        `).bind(siteId).all();
        const authorized = (domains.results || []).some(row => {
            const domain = String(row.domain || '').toLowerCase().trim();
            if (!domain || domain === '*') return false;
            if (domain === hostname) return true;
            if (domain.startsWith('*.')) {
                const root = domain.slice(2);
                return hostname === root || hostname.endsWith('.' + root);
            }
            return false;
        });
        if (!authorized) return null;
    }

    for (const key of [...parsed.searchParams.keys()]) {
        if (SENSITIVE_SHARE_QUERY_PARAMS.has(key.toLowerCase())) parsed.searchParams.delete(key);
    }
    parsed.hash = '';
    return parsed.toString();
}

/**
 * GET /idx/v1/bootstrap?site=SITE_KEY
 * Called directly by embed.js on the embedding member webpage.
 * Validates member Origin against sneak_domains and issues a signed session token.
 */
export async function handleHostedPortal(req, env, routeSiteKey) {
    const url = new URL(req.url);
    const key = routeSiteKey || url.searchParams.get('site') || '';
    const site = await env.DB.prepare(`SELECT s.id,s.site_key,s.status AS site_status,a.status AS account_status,
      COALESCE(NULLIF(b.display_name,''),s.site_name) AS display_name,
      e.status AS entitlement_status,e.grace_until,e.expires_at FROM sneak_sites s
      JOIN sneak_accounts a ON a.id=s.account_id LEFT JOIN sneak_account_entitlements e ON e.account_id=a.id
      LEFT JOIN sneak_branding b ON b.site_id=s.id WHERE s.site_key=?`).bind(key).first();
    if (!site || site.site_status !== 'active' || !isAccountEntitled(site.account_status,site.entitlement_status,site.grace_until,new Date(),site.expires_at)) return new Response('This property search is unavailable.',{status:403});
    const now = Math.floor(Date.now()/1000);
    const session = await signSessionToken({siteKey:site.site_key,siteId:site.id,origin:url.hostname,iat:now,exp:now+1200},getSigningSecret(env));
    const frame = new URL('/search/',url.origin);
    frame.searchParams.set('site',site.site_key);frame.searchParams.set('session',session);frame.searchParams.set('embed','true');
    frame.searchParams.set('detail_flow','1');
    frame.searchParams.set('results_per_page','6');
    frame.searchParams.set('host_page',new URL(buyerPortalPath(site.site_key),url.origin).href);
    if(url.searchParams.get('auth_code'))frame.searchParams.set('auth_code',url.searchParams.get('auth_code'));
    if(url.searchParams.get('ccor_listing'))frame.searchParams.set('ccor_listing',url.searchParams.get('ccor_listing'));
    if(url.searchParams.get('signin')==='1')frame.searchParams.set('signin','1');
    for (const param of ['q','city','location','subdivision','county','zip','postalCode','price','minPrice','maxPrice','beds','baths','propertyType','propertySubType']) {
        const value = url.searchParams.get(param);
        if (value && value.length <= 120) frame.searchParams.set(param,value);
    }
    const savedSearch = url.searchParams.get('saved_search');
    if (/^[a-zA-Z0-9_-]{1,100}$/.test(savedSearch || '')) frame.searchParams.set('saved_search', savedSearch);
    const src=frame.href.replaceAll('&','&amp;').replaceAll('"','&quot;');
    const title = String(site.display_name || 'Secure Property Search').replaceAll('&','&amp;').replaceAll('<','&lt;');
    return new Response(`<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Property Search | ${title}</title></head><body style="margin:0"><iframe src="${src}" title="Secure property search" style="border:0;width:100%;height:100vh;display:block" allow="geolocation"></iframe><script>const u=new URL(location.href);u.searchParams.delete('auth_code');history.replaceState(null,'',u);const frame=document.querySelector('iframe');window.addEventListener('message',event=>{if(event.source!==frame.contentWindow||event.origin!==location.origin||event.data?.type!=='SNEAK_RESIZE')return;if(event.data.siteKey!==new URL(frame.src).searchParams.get('site'))return;const height=Number(event.data.height);const detail=event.data.detailOpen===true;if(Number.isFinite(height)&&height>=140&&height<=(event.data.contentSized===true||detail?24000:3500)){frame.style.height=height+'px';if(frame.dataset.detailOpen!==String(detail)&&frame.getBoundingClientRect().top<0)frame.scrollIntoView({block:'start'});frame.dataset.detailOpen=detail;}});</script></body></html>`,{headers:{'Content-Type':'text/html;charset=utf-8','Cache-Control':'no-store','Referrer-Policy':'no-referrer','Content-Security-Policy':"default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'"}});
}

async function handleBootstrap(req, url, env) {
    const siteKey = url.searchParams.get('site');
    if (!siteKey) {
        return jsonResponse({ error: 'MissingSiteKey', message: 'Site key is required for bootstrap.' }, 400);
    }

    const origin = req.headers.get('Origin') || '';
    const referer = req.headers.get('Referer') || '';
    const envName = (env.SNEAK_ENV || 'staging').toLowerCase();
    const isDev = envName === 'development';

    let requestHost = '';
    let effectiveOrigin = origin;

    if (origin) {
        try {
            requestHost = new URL(origin).hostname.toLowerCase();
        } catch {
            return jsonResponse({ error: 'InvalidOrigin', message: 'Origin header could not be parsed.' }, 400);
        }
    } else if (referer) {
        try {
            const parsedReferer = new URL(referer);
            requestHost = parsedReferer.hostname.toLowerCase();
            effectiveOrigin = `${parsedReferer.protocol}//${parsedReferer.host}`;
        } catch {
            requestHost = '';
        }
    }

    if (!requestHost) {
        if (!isDev) {
            return jsonResponse({
                error: 'DomainNotAuthorized',
                message: 'Origin header is required for SNEAK bootstrap in staging and production.'
            }, 403);
        }
    }

    const isDevHost = requestHost === 'localhost' || requestHost === '127.0.0.1' || requestHost === '::1';

    // 1. Fetch site, account, and entitlement
    if (!env.DB) {
        return jsonResponse({ error: 'DatabaseError', message: 'Database binding unavailable.' }, 500);
    }

    const query = `
        SELECT 
            s.id AS site_id, s.account_id, s.site_key, s.status AS site_status,
            a.account_name, a.status AS account_status,
            ent.status AS entitlement_status, ent.grace_until, ent.expires_at
        FROM sneak_sites s
        JOIN sneak_accounts a ON s.account_id = a.id
        LEFT JOIN sneak_account_entitlements ent ON a.id = ent.account_id
        WHERE s.site_key = ?
    `;
    const siteRecord = await env.DB.prepare(query).bind(siteKey).first();
    if (!siteRecord) {
        return jsonResponse({ error: 'SiteNotFound', message: 'Site key does not exist.' }, 404);
    }

    if (siteRecord.site_status !== 'active' || siteRecord.account_status !== 'active') {
        return jsonResponse({ error: 'SiteInactive', message: 'This SNEAK site is currently inactive or suspended.' }, 403);
    }

    if (!isAccountEntitled(siteRecord.account_status, siteRecord.entitlement_status, siteRecord.grace_until, new Date(), siteRecord.expires_at)) {
        return jsonResponse({ error: 'EntitlementInactive', message: 'This SNEAK site service entitlement is currently inactive or expired.' }, 403);
    }

    // 2. Fetch verified domains (status = 'active' AND verified = 1)
    const domainsResult = await env.DB.prepare(
        "SELECT domain FROM sneak_domains WHERE site_id = ? AND status = 'active' AND verified = 1"
    ).bind(siteRecord.site_id).all();
    const allowedDomains = (domainsResult.results || []).map(r => r.domain.toLowerCase().trim());

    let isAuthorized = false;

    if (isDevHost && isDev) {
        isAuthorized = true;
    } else {
        isAuthorized = allowedDomains.some(d => {
            if (d === '*') return false; // Global wildcard disallowed for tenants
            if (d === requestHost) return true;
            if (d.startsWith('*.')) {
                const rootDomain = d.slice(2);
                return requestHost === rootDomain || requestHost.endsWith('.' + rootDomain);
            }
            return false;
        });
    }

    if (!isAuthorized) {
        return jsonResponse({
            error: 'DomainNotAuthorized',
            message: `Domain '${requestHost || 'unknown'}' is not authorized or verified for this SNEAK site.`
        }, 403);
    }

    // 3. Issue short-lived session token (20 minutes = 1200 seconds)
    let secret;
    try {
        secret = getSigningSecret(env);
    } catch (err) {
        console.error('Session signing secret error:', err.message);
        return jsonResponse({
            error: 'ConfigurationError',
            message: 'SNEAK session signing secret is not configured.'
        }, 500);
    }

    const now = Math.floor(Date.now() / 1000);
    const exp = now + 1200;
    const tokenPayload = {
        siteKey: siteRecord.site_key,
        siteId: siteRecord.site_id,
        origin: requestHost,
        iat: now,
        exp: exp
    };

    const sessionToken = await signSessionToken(tokenPayload, secret);

    const hostPageUrl = await sanitizeMemberShareBaseUrl(
        env.DB,
        siteRecord.site_id,
        url.searchParams.get('hostPageUrl') || '',
        isDev
    );

    return jsonResponse({
        success: true,
        session: sessionToken,
        expiresIn: 1200,
        siteKey: siteRecord.site_key,
        searchUrl: `/search/?site=${encodeURIComponent(siteRecord.site_key)}`,
        hostPageUrl
    }, 200, effectiveOrigin);
}

async function handleEmailStudioSendTest(req, site, branding, env, allowedOrigin) {
    if (env.WEBSITE_VISIT_LIMIT) {
        const ip = req.headers.get('CF-Connecting-IP') || 'unknown';
        try {
            const rl = await env.WEBSITE_VISIT_LIMIT.limit({ key: `email-studio-test:${site.site_key}:${ip}` });
            if (!rl.success) {
                return jsonResponse({ error: 'RateLimited', message: 'Too many test emails sent. Please wait a minute.' }, 429, allowedOrigin);
            }
        } catch {}
    }

    if (!env.OWNER_NOTIFIER || typeof env.OWNER_NOTIFIER.sendStudioTestEmail !== 'function') {
        return jsonResponse({ error: 'MailerUnavailable', message: 'Email delivery service is not configured.' }, 503, allowedOrigin);
    }

    let body;
    try {
        body = await req.json();
    } catch {
        return jsonResponse({ error: 'InvalidBody', message: 'JSON body required.' }, 400, allowedOrigin);
    }

    const rawTo = Array.isArray(body?.to) ? body.to : String(body?.to || '').split(',');
    const recipients = [...new Set(rawTo.map((e) => String(e).trim()).filter((e) => /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(e)))];
    if (!recipients.length || recipients.length > 5) {
        return jsonResponse({ error: 'InvalidRecipients', message: 'Provide between 1 and 5 valid recipient email addresses.' }, 400, allowedOrigin);
    }

    const subject = String(body?.subject || 'Featured Southwest Florida Listings').trim().slice(0, 250);
    const html = String(body?.html || '');
    if (!html || html.length > 200000) {
        return jsonResponse({ error: 'InvalidHtml', message: 'Email HTML is required and must be under 200KB.' }, 400, allowedOrigin);
    }

    const fromName = branding?.display_name || site?.site_name || 'Ursula Weinkauff';
    const replyEmail = branding?.email || 'Ursula@Focus-RealEstate.com';
    const replyTo = `${fromName} <${replyEmail}>`;
    const workerOrigin = new URL(req.url).origin;
    const viewUrl = await saveEmailSnapshot(subject, html, workerOrigin, env);
    const emailHtml = html.replace(/\{\{view_in_browser_url\}\}/g, viewUrl);

    const sent = [];
    const failed = [];
    for (const email of recipients) {
        const res = await env.OWNER_NOTIFIER.sendStudioTestEmail({
            to: email,
            subject,
            html: emailHtml,
            text: String(body?.text || 'View this email in an HTML-capable email client or visit https://ursulaweinkauff.com'),
            fromName,
            replyTo
        });
        if (res?.success) sent.push(email);
        else failed.push({ email, errorCode: res?.errorCode || 'DeliveryFailed' });
    }

    if (!sent.length) {
        return jsonResponse({ success: false, error: 'DeliveryFailed', failed }, 502, allowedOrigin);
    }
    return jsonResponse({ success: true, sent, failed, viewUrl }, 200, allowedOrigin);
}

async function saveEmailSnapshot(subject, rawHtml, workerOrigin, env) {
    const id = crypto.randomUUID();
    const viewUrl = `${workerOrigin}/idx/v1/email-studio/view/${id}`;
    if (!env.DB) return viewUrl;
    const publicHtml = String(rawHtml || '')
        .replace(/\{\{view_in_browser_url\}\}/g, viewUrl)
        .replace(/\{\{unsubscribe_url\}\}/g, 'https://ursulaweinkauff.com')
        .replace(/\{\{first_name\}\}/g, 'Friend');
    try {
        await env.DB.prepare(
            "INSERT INTO ursula_email_snapshots (id, subject, html) VALUES (?, ?, ?)"
        ).bind(id, String(subject || '').slice(0, 250), publicHtml).run();
    } catch {}
    return viewUrl;
}

async function handleEmailStudioView(snapshotId, env) {
    if (!env.DB) return new Response('Unavailable', { status: 503 });
    const row = await env.DB.prepare("SELECT html FROM ursula_email_snapshots WHERE id = ?").bind(snapshotId).first();
    if (!row || !row.html) {
        return new Response('Email snapshot not found.', { status: 404, headers: { 'Content-Type': 'text/plain' } });
    }
    return new Response(row.html, {
        status: 200,
        headers: { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'public, max-age=3600' }
    });
}

async function signStudioUnsubscribe(email, env) {
    const secret = getSigningSecret(env);
    const enc = new TextEncoder();
    const key = await crypto.subtle.importKey('raw', enc.encode(secret), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
    const sig = await crypto.subtle.sign('HMAC', key, enc.encode(`unsub:${email.toLowerCase()}`));
    return Array.from(new Uint8Array(sig)).map((b) => b.toString(16).padStart(2, '0')).join('');
}

async function handleEmailStudioUnsubscribe(url, env) {
    const email = (url.searchParams.get('email') || '').trim().toLowerCase();
    const sig = (url.searchParams.get('sig') || '').trim().toLowerCase();
    if (!email || !sig || !env.DB) {
        return new Response('Invalid unsubscribe link.', { status: 400, headers: { 'Content-Type': 'text/plain' } });
    }
    try {
        const expected = await signStudioUnsubscribe(email, env);
        if (sig !== expected) {
            return new Response('Invalid or expired unsubscribe signature.', { status: 403, headers: { 'Content-Type': 'text/plain' } });
        }
        await env.DB.prepare(
            "INSERT OR IGNORE INTO ursula_email_suppressions (email, reason) VALUES (?, 'user_unsubscribed')"
        ).bind(email).run();
        await env.DB.prepare(
            "UPDATE ursula_email_contacts SET opt_out = 1, is_suppressed = 1 WHERE email = ?"
        ).bind(email).run();
        return new Response(`<!doctype html><html><head><meta charset="utf-8"><title>Unsubscribed</title></head><body style="margin:0;padding:40px 20px;background:#fbf8f1;font-family:Georgia,serif;color:#26231f;text-align:center;"><div style="max-width:480px;margin:0 auto;background:#fffcf5;border:1px solid #ded3bf;padding:32px;"><h1 style="margin:0 0 12px;font-size:24px;">You Have Been Unsubscribed</h1><p style="font-family:Arial,sans-serif;font-size:14px;color:#655e53;line-height:1.6;"><strong>${email}</strong> has been removed from Ursula Weinkauff's email list.</p><p style="margin-top:20px;"><a href="https://ursulaweinkauff.com" style="color:#785a36;font-family:Arial,sans-serif;font-weight:700;">Return to UrsulaWeinkauff.com</a></p></div></body></html>`, {
            status: 200,
            headers: { 'Content-Type': 'text/html; charset=utf-8' }
        });
    } catch {
        return new Response('Unable to process unsubscribe.', { status: 500, headers: { 'Content-Type': 'text/plain' } });
    }
}

async function handleEmailStudioGetLists(site, env, allowedOrigin) {
    if (site.site_key !== 'ursula-weinkauff') {
        return jsonResponse({ error: 'Forbidden', message: 'Email Studio lists are scoped to Ursula Weinkauff.' }, 403, allowedOrigin);
    }
    const rows = await env.DB.prepare(`
        SELECT l.id, l.name, l.is_suppression,
          (SELECT COUNT(*) FROM ursula_email_contacts c
           WHERE c.list_id = l.id
             AND c.is_suppressed = 0 AND c.opt_out = 0
             AND NOT EXISTS (SELECT 1 FROM ursula_email_suppressions s WHERE s.email = c.email)) AS active_count,
          (SELECT COUNT(*) FROM ursula_email_contacts c WHERE c.list_id = l.id) AS total_count
        FROM ursula_email_lists l
        WHERE l.is_suppression = 0
        ORDER BY l.name ASC
    `).all();
    return jsonResponse({ success: true, lists: rows.results || [] }, 200, allowedOrigin, 'no-store');
}

async function handleEmailStudioCreateList(req, site, env, allowedOrigin) {
    if (site.site_key !== 'ursula-weinkauff') {
        return jsonResponse({ error: 'Forbidden' }, 403, allowedOrigin);
    }
    let body;
    try { body = await req.json(); } catch { return jsonResponse({ error: 'InvalidBody' }, 400, allowedOrigin); }
    const name = String(body?.name || '').trim().slice(0, 80);
    if (!name) return jsonResponse({ error: 'MissingName', message: 'List name is required.' }, 400, allowedOrigin);
    const id = crypto.randomUUID();
    await env.DB.prepare("INSERT INTO ursula_email_lists (id, name, is_suppression) VALUES (?, ?, 0)").bind(id, name).run();
    return jsonResponse({ success: true, list: { id, name, active_count: 0, total_count: 0 } }, 201, allowedOrigin);
}

async function handleEmailStudioGetContacts(listId, site, env, allowedOrigin) {
    if (site.site_key !== 'ursula-weinkauff') {
        return jsonResponse({ error: 'Forbidden' }, 403, allowedOrigin);
    }
    const rows = await env.DB.prepare(`
        SELECT c.id, c.list_id, c.email, c.first_name, c.last_name, c.phone, c.is_suppressed, c.opt_out,
               EXISTS (SELECT 1 FROM ursula_email_suppressions s WHERE s.email = c.email) AS globally_suppressed
        FROM ursula_email_contacts c
        WHERE c.list_id = ?
        ORDER BY c.first_name ASC, c.last_name ASC, c.email ASC
    `).bind(listId).all();
    return jsonResponse({ success: true, contacts: rows.results || [] }, 200, allowedOrigin, 'no-store');
}

async function handleEmailStudioAddContact(req, listId, site, env, allowedOrigin) {
    if (site.site_key !== 'ursula-weinkauff') {
        return jsonResponse({ error: 'Forbidden' }, 403, allowedOrigin);
    }
    let body;
    try { body = await req.json(); } catch { return jsonResponse({ error: 'InvalidBody' }, 400, allowedOrigin); }
    const items = Array.isArray(body?.contacts) ? body.contacts : [body];
    let added = 0;
    for (const item of items) {
        const email = String(item?.email || '').trim().toLowerCase();
        if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) continue;
        const firstName = String(item?.first_name || '').trim().slice(0, 80);
        const lastName = String(item?.last_name || '').trim().slice(0, 80);
        const phone = String(item?.phone || '').trim().slice(0, 40);
        const id = crypto.randomUUID();
        await env.DB.prepare(`
            INSERT INTO ursula_email_contacts (id, list_id, email, first_name, last_name, phone, is_suppressed, opt_out)
            VALUES (?, ?, ?, ?, ?, ?, 0, 0)
            ON CONFLICT(list_id, email) DO UPDATE SET
              first_name = excluded.first_name,
              last_name = excluded.last_name,
              phone = excluded.phone
        `).bind(id, listId, email, firstName, lastName, phone).run();
        added++;
    }
    if (!added) return jsonResponse({ error: 'InvalidEmail', message: 'Provide a valid email address.' }, 400, allowedOrigin);
    return jsonResponse({ success: true, added }, 200, allowedOrigin);
}

async function handleEmailStudioDeleteContact(listId, contactId, site, env, allowedOrigin) {
    if (site.site_key !== 'ursula-weinkauff') {
        return jsonResponse({ error: 'Forbidden' }, 403, allowedOrigin);
    }
    await env.DB.prepare("DELETE FROM ursula_email_contacts WHERE id = ? AND list_id = ?").bind(contactId, listId).run();
    return jsonResponse({ success: true }, 200, allowedOrigin);
}

async function handleEmailStudioSendList(req, url, site, branding, env, allowedOrigin) {
    if (site.site_key !== 'ursula-weinkauff') {
        return jsonResponse({ error: 'Forbidden' }, 403, allowedOrigin);
    }
    if (!env.OWNER_NOTIFIER || typeof env.OWNER_NOTIFIER.sendStudioTestEmail !== 'function') {
        return jsonResponse({ error: 'MailerUnavailable', message: 'Email delivery service is not configured.' }, 503, allowedOrigin);
    }
    let body;
    try { body = await req.json(); } catch { return jsonResponse({ error: 'InvalidBody' }, 400, allowedOrigin); }
    const listId = String(body?.listId || '').trim();
    const subject = String(body?.subject || 'Southwest Florida Real Estate Update').trim().slice(0, 250);
    const html = String(body?.html || '');
    if (!listId || !html || html.length > 200000) {
        return jsonResponse({ error: 'InvalidRequest', message: 'listId and valid HTML (<=200KB) are required.' }, 400, allowedOrigin);
    }

    const rows = await env.DB.prepare(`
        SELECT c.email, c.first_name
        FROM ursula_email_contacts c
        WHERE c.list_id = ?
          AND c.is_suppressed = 0 AND c.opt_out = 0
          AND NOT EXISTS (SELECT 1 FROM ursula_email_suppressions s WHERE s.email = c.email)
    `).bind(listId).all();
    const recipients = rows.results || [];
    if (!recipients.length) {
        return jsonResponse({ error: 'EmptyList', message: 'No eligible active contacts in this list.' }, 400, allowedOrigin);
    }

    const fromName = branding?.display_name || 'Ursula Weinkauff';
    const replyTo = `${fromName} <${branding?.email || 'Ursula@Focus-RealEstate.com'}>`;
    const workerOrigin = url.origin;
    const viewUrl = await saveEmailSnapshot(subject, html, workerOrigin, env);

    let sent = 0;
    let failed = 0;
    for (let i = 0; i < recipients.length; i += 10) {
        const batch = recipients.slice(i, i + 10);
        const results = await Promise.all(batch.map(async (r) => {
            const sig = await signStudioUnsubscribe(r.email, env);
            const unsubUrl = `${workerOrigin}/idx/v1/email-studio/unsubscribe?email=${encodeURIComponent(r.email)}&sig=${sig}`;
            const personalized = html
                .replace(/\{\{first_name\}\}/g, r.first_name || 'Friend')
                .replace(/\{\{view_in_browser_url\}\}/g, viewUrl)
                .replace(/\{\{unsubscribe_url\}\}/g, unsubUrl);
            const res = await env.OWNER_NOTIFIER.sendStudioTestEmail({
                to: r.email,
                subject,
                html: personalized,
                text: 'View this email in an HTML-capable email client or visit https://ursulaweinkauff.com',
                fromName,
                replyTo
            });
            return res?.success;
        }));
        for (const ok of results) {
            if (ok) sent++;
            else failed++;
        }
    }

    if (body?.state && sent > 0) {
        try {
            const draftId = crypto.randomUUID();
            const mode = String(body.state.mode || 'newsletter').slice(0, 32);
            const listName = String(body.listName || '').slice(0, 120);
            await env.DB.prepare(`
                INSERT INTO ursula_email_drafts (id, title, mode, subject, state_json, status, list_name, view_url, updated_at)
                VALUES (?, ?, ?, ?, ?, 'sent', ?, ?, datetime('now'))
            `).bind(draftId, subject, mode, subject, JSON.stringify(body.state), listName, viewUrl).run();
        } catch {}
    }

    return jsonResponse({ success: true, sent, failed, total: recipients.length, viewUrl }, 200, allowedOrigin);
}

async function handleEmailStudioGetDrafts(site, env, allowedOrigin) {
    if (site.site_key !== 'ursula-weinkauff') {
        return jsonResponse({ error: 'Forbidden' }, 403, allowedOrigin);
    }
    const rows = await env.DB.prepare(`
        SELECT id, title, mode, subject, status, list_name, view_url, updated_at
        FROM ursula_email_drafts
        ORDER BY updated_at DESC
        LIMIT 50
    `).all();
    return jsonResponse({ success: true, drafts: rows.results || [] }, 200, allowedOrigin, 'no-store');
}

async function handleEmailStudioGetDraft(draftId, site, env, allowedOrigin) {
    if (site.site_key !== 'ursula-weinkauff') {
        return jsonResponse({ error: 'Forbidden' }, 403, allowedOrigin);
    }
    const row = await env.DB.prepare(`
        SELECT id, title, mode, subject, state_json, status, list_name, view_url, updated_at
        FROM ursula_email_drafts
        WHERE id = ?
    `).bind(draftId).first();
    if (!row) return jsonResponse({ error: 'NotFound', message: 'Draft not found.' }, 404, allowedOrigin);
    let state = {};
    try { state = JSON.parse(row.state_json); } catch {}
    return jsonResponse({ success: true, draft: { ...row, state } }, 200, allowedOrigin, 'no-store');
}

async function handleEmailStudioSaveDraft(req, site, env, allowedOrigin) {
    if (site.site_key !== 'ursula-weinkauff') {
        return jsonResponse({ error: 'Forbidden' }, 403, allowedOrigin);
    }
    let body;
    try { body = await req.json(); } catch { return jsonResponse({ error: 'InvalidBody' }, 400, allowedOrigin); }
    const id = String(body?.id || '').trim() || crypto.randomUUID();
    const title = String(body?.title || body?.subject || 'Untitled Email Draft').trim().slice(0, 160);
    const mode = String(body?.mode || body?.state?.mode || 'newsletter').slice(0, 32);
    const subject = String(body?.subject || '').trim().slice(0, 250);
    const stateJson = JSON.stringify(body?.state || {});
    if (stateJson.length > 250000) {
        return jsonResponse({ error: 'PayloadTooLarge' }, 400, allowedOrigin);
    }
    await env.DB.prepare(`
        INSERT INTO ursula_email_drafts (id, title, mode, subject, state_json, status, updated_at)
        VALUES (?, ?, ?, ?, ?, 'draft', datetime('now'))
        ON CONFLICT(id) DO UPDATE SET
          title = excluded.title,
          mode = excluded.mode,
          subject = excluded.subject,
          state_json = excluded.state_json,
          updated_at = datetime('now')
    `).bind(id, title, mode, subject, stateJson).run();
    return jsonResponse({ success: true, id, title }, 200, allowedOrigin);
}

async function handleEmailStudioDeleteDraft(draftId, site, env, allowedOrigin) {
    if (site.site_key !== 'ursula-weinkauff') {
        return jsonResponse({ error: 'Forbidden' }, 403, allowedOrigin);
    }
    await env.DB.prepare("DELETE FROM ursula_email_drafts WHERE id = ?").bind(draftId).run();
    return jsonResponse({ success: true }, 200, allowedOrigin);
}

/**
 * Resolves site and authenticates request using signed SNEAK session token
 */
async function resolveAndAuthorizeRequest(req, siteKey, origin, referer, env) {
    if (!env.DB) {
        return { authorized: false, error: 'DatabaseError', message: 'Database binding unavailable.', status: 500 };
    }

    // Lookup site, account, branding, and generic entitlement
    const query = `
        SELECT 
            s.id AS site_id, s.account_id, s.site_key, s.site_name, s.status AS site_status,
            s.scope_type, s.scope_value,
            a.account_name, a.status AS account_status, a.plan, a.agent_mls_id AS default_agent_mls_id, a.office_mls_id AS default_office_mls_id,
            b.display_name, b.brokerage, b.logo_url, b.agent_photo_url, b.primary_color, b.secondary_color,
            b.phone, b.email, b.website_url, b.config_json AS branding_config,
            ent.status AS entitlement_status, ent.grace_until, ent.expires_at
        FROM sneak_sites s
        JOIN sneak_accounts a ON s.account_id = a.id
        LEFT JOIN sneak_branding b ON s.id = b.site_id
        LEFT JOIN sneak_account_entitlements ent ON a.id = ent.account_id
        WHERE s.site_key = ?
    `;

    const siteRecord = await env.DB.prepare(query).bind(siteKey).first();
    if (!siteRecord) {
        return { authorized: false, error: 'SiteNotFound', message: 'Site key does not exist.', status: 404 };
    }

    if (siteRecord.site_status !== 'active' || siteRecord.account_status !== 'active') {
        return { authorized: false, error: 'SiteInactive', message: 'This SNEAK site is currently inactive or suspended.', status: 403 };
    }

    if (!isAccountEntitled(siteRecord.account_status, siteRecord.entitlement_status, siteRecord.grace_until, new Date(), siteRecord.expires_at)) {
        return { authorized: false, error: 'EntitlementInactive', message: 'This SNEAK site service entitlement is currently inactive or expired.', status: 403 };
    }

    // Extract Session Token from Header (Authorization: Bearer <token> or X-SNEAK-Session) or query string
    let token = '';
    const authHeader = req.headers.get('Authorization') || '';
    if (authHeader.startsWith('Bearer ')) {
        token = authHeader.slice(7).trim();
    }
    if (!token) {
        token = req.headers.get('X-SNEAK-Session') || '';
    }
    if (!token) {
        try {
            const url = new URL(req.url);
            token = url.searchParams.get('session') || '';
        } catch {}
    }

    // Tenant data endpoints strictly require a session across all environments
    if (!token) {
        return {
            authorized: false,
            error: 'SessionRequired',
            message: 'A valid SNEAK session token is required to access tenant data.',
            status: 401
        };
    }

    let secret;
    try {
        secret = getSigningSecret(env);
    } catch (err) {
        return {
            authorized: false,
            error: 'ConfigurationError',
            message: 'Signing secret is not configured.',
            status: 500
        };
    }

    const sessionPayload = await verifySessionToken(token, secret);
    if (!sessionPayload) {
        return {
            authorized: false,
            error: 'InvalidSession',
            message: 'The SNEAK session token is invalid or expired. Please re-authenticate.',
            status: 401
        };
    }

    // Verify token site matches requested site
    if (sessionPayload.siteKey !== siteKey) {
        return {
            authorized: false,
            error: 'SessionMismatch',
            message: 'Session token does not match the requested site.',
            status: 403
        };
    }

    return {
        authorized: true,
        site: siteRecord,
        branding: siteRecord,
        session: sessionPayload,
        allowedOrigin: origin || null
    };
}

async function peekSiteKeyFromPost(req) {
    try {
        const body = await req.json();
        return body.siteKey || body.site || null;
    } catch {
        return null;
    }
}

async function handleCorsPreflight(req, url, env) {
    const origin = req.headers.get('Origin') || '';
    const siteKey = url.searchParams.get('site');

    // 1. Cross-origin access is specifically intended for /idx/v1/bootstrap
    if (url.pathname === '/idx/v1/bootstrap') {
        if (!siteKey || !origin || !env.DB) {
            return new Response(null, { status: 403 });
        }

        try {
            const site = await env.DB.prepare("SELECT id FROM sneak_sites WHERE site_key = ?").bind(siteKey).first();
            if (site) {
                const doms = await env.DB.prepare(
                    "SELECT domain FROM sneak_domains WHERE site_id = ? AND status = 'active' AND verified = 1"
                ).bind(site.id).all();
                const host = new URL(origin).hostname.toLowerCase();
                const isDevHost = host === 'localhost' || host === '127.0.0.1' || host === '::1';
                const envName = (env.SNEAK_ENV || 'staging').toLowerCase();

                let matched = false;
                if (isDevHost && envName === 'development') {
                    matched = true;
                } else {
                    matched = (doms.results || []).some(r => {
                        const d = r.domain.toLowerCase().trim();
                        if (d === '*') return false; // Disallow global '*'
                        if (d === host) return true;
                        if (d.startsWith('*.')) {
                            const root = d.slice(2);
                            return host === root || host.endsWith('.' + root);
                        }
                        return false;
                    });
                }

                if (matched) {
                    const headers = new Headers();
                    headers.set('Access-Control-Allow-Origin', origin);
                    headers.set('Access-Control-Allow-Methods', 'GET, OPTIONS');
                    headers.set('Access-Control-Allow-Headers', 'Content-Type, Authorization, X-Requested-With, X-Site-Key, X-SNEAK-Session');
                    headers.set('Access-Control-Max-Age', '86400');
                    headers.set('Vary', 'Origin');
                    return new Response(null, { status: 204, headers });
                }
            }
        } catch {}

        return new Response(null, { status: 403 });
    }

    // 2. For other tenant endpoints (/idx/v1/*): only permit verified domains or same-origin
    if (siteKey && origin && env.DB) {
        try {
            const site = await env.DB.prepare("SELECT id FROM sneak_sites WHERE site_key = ?").bind(siteKey).first();
            if (site) {
                const doms = await env.DB.prepare(
                    "SELECT domain FROM sneak_domains WHERE site_id = ? AND status = 'active' AND verified = 1"
                ).bind(site.id).all();
                const host = new URL(origin).hostname.toLowerCase();
                const matched = (doms.results || []).some(r => {
                    const d = r.domain.toLowerCase().trim();
                    if (d === '*') return false;
                    if (d === host) return true;
                    if (d.startsWith('*.')) {
                        const root = d.slice(2);
                        return host === root || host.endsWith('.' + root);
                    }
                    return false;
                });
                if (matched) {
                    const headers = new Headers();
                    headers.set('Access-Control-Allow-Origin', origin);
                    headers.set('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS');
                    headers.set('Access-Control-Allow-Headers', 'Content-Type, Authorization, X-Requested-With, X-Site-Key, X-SNEAK-Session');
                    headers.set('Access-Control-Max-Age', '86400');
                    headers.set('Vary', 'Origin');
                    return new Response(null, { status: 204, headers });
                }
            }
        } catch {}
    }

    return new Response(null, { status: 403 });
}

async function handleStaticWithCSP(req, siteKey, env) {
    const res = await env.ASSETS.fetch(req);
    if (!res.ok) {
        return res;
    }

    // Retrieve verified domains to construct strict frame-ancestors
    let frameAncestors = "'self'";
    try {
        const site = await env.DB.prepare("SELECT id FROM sneak_sites WHERE site_key = ?").bind(siteKey).first();
        if (site) {
            const doms = await env.DB.prepare(
                "SELECT domain FROM sneak_domains WHERE site_id = ? AND status = 'active' AND verified = 1"
            ).bind(site.id).all();
            
            const allowed = [];
            (doms.results || []).forEach(r => {
                const d = r.domain.trim();
                if (d === 'localhost' || d === '127.0.0.1') {
                    allowed.push(`http://${d}:*`, `http://${d}`, `https://${d}:*`, `https://${d}`);
                } else if (d.startsWith('*.')) {
                    const root = d.slice(2);
                    allowed.push(`https://${d}`, `https://${root}`, `http://${d}`, `http://${root}`);
                } else if (d !== '*') {
                    allowed.push(`https://${d}`, `http://${d}`);
                    if (!d.startsWith('www.') && !d.includes(':')) {
                        allowed.push(`https://www.${d}`, `http://www.${d}`);
                    }
                }
            });

            if (allowed.length > 0) {
                frameAncestors += ' ' + [...new Set(allowed)].join(' ');
            }
        }
    } catch (err) {
        console.warn('CSP resolution error:', err);
    }

    const newHeaders = new Headers(res.headers);
    newHeaders.set('Content-Security-Policy', `frame-ancestors ${frameAncestors};`);
    return new Response(res.body, { status: res.status, headers: newHeaders });
}

/* ==========================================================================
   TENANT SCOPE & LISTING FILTERS (Imported from sneak-shared/idx-query.js)
   ========================================================================== */

/* ==========================================================================
   ENDPOINT HANDLERS
   ========================================================================== */

/**
 * GET /idx/v1/config?site=abc123
 */
async function handleGetConfig(url, site, branding, env, allowedOrigin) {
    const rawWidgets = await env.DB.prepare(`
        SELECT widget_type, config_json, enabled 
        FROM sneak_widget_configs 
        WHERE site_id = ?
    `).bind(site.site_id).all();

    const widgets = {};
    (rawWidgets.results || []).forEach(w => {
        let conf = {};
        if (w.config_json) {
            try { conf = JSON.parse(w.config_json); } catch {}
        }
        widgets[w.widget_type] = {
            enabled: Boolean(w.enabled),
            config: conf
        };
    });

    let customBranding = {};
    if (branding.branding_config) {
        try { customBranding = JSON.parse(branding.branding_config); } catch {}
    }

    const shareBaseUrl = await sanitizeMemberShareBaseUrl(
        env.DB,
        site.site_id,
        url.searchParams.get('hostPageUrl') || '',
        (env.SNEAK_ENV || 'staging').toLowerCase() === 'development'
    );

    const captureSettings = await env.DB.prepare('SELECT popup_mode,popup_after_views FROM sneak_contact_settings WHERE site_id=?').bind(site.site_id).first();
    let publishedPages = [];
    try {
        publishedPages = await publishedListingLinks(env.DB, site);
    } catch (error) {
        console.warn('Could not load published listing links:', error.message);
    }
    const configPayload = {
        publishedPages,
        leadCaptureSettings: captureSettings || {popup_mode:'optional',popup_after_views:3},
        siteKey: site.site_key,
        siteName: site.site_name,
        displayName: branding.display_name || site.site_name || 'Real Estate Search',
        brokerage: branding.brokerage || '',
        logoUrl: branding.logo_url || '',
        agentPhotoUrl: branding.agent_photo_url || '',
        primaryColor: branding.primary_color || '#1a2a3a',
        secondaryColor: branding.secondary_color || '#2596be',
        phone: branding.phone || '',
        email: branding.email || '',
        websiteUrl: branding.website_url || '',
        shareBaseUrl,
        displayScope: site.scope_type || 'market',
        participantAgentMlsId: site.default_agent_mls_id || site.scope_value || null,
        featuredListingsScope: 'agent',
        tenantScope: {
            type: site.scope_type || 'market',
            value: site.scope_value || null
        },
        scope: {
            type: site.scope_type || 'market',
            value: site.scope_value || null
        },
        brandingConfig: customBranding,
        features: {
            search: true,
            map: true,
            savedListings: true,
            openHouses: true,
            featuredListings: true,
            leadCapture: true,
            consumerAuth: capabilityEnabled(env.CONSUMER_AUTH_ENABLED, true),
            savedSearches: capabilityEnabled(env.CONSUMER_AUTH_ENABLED, true),
            sharedLists: capabilityEnabled(env.CONSUMER_AUTH_ENABLED, true),
            emailAlerts: capabilityEnabled(env.EMAIL_ALERTS_ENABLED, true)
        },
        consumerApiBase: safePublicWorkerUrl(env.CONSUMER_WORKER_URL),
        widgets
    };

    return jsonResponse(configPayload, 200, allowedOrigin, 'private, no-store');
}

/**
 * GET /idx/v1/locations?site=abc123&q=estero
 * Auto-suggest endpoint for cities and subdivisions in Southwest Florida (Quick Search)
 */
async function handleLocations(url, site, env, allowedOrigin) {
    const q = (url.searchParams.get('q') || '').trim().slice(0, 120);

    // Curated recommended searches when query is empty (Screenshot 1)
    const RECOMMENDED_SEARCHES = [
        { label: "Pelican Landing, Bonita Springs, FL", name: "Pelican Landing", city: "Bonita Springs", state: "FL", type: "subdivision" },
        { label: "Bonita Bay, Bonita Springs, FL", name: "Bonita Bay", city: "Bonita Springs", state: "FL", type: "subdivision" },
        { label: "Shadow Wood, Estero, FL", name: "Shadow Wood", city: "Estero", state: "FL", type: "subdivision" },
        { label: "West Bay Club, Estero, FL", name: "West Bay Club", city: "Estero", state: "FL", type: "subdivision" },
        { label: "The Colony, Bonita Springs, FL", name: "The Colony", city: "Bonita Springs", state: "FL", type: "subdivision" }
    ];

    if (!q) {
        return jsonResponse({
            query: '',
            recommended: RECOMMENDED_SEARCHES,
            cities: [],
            subdivisions: []
        }, 200, allowedOrigin, 'public, max-age=600, s-maxage=1800');
    }

    const scope = buildTenantListingScope(site);
    if (!scope.valid) return jsonResponse({ error: 'InvalidTenantScope' }, 403, allowedOrigin);
    const definitions = [
        { group: 'cities', type: 'city', field: 'trim(City)', normalized: 'lower(trim(City))', detail: 'MAX(StateOrProvince)', limit: 8 },
        { group: 'counties', type: 'county', field: 'trim(CountyOrParish)', normalized: countyNameSQL, detail: 'MAX(StateOrProvince)', limit: 6 },
        { group: 'postalCodes', type: 'zip', field: 'substr(trim(PostalCode), 1, 5)', normalized: 'substr(trim(PostalCode), 1, 5)', detail: 'NULL', limit: 6 },
        { group: 'subdivisions', type: 'subdivision', field: 'trim(SubdivisionName)', normalized: 'lower(trim(SubdivisionName))', detail: 'MAX(City)', limit: 8 }
    ];

    const normalized = normalizeLocationText(q);
    const term = normalized.replace(/\s+county$/, '').split(',')[0].trim();
    if (!term) return jsonResponse({query:q}, 200, allowedOrigin, 'private, no-store');
    const isCounty = /\bcounty$/i.test(normalized) || /^county of\s/i.test(q);
    const numeric = /^\d/.test(term);
    const matches = definitions.filter(row => numeric ? row.type === 'zip' : row.type !== 'zip' && (!isCounty || row.type === 'county'));
    try {
        const statements = matches.map(({field, normalized, detail, limit, type}) => {
            const target = type === 'county' ? term.replace(/\s+(?:c|co|cou|coun|count|county)$/, '')
                : type === 'zip' ? term.replace(/^(\d{5})-\d{0,4}$/, '$1') : term;
            const escaped = escapeLocationLike(target);
            return env.DB.prepare(`
            SELECT MIN(${field}) AS name, ${detail} AS detail
            FROM sneak_listings
            WHERE InternetEntireListingDisplayYN = 1
              AND StandardStatus IN ('Active', 'Active Under Contract', 'Pending')
              AND ${scope.clause} AND ${field} <> '' AND ${normalized} LIKE ? ESCAPE '!'
            GROUP BY ${normalized}
            ORDER BY CASE WHEN ${normalized} = ? THEN 0 WHEN ${normalized} LIKE ? ESCAPE '!' THEN 1 ELSE 2 END, name
            LIMIT ?
            `).bind(...scope.binds, numeric ? escaped + '%' : '%' + escaped + '%', target, escaped + '%', limit);
        });

        const results = statements.length ? await env.DB.batch(statements) : [];
        const groups = Object.fromEntries(matches.map(({group,type}, i) => [group, results[i].results.map(({name,detail}) => {
            const value = type === 'county' && !/\bcounty$/i.test(name) ? name + ' County' : name;
            return {name:value, label:[value, detail].filter(Boolean).join(', '), type};
        })]));
        return jsonResponse({ query:q, cities:[], counties:[], postalCodes:[], subdivisions:[], ...groups }, 200, allowedOrigin, 'private, no-store');
    } catch (err) {
        console.error('Error fetching locations:', err);
        return jsonResponse({ query:q, error:'LocationSearchUnavailable' }, 500, allowedOrigin);
    }
}

/**
 * GET /idx/v1/search?site=abc123&page=1&limit=20&sort=newest&city=...
 */
async function handleSearch(url, site, branding, env, ctx, allowedOrigin) {
    const params = url.searchParams;
    const filter = buildCommonListingFilters(params, site);

    if (!filter.valid) {
        return jsonResponse({
            error: filter.error || 'InvalidTenantScope',
            message: filter.message || 'Tenant scope is invalid or incomplete. Access denied.'
        }, filter.status || 403, allowedOrigin);
    }

    const page = Math.max(1, parseInt(params.get('page'), 10) || 1);
    const limit = Math.min(100, Math.max(1, parseInt(params.get('limit'), 10) || 20));
    const offset = (page - 1) * limit;

    // Sorting with Pin Precedence
    const sort = params.get('sort') || 'newest';
    const { orderSQL, orderBinds } = buildListingOrderClause(sort, filter.pinnedListings, filter.pinnedAgents);

    // Count Total (does not require orderBinds)
    const countSQL = `SELECT COUNT(*) AS total FROM sneak_listings ${filter.whereSQL}`;
    const countRes = await env.DB.prepare(countSQL).bind(...filter.bindValues).first();
    const total = countRes ? countRes.total : 0;

    // Fetch Results
    const selectCols = `
        ListingKey, ListingId, ListPrice, OriginalListPrice, UnparsedAddress, City, StateOrProvince, PostalCode, CountyOrParish,
        BedroomsTotal, BathroomsTotalInteger, BathroomsFull, BathroomsHalf, LivingArea, StandardStatus,
        PropertyType, PropertySubType, PrimaryPhoto, ListingContractDate,
        Latitude, Longitude, ModificationTimestamp, YearBuilt, LotSizeAcres,
        ListAgentFullName, ListOfficeName, ListOfficePhone, ListAgentMlsId, ListOfficeMlsId, SubdivisionName,
        WaterfrontYN, PoolPrivateYN, GarageSpaces, NewConstructionYN, Zoning,
        InternetEntireListingDisplayYN, InternetAddressDisplayYN,
        (SELECT json_object('OpenHouseDate', oh.OpenHouseDate, 'OpenHouseStartTime', oh.OpenHouseStartTime, 'OpenHouseEndTime', oh.OpenHouseEndTime)
         FROM sneak_open_houses oh 
         WHERE oh.ListingKey = sneak_listings.ListingKey 
           AND (oh.OpenHouseDate IS NULL OR oh.OpenHouseDate >= date('now')) 
         ORDER BY oh.OpenHouseDate ASC, oh.OpenHouseStartTime ASC LIMIT 1) as OpenHouseJson
    `;
    const searchSQL = `SELECT ${selectCols} FROM sneak_listings ${filter.whereSQL} ${orderSQL} LIMIT ? OFFSET ?`;
    const results = await env.DB.prepare(searchSQL).bind(...filter.bindValues, ...orderBinds, limit, offset).all();

    const tenantAgentMlsId = site.default_agent_mls_id || site.scope_value || '633942';
    const tenantAgentPhoto = branding?.agent_photo_url || '';

    const formattedListings = (results.results || []).map(row => {
        const item = applyListingDisplayControls(row);
        let openHouse = null;
        if (item.OpenHouseJson) {
            try {
                openHouse = typeof item.OpenHouseJson === 'string' ? JSON.parse(item.OpenHouseJson) : item.OpenHouseJson;
            } catch {}
        }
        delete item.OpenHouseJson;

        // Associate agent photo with listing
        let agentPhotoUrl = null;
        if (tenantAgentPhoto) {
            const isMatch = (item.ListAgentMlsId && String(item.ListAgentMlsId).trim() === String(tenantAgentMlsId).trim()) ||
                            (item.ListAgentFullName && branding?.display_name && item.ListAgentFullName.toLowerCase().includes(branding.display_name.toLowerCase())) ||
                            (site.scope_type === 'agent');
            if (isMatch) {
                agentPhotoUrl = tenantAgentPhoto;
            }
        }

        const isPinned = (Array.isArray(filter.pinnedListings) && filter.pinnedListings.includes(item.ListingKey)) ||
                         (Array.isArray(filter.pinnedAgents) && filter.pinnedAgents.includes(String(item.ListAgentMlsId || '').trim()));

        return {
            ...item,
            isPinned: Boolean(isPinned),
            OpenHouse: openHouse,
            AgentPhotoUrl: agentPhotoUrl,
            Coordinates: (item.Longitude && item.Latitude) ? [item.Longitude, item.Latitude] : null,
            Media: item.PrimaryPhoto ? [{ MediaURL: item.PrimaryPhoto, Order: 0 }] : []
        };
    });

    // Note: Usage writes for read searches suppressed to protect D1 write quota

    const totalPages = Math.ceil(total / limit);

    return jsonResponse({
        data: formattedListings,
        pagination: {
            total,
            page,
            pageSize: limit,
            totalPages,
            hasMore: page < totalPages
        }
    }, 200, allowedOrigin, 'public, max-age=60, s-maxage=120');
}

/**
 * GET /idx/v1/map?site=abc123&city=...&minPrice=...&north=...&south=...&east=...&west=...
 */
async function handleMap(url, site, env, ctx, allowedOrigin) {
    const params = url.searchParams;
    const filter = buildCommonListingFilters(params, site);

    if (!filter.valid) {
        return jsonResponse({
            error: filter.error || 'InvalidTenantScope',
            message: filter.message || 'Tenant scope is invalid or incomplete. Access denied.'
        }, filter.status || 403, allowedOrigin);
    }

    const markerLimit = Math.min(2000, Math.max(1, parseInt(params.get('limit'), 10) || 500));
    const mapSQL = `
        SELECT 
            ListingKey, ListingId, ListPrice, UnparsedAddress, City, PostalCode, StandardStatus, 
            PropertyType, PropertySubType, PrimaryPhoto, Latitude, Longitude, 
            BedroomsTotal, BathroomsTotalInteger, LivingArea, LotSizeAcres, SubdivisionName, 
            YearBuilt, Zoning, ListOfficeName, InternetAddressDisplayYN, InternetEntireListingDisplayYN
        FROM sneak_listings
        ${filter.whereSQL}
        LIMIT ?
    `;

    const results = await env.DB.prepare(mapSQL).bind(...filter.bindValues, markerLimit + 1).all();
    const rawListings = results.results || [];
    const truncated = rawListings.length > markerLimit;
    const slicedListings = truncated ? rawListings.slice(0, markerLimit) : rawListings;

    const markers = slicedListings.map(row => {
        const item = applyListingDisplayControls(row);
        return {
            ListingKey: item.ListingKey,
            ListingId: item.ListingId,
            ListPrice: item.ListPrice,
            UnparsedAddress: item.UnparsedAddress,
            City: item.City,
            PostalCode: item.PostalCode,
            StandardStatus: item.StandardStatus,
            PropertyType: item.PropertyType,
            PropertySubType: item.PropertySubType,
            PrimaryPhoto: item.PrimaryPhoto,
            Latitude: item.Latitude,
            Longitude: item.Longitude,
            BedroomsTotal: item.BedroomsTotal,
            BathroomsTotalInteger: item.BathroomsTotalInteger,
            LivingArea: item.LivingArea,
            LotSizeAcres: item.LotSizeAcres,
            SubdivisionName: item.SubdivisionName,
            YearBuilt: item.YearBuilt,
            Zoning: item.Zoning,
            ListOfficeName: item.ListOfficeName
        };
    });

    return jsonResponse({
        data: markers,
        count: markers.length,
        limit: markerLimit,
        truncated
    }, 200, allowedOrigin, 'public, max-age=60, s-maxage=120');
}

/**
 * GET /idx/v1/listings/summary?site=abc123&keys=key1,key2
 * Bounded current-state lookup used by anonymous recently-viewed and compare UI.
 */
export async function handleListingSummaries(url, site, env, allowedOrigin) {
    const rawKeys = (url.searchParams.get('keys') || '').split(',').map(key => key.trim()).filter(Boolean);
    const listingKeys = [...new Set(rawKeys)];
    if (!listingKeys.length) {
        return jsonResponse({ error: 'MissingListingKeys', message: 'At least one listing key is required.' }, 400, allowedOrigin);
    }
    if (listingKeys.length > 20 || listingKeys.some(key => key.length > 50)) {
        return jsonResponse({ error: 'InvalidListingKeys', message: 'A maximum of 20 valid listing keys is allowed.' }, 400, allowedOrigin);
    }

    const scope = buildTenantListingScope(site);
    if (!scope.valid) {
        return jsonResponse({ error: 'InvalidTenantScope', message: 'Tenant scope is invalid.' }, 403, allowedOrigin);
    }

    const placeholders = listingKeys.map(() => '?').join(',');
    const rows = await env.DB.prepare(`
        SELECT
            ListingKey, ListingId, ListPrice, OriginalListPrice, StandardStatus,
            PropertyType, PropertySubType, BedroomsTotal, BathroomsTotalInteger,
            LivingArea, LotSizeAcres, YearBuilt, City, StateOrProvince, PostalCode,
            CountyOrParish, UnparsedAddress, PrimaryPhoto, ListOfficeName,
            SubdivisionName, WaterfrontYN, PoolPrivateYN, GarageSpaces,
            NewConstructionYN, Zoning, ListingContractDate,
            InternetEntireListingDisplayYN, InternetAddressDisplayYN
        FROM sneak_listings
        WHERE ListingKey IN (${placeholders})
          AND InternetEntireListingDisplayYN = 1
          AND StandardStatus IN ('Active', 'Active Under Contract', 'Pending')
          AND ${scope.clause}
    `).bind(...listingKeys, ...scope.binds).all();

    const eligibleByKey = new Map();
    for (const row of rows.results || []) {
        if (!isListingIdxEligible(row)) continue;
        const item = applyListingDisplayControls(row);
        eligibleByKey.set(item.ListingKey, item);
    }

    const data = listingKeys.map(key => eligibleByKey.get(key)).filter(Boolean);
    return jsonResponse({ data, count: data.length, limit: 20 }, 200, allowedOrigin, 'private, max-age=0, no-store');
}

function publicSharedListUnavailable(allowedOrigin) {
    return jsonResponse({
        error: 'SharedListUnavailable',
        message: 'This shared list is no longer available.'
    }, 404, allowedOrigin, 'private, max-age=0, no-store');
}

/**
 * GET /idx/v1/shared-list/:slug?site=...
 * Anonymous-capable, signed-bootstrap public read. The slug is an unlisted,
 * revocable capability identifier; tenant scope remains authoritative.
 */
export async function handlePublicSharedList(publicSlug, site, env, allowedOrigin) {
    const slug = String(publicSlug || '').trim();
    if (!/^[a-f0-9]{48}$/i.test(slug)) return publicSharedListUnavailable(allowedOrigin);

    const list = await env.DB.prepare(`
        SELECT id, name
        FROM sneak_consumer_shared_lists
        WHERE public_slug = ? AND site_id = ? AND share_enabled = 1
        LIMIT 1
    `).bind(slug, site.site_id).first();
    if (!list) return publicSharedListUnavailable(allowedOrigin);

    const itemRows = await env.DB.prepare(`
        SELECT listing_key, sort_order
        FROM sneak_consumer_shared_list_items
        WHERE list_id = ?
        ORDER BY sort_order ASC, created_at ASC, id ASC
        LIMIT 25
    `).bind(list.id).all();
    const items = itemRows.results || [];
    const listingKeys = items.map(item => item.listing_key).filter(Boolean);
    const scope = buildTenantListingScope(site);
    if (!scope.valid) return publicSharedListUnavailable(allowedOrigin);

    const eligibleByKey = new Map();
    if (listingKeys.length) {
        const placeholders = listingKeys.map(() => '?').join(',');
        const rows = await env.DB.prepare(`
            SELECT
                ListingKey, ListingId, ListPrice, OriginalListPrice, StandardStatus,
                PropertyType, PropertySubType, BedroomsTotal, BathroomsTotalInteger,
                LivingArea, LotSizeAcres, YearBuilt, City, StateOrProvince, PostalCode,
                CountyOrParish, UnparsedAddress, PrimaryPhoto, ListOfficeName,
                SubdivisionName, WaterfrontYN, PoolPrivateYN, GarageSpaces,
                NewConstructionYN, Zoning, ListingContractDate,
                InternetEntireListingDisplayYN, InternetAddressDisplayYN
            FROM sneak_listings
            WHERE ListingKey IN (${placeholders})
              AND InternetEntireListingDisplayYN = 1
              AND StandardStatus IN ('Active', 'Active Under Contract', 'Pending')
              AND ${scope.clause}
        `).bind(...listingKeys, ...scope.binds).all();
        for (const row of rows.results || []) {
            if (!isListingIdxEligible(row)) continue;
            const current = applyListingDisplayControls(row);
            eligibleByKey.set(current.ListingKey, current);
        }
    }

    const properties = listingKeys.map(key => eligibleByKey.get(key)).filter(Boolean);
    return jsonResponse({
        name: list.name,
        site: {
            displayName: site.display_name || site.site_name || 'Real Estate Search',
            brokerage: site.brokerage || '',
            logoUrl: site.logo_url || ''
        },
        count: properties.length,
        properties
    }, 200, allowedOrigin, 'private, max-age=0, no-store');
}

/**
 * GET /idx/v1/listing/:listingKey?site=abc123
 */
async function handleListingDetail(listingKey, site, req, env, ctx, allowedOrigin) {
    const scope = buildTenantListingScope(site);
    if (!scope.valid) {
        return jsonResponse({ error: 'InvalidTenantScope', message: 'Tenant scope is invalid.' }, 403, allowedOrigin);
    }

    const query = `
        SELECT * FROM sneak_listings 
        WHERE (ListingKey = ? OR ListingId = ?) AND ${scope.clause}
    `;
    const d1Listing = await env.DB.prepare(query).bind(listingKey, listingKey, ...scope.binds).first();

    if (!d1Listing) {
        const globalExists = await env.DB.prepare("SELECT ListingKey, InternetEntireListingDisplayYN, StandardStatus FROM sneak_listings WHERE (ListingKey = ? OR ListingId = ?)").bind(listingKey, listingKey).first();
        if (globalExists && isListingIdxEligible(globalExists)) {
            return jsonResponse({ error: 'ScopeMismatch', message: 'Property is outside this tenant authorized scope.' }, 403, allowedOrigin);
        }
        return jsonResponse({ error: 'ListingNotFound', message: 'Property not found or not accessible within this scope.' }, 404, allowedOrigin);
    }

    if (!isListingIdxEligible(d1Listing)) {
        return jsonResponse({ error: 'ListingNotFound', message: 'Property is not accessible for online display.' }, 404, allowedOrigin);
    }

    let fullDetails = applyListingDisplayControls({ ...d1Listing });

    if (fullDetails.Longitude && fullDetails.Latitude && !fullDetails.Coordinates) {
        fullDetails.Coordinates = [fullDetails.Longitude, fullDetails.Latitude];
    }

    // Canonical synchronized gallery. This is the primary detail/photo contract.
    fullDetails.Media = getListingMediaUrls(fullDetails)
        .map((url, index) => ({ MediaURL: url, Order: index }));

    const extended = await readPublicPropertyDetails(env.DB,fullDetails.ListingKey);
    fullDetails.PublicPropertySections = publicPropertySections(extended,fullDetails);
    fullDetails.PublicVirtualTour = publicHttps(extended.tour);

    // Note: Usage writes for listing detail views suppressed to protect D1 write quota
    return jsonResponse({ data: fullDetails }, 200, allowedOrigin, 'public, max-age=120, s-maxage=600');
}

/**
 * GET /idx/v1/listing/:listingKey/media?site=abc123
 */
async function handleListingMedia(listingKey, site, req, env, ctx, allowedOrigin) {
    const scope = buildTenantListingScope(site);
    if (!scope.valid) {
        return jsonResponse({ error: 'InvalidTenantScope', message: 'Tenant scope is invalid.' }, 403, allowedOrigin);
    }

    const row = await env.DB.prepare(
        `SELECT ListingKey, PrimaryPhoto, MediaJSON, InternetEntireListingDisplayYN, StandardStatus FROM sneak_listings WHERE (ListingKey = ? OR ListingId = ?) AND ${scope.clause}`
    ).bind(listingKey, listingKey, ...scope.binds).first();

    if (!row || !isListingIdxEligible(row)) {
        return jsonResponse({ error: 'ListingNotFound', message: 'Property media not accessible.' }, 404, allowedOrigin);
    }

    const mediaUrls = getListingMediaUrls(row);

    const payload = {
        listingKey: row.ListingKey,
        media: mediaUrls
    };

    return jsonResponse(payload, 200, allowedOrigin, 'public, max-age=300, s-maxage=600');
}

/**
 * GET /idx/v1/agent/:mlsId/listings?site=abc123
 */
async function handleAgentListings(agentMlsId, url, site, env, allowedOrigin) {
    if (site.scope_type === 'agent' && site.scope_value && site.scope_value !== agentMlsId) {
        return jsonResponse({
            error: 'Forbidden',
            message: 'Agent-scoped sites cannot query listings for other MLS agents.'
        }, 403, allowedOrigin);
    }

    const scope = buildTenantListingScope(site);
    if (!scope.valid) {
        return jsonResponse({ error: 'InvalidTenantScope', message: 'Tenant scope is invalid.' }, 403, allowedOrigin);
    }

    const limit = Math.min(50, Math.max(1, parseInt(url.searchParams.get('limit'), 10) || 20));
    const pinListings = url.searchParams.get('pinListings');
    const pinnedKeys = pinListings ? String(pinListings).split(',').map(k => k.trim()).filter(Boolean) : [];

    let orderClause = 'ORDER BY ListingContractDate DESC';
    const orderBinds = [];
    if (pinnedKeys.length > 0) {
        const placeholders = pinnedKeys.map(() => '?').join(',');
        orderClause = `ORDER BY CASE WHEN ListingKey IN (${placeholders}) THEN 0 ELSE 1 END ASC, ListingContractDate DESC`;
        orderBinds.push(...pinnedKeys);
    }

    const results = await env.DB.prepare(`
        SELECT ListingKey, ListingId, ListPrice, UnparsedAddress, City, BedroomsTotal, BathroomsTotalInteger, LivingArea, PrimaryPhoto, StandardStatus, PropertyType, PropertySubType
        FROM sneak_listings
        WHERE ListAgentMlsId = ? AND StandardStatus = 'Active' AND ${scope.clause}
        ${orderClause} LIMIT ?
    `).bind(agentMlsId, ...scope.binds, ...orderBinds, limit).all();

    const data = (results.results || []).map(row => ({
        ...row,
        isPinned: pinnedKeys.includes(row.ListingKey)
    }));

    return jsonResponse({ data }, 200, allowedOrigin, 'public, max-age=300, s-maxage=600');
}

/**
 * GET /idx/v1/open-houses?site=abc123
 */
async function handleOpenHouses(url, site, env, allowedOrigin) {
    const scope = buildTenantListingScope(site, 'l');
    if (!scope.valid) {
        return jsonResponse({ error: 'InvalidTenantScope', message: 'Tenant scope is invalid.' }, 403, allowedOrigin);
    }

    const todayStr = new Date().toISOString().split('T')[0];
    const dateFrom = url.searchParams.get('dateFrom') || todayStr;
    const dateTo = url.searchParams.get('dateTo');
    const city = (url.searchParams.get('city') || '').trim();
    const agentMlsId = url.searchParams.get('agent');
    const officeMlsId = url.searchParams.get('office');

    const whereClauses = ["oh.OpenHouseDate >= ?"];
    const bindValues = [dateFrom];

    if (dateTo) {
        whereClauses.push("oh.OpenHouseDate <= ?");
        bindValues.push(dateTo);
    }

    whereClauses.push(scope.clause);
    bindValues.push(...scope.binds);

    if (city) {
        whereClauses.push("LOWER(l.City) = LOWER(?)");
        bindValues.push(city);
    }

    if (site.scope_type === 'market') {
        if (agentMlsId) {
            whereClauses.push("l.ListAgentMlsId = ?");
            bindValues.push(agentMlsId);
        }
        if (officeMlsId) {
            whereClauses.push("(l.ListOfficeMlsId = ? OR l.ListOfficeKey = ?)");
            bindValues.push(officeMlsId, officeMlsId);
        }
    }

    // Pinning support for Open Houses
    const pinOwn = url.searchParams.get('pinOwn') === '1' || url.searchParams.get('pinOwn') === 'true';
    const pinAgent = url.searchParams.get('pinAgent') || url.searchParams.get('pinAgents');
    const pinListings = url.searchParams.get('pinListings');
    const pinnedOHAgents = [];
    const pinnedOHListings = [];
    if (pinOwn) {
        const ownAgent = site.default_agent_mls_id || (site.scope_type === 'agent' ? site.scope_value : null);
        if (ownAgent) pinnedOHAgents.push(String(ownAgent).trim());
    }
    if (pinAgent) {
        String(pinAgent).split(',').map(a => a.trim()).filter(Boolean).forEach(a => {
            if (!pinnedOHAgents.includes(a)) pinnedOHAgents.push(a);
        });
    }
    if (pinListings) {
        String(pinListings).split(',').map(k => k.trim()).filter(Boolean).forEach(k => {
            if (!pinnedOHListings.includes(k)) pinnedOHListings.push(k);
        });
    }

    const ohOrderBinds = [];
    const ohWhenClauses = [];
    if (pinnedOHListings.length > 0) {
        const placeholders = pinnedOHListings.map(() => '?').join(',');
        ohWhenClauses.push(`WHEN l.ListingKey IN (${placeholders}) THEN 0`);
        ohOrderBinds.push(...pinnedOHListings);
    }
    if (pinnedOHAgents.length > 0) {
        const placeholders = pinnedOHAgents.map(() => '?').join(',');
        ohWhenClauses.push(`WHEN l.ListAgentMlsId IN (${placeholders}) THEN 1`);
        ohOrderBinds.push(...pinnedOHAgents);
    }
    let ohOrderSQL = "ORDER BY oh.OpenHouseDate ASC, oh.OpenHouseStartTime ASC";
    if (ohWhenClauses.length > 0) {
        ohOrderSQL = `ORDER BY CASE ${ohWhenClauses.join(' ')} ELSE 2 END ASC, oh.OpenHouseDate ASC, oh.OpenHouseStartTime ASC`;
    }

    const query = `
        SELECT 
            oh.OpenHouseKey, oh.ListingKey, oh.OpenHouseStartTime, oh.OpenHouseEndTime, oh.OpenHouseDate, oh.OpenHouseRemarks, oh.PropertyData,
            l.UnparsedAddress, l.City, l.ListPrice, l.BedroomsTotal, l.BathroomsTotalInteger, l.LivingArea, l.PrimaryPhoto, l.ListAgentFullName, l.ListOfficeName, l.ListAgentMlsId
        FROM sneak_open_houses oh
        JOIN sneak_listings l ON oh.ListingKey = l.ListingKey
        WHERE ${whereClauses.join(' AND ')}
        ${ohOrderSQL}
        LIMIT 100
    `;

    const results = await env.DB.prepare(query).bind(...bindValues, ...ohOrderBinds).all();

    const data = (results.results || []).map(row => {
        let property = null;
        try { property = JSON.parse(row.PropertyData); } catch {}
        if (!property) {
            property = {
                ListingKey: row.ListingKey,
                UnparsedAddress: row.UnparsedAddress,
                City: row.City,
                ListPrice: row.ListPrice,
                BedroomsTotal: row.BedroomsTotal,
                BathroomsTotalInteger: row.BathroomsTotalInteger,
                LivingArea: row.LivingArea,
                PrimaryPhoto: row.PrimaryPhoto,
                ListAgentFullName: row.ListAgentFullName,
                ListOfficeName: row.ListOfficeName
            };
        }
        const isPinned = (pinnedOHListings.includes(row.ListingKey) || pinnedOHAgents.includes(String(row.ListAgentMlsId || '').trim()));
        return {
            isPinned: Boolean(isPinned),
            openHouse: {
                openHouseKey: row.OpenHouseKey,
                listingKey: row.ListingKey,
                startTime: row.OpenHouseStartTime,
                endTime: row.OpenHouseEndTime,
                date: row.OpenHouseDate,
                remarks: row.OpenHouseRemarks
            },
            property
        };
    });

    return jsonResponse({ data }, 200, allowedOrigin, 'public, max-age=300, s-maxage=300');
}

/**
 * POST /idx/v1/lead
 */
async function handleLeadSubmission(req, site, env, ctx, allowedOrigin, pageId = null) {
    let body;
    try {
        body = await req.json();
    } catch {
        return jsonResponse({ error: 'InvalidJSON', message: 'Malformed JSON payload.' }, 400, allowedOrigin);
    }

    if (!body || typeof body !== 'object' || ['name','email','phone','message','listingKey','leadType','sourceUrl','companyWebsite'].some(key => body[key] != null && typeof body[key] !== 'string')) return jsonResponse({error:'ValidationError',message:'Contact fields must be text.'},400,allowedOrigin);
    if (body.companyWebsite) return jsonResponse({success:true},201,allowedOrigin);
    const name = (body.name || '').trim().substring(0, 100);
    const email = (body.email || '').trim().substring(0, 150);
    const phone = (body.phone || '').trim().substring(0, 30);
    const message = (body.message || '').trim().substring(0, 2000);
    const listingKey = (body.listingKey || '').trim().substring(0, 50) || null;
    const leadType = (body.leadType || 'property_inquiry').substring(0, 50);
    const sourceUrl = (body.sourceUrl || req.headers.get('Referer') || '').substring(0, 500);

    // Validation
    if (!name || !email) {
        return jsonResponse({ error: 'ValidationError', message: 'Name and Email are required fields.' }, 400, allowedOrigin);
    }

    const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
    if (!emailRegex.test(email)) {
        return jsonResponse({ error: 'ValidationError', message: 'Please provide a valid email address.' }, 400, allowedOrigin);
    }

    // Bound inquiry spam before it can create contacts or owner email jobs.
    const bucket = Math.floor(Date.now() / 900000);
    const identity = site.site_id + ':' + (req.headers.get('CF-Connecting-IP') || 'unknown') + ':' + bucket;
    const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(identity));
    const rateKey = Array.from(new Uint8Array(digest), n => n.toString(16).padStart(2,'0')).join('');
    const allowance = await env.DB.prepare(`INSERT INTO sneak_lead_rate_limits(id,count,expires_at) VALUES(?,1,?)
      ON CONFLICT(id) DO UPDATE SET count=count+1 WHERE count<10 RETURNING count`).bind(rateKey,new Date((bucket+2)*900000).toISOString()).first();
    if (!allowance) return jsonResponse({error:'RateLimited',message:'Too many requests. Please try again in 15 minutes.'},429,allowedOrigin);

    // If listingKey is provided, strictly validate that it exists inside the tenant's authorized scope
    if (listingKey) {
        const scope = buildTenantListingScope(site);
        if (!scope.valid) {
            return jsonResponse({ error: 'InvalidTenantScope', message: 'Tenant scope is invalid.' }, 403, allowedOrigin);
        }
        const exists = await env.DB.prepare(
            `SELECT ListingKey FROM sneak_listings WHERE (ListingKey = ? OR ListingId = ?) AND ${scope.clause}`
        ).bind(listingKey, listingKey, ...scope.binds).first();
        
        if (!exists) {
            return jsonResponse({
                error: 'InvalidListingKey',
                message: 'The requested listing does not exist or is outside this site scope.'
            }, 400, allowedOrigin);
        }
    }

    const leadId = 'lead_' + Date.now().toString(36) + '_' + Math.random().toString(36).substring(2, 7);

    // Save lead into sneak_leads
    await env.DB.prepare(`
        INSERT INTO sneak_leads (
            id, site_id, listing_key, lead_type, name, email, phone, message, source_url, created_at${pageId ? ", page_id" : ""}
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP${pageId ? ", ?" : ""})
    `).bind(
        leadId, site.site_id, listingKey, leadType, name, email, phone, message, sourceUrl, ...(pageId ? [pageId] : [])
    ).run();

    await notifyOwner(env,ctx,'inquiry_'+leadId);
    if (ctx && ctx.waitUntil) {
        ctx.waitUntil(recordUsage(site.site_id, 'leads', env));
    }

    return jsonResponse({
        success: true,
        leadId,
        message: 'Inquiry received successfully. Our team will contact you soon.'
    }, 201, allowedOrigin);
}

/* ==========================================================================
   METRICS & SYNCHRONIZATION ENGINE
   ========================================================================== */

async function recordUsage(siteId, column, env) {
    // Strictly restrict usage row writes to high-value conversions (e.g. 'leads') to protect D1 write limits
    if (column !== 'leads') return;
    try {
        const today = new Date().toISOString().split('T')[0];
        const id = `${siteId}_${today}`;
        await env.DB.prepare(`
            INSERT INTO sneak_usage (id, site_id, usage_date, ${column})
            VALUES (?, ?, ?, 1)
            ON CONFLICT(site_id, usage_date) DO UPDATE SET
                ${column} = ${column} + 1
        `).bind(id, siteId, today).run();
    } catch (err) {
        console.warn('Failed to record usage metric:', err);
    }
}

/**
 * Synchronizes full statewide / regional IDX listings from Bridge into sneak_listings.
 */
async function syncSneakListings(env) {
    console.log("Starting SNEAK Listing Dataset Sync...");

    const SEL = [
        'ListingKey', 'ListingId', 'ListPrice', 'OriginalListPrice',
        'UnparsedAddress', 'StreetNumber', 'StreetName', 'UnitNumber',
        'City', 'StateOrProvince', 'PostalCode', 'CountyOrParish',
        'BedroomsTotal', 'BathroomsTotalInteger', 'BathroomsFull', 'BathroomsHalf',
        'LivingArea', 'StandardStatus', 'PropertyType', 'PropertySubType',
        'ListingContractDate', 'ModificationTimestamp', 'StatusChangeTimestamp',
        'YearBuilt', 'LotSizeAcres', 'Latitude', 'Longitude', 'Coordinates',
        'Media', 'PublicRemarks', 'SubdivisionName',
        'ListAgentKey', 'ListAgentMlsId', 'ListAgentFullName', 'ListAgentEmail', 'ListAgentDirectPhone',
        'ListOfficeKey', 'ListOfficeMlsId', 'ListOfficeName', 'ListOfficePhone',
        'OriginatingSystemKey', 'OriginatingSystemName'
    ].join(',');

    const baseFilter = "OriginatingSystemKey eq 'bsaor' and StateOrProvince eq 'FL' and (StandardStatus eq 'Active' or StandardStatus eq 'Active Under Contract' or StandardStatus eq 'Pending')";
    const batchSize = 200;
    const allFetchedKeys = new Set();

    const searchParams = new URLSearchParams({
        '$filter': baseFilter,
        '$select': SEL,
        '$top': batchSize.toString()
    });

    let next = `https://api.bridgedataoutput.com/api/v2/OData/bsaor/Property?${searchParams.toString()}&access_token=${env.BRIDGE_TOKEN}`;
    let syncSuccess = true;
    let totalProcessed = 0;

    while (next) {
        let res;
        try {
            res = await fetch(next, { headers: { Accept: 'application/json' } });
        } catch (fetchErr) {
            console.error("Bridge network error during listing sync:", fetchErr);
            syncSuccess = false;
            break;
        }

        if (!res.ok) {
            console.error(`Bridge API returned HTTP ${res.status} during listing sync.`);
            syncSuccess = false;
            break;
        }

        let data;
        try {
            data = await res.json();
        } catch (jsonErr) {
            console.error("Bridge response JSON parse error:", jsonErr);
            syncSuccess = false;
            break;
        }

        const items = data.value || [];
        if (!items.length) break;

        const statements = items.map(i => {
            allFetchedKeys.add(i.ListingKey);

            let photo = '';
            if (i.Media && Array.isArray(i.Media) && i.Media.length > 0) {
                const sorted = i.Media.sort((a, b) => (a.Order || 0) - (b.Order || 0));
                photo = sorted[0].MediaURL || sorted[0].MediaUrl || sorted[0].MediaURLLarge || '';
            }

            const lat = i.Latitude || i.Coordinates?.[1] || null;
            const lng = i.Longitude || i.Coordinates?.[0] || null;

            return env.DB.prepare(`
                INSERT OR REPLACE INTO sneak_listings (
                    ListingKey, ListingId, ListPrice, OriginalListPrice,
                    UnparsedAddress, StreetNumber, StreetName, UnitNumber,
                    City, StateOrProvince, PostalCode, CountyOrParish,
                    BedroomsTotal, BathroomsTotalInteger, BathroomsFull, BathroomsHalf,
                    LivingArea, StandardStatus, PropertyType, PropertySubType,
                    ListingContractDate, ModificationTimestamp, StatusChangeTimestamp,
                    YearBuilt, LotSizeAcres, Latitude, Longitude,
                    PrimaryPhoto, PublicRemarks, SubdivisionName,
                    ListAgentKey, ListAgentMlsId, ListAgentFullName, ListAgentEmail, ListAgentDirectPhone,
                    ListOfficeKey, ListOfficeMlsId, ListOfficeName, ListOfficePhone,
                    OriginatingSystemKey, OriginatingSystemName, updated_at
                ) VALUES (
                    ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, CURRENT_TIMESTAMP
                )
            `).bind(
                i.ListingKey, i.ListingId || null, i.ListPrice || null, i.OriginalListPrice || null,
                i.UnparsedAddress || null, i.StreetNumber || null, i.StreetName || null, i.UnitNumber || null,
                i.City || null, i.StateOrProvince || null, i.PostalCode || null, i.CountyOrParish || null,
                i.BedroomsTotal || null, i.BathroomsTotalInteger || null, i.BathroomsFull || null, i.BathroomsHalf || null,
                i.LivingArea || null, i.StandardStatus || null, i.PropertyType || null, i.PropertySubType || null,
                i.ListingContractDate || null, i.ModificationTimestamp || null, i.StatusChangeTimestamp || null,
                i.YearBuilt || null, i.LotSizeAcres || null, lat, lng,
                photo, i.PublicRemarks || null, i.SubdivisionName || null,
                i.ListAgentKey || null, i.ListAgentMlsId || null, i.ListAgentFullName || null, i.ListAgentEmail || null, i.ListAgentDirectPhone || null,
                i.ListOfficeKey || null, i.ListOfficeMlsId || null, i.ListOfficeName || null, i.ListOfficePhone || null,
                i.OriginatingSystemKey || null, i.OriginatingSystemName || null
            );
        });

        for (let i = 0; i < statements.length; i += 50) {
            await env.DB.batch(statements.slice(i, i + 50));
        }

        totalProcessed += items.length;

        next = data['@odata.nextLink'] || null;
        if (next && !next.includes('access_token')) {
            next += (next.includes('?') ? '&' : '?') + 'access_token=' + env.BRIDGE_TOKEN;
        }
    }

    // Safe Stale Cleanup: Only prune listings if the entire sync succeeded without errors
    if (syncSuccess && allFetchedKeys.size > 0) {
        try {
            const existing = await env.DB.prepare("SELECT ListingKey FROM sneak_listings").all();
            const staleKeys = (existing.results || []).filter(r => !allFetchedKeys.has(r.ListingKey)).map(r => r.ListingKey);

            if (staleKeys.length > 0) {
                console.log(`Pruning ${staleKeys.length} stale listings from sneak_listings...`);
                for (let i = 0; i < staleKeys.length; i += 50) {
                    const chunk = staleKeys.slice(i, i + 50);
                    const placeholders = chunk.map(() => '?').join(',');
                    await env.DB.prepare(`DELETE FROM sneak_listings WHERE ListingKey IN (${placeholders})`).bind(...chunk).run();
                }
            }
        } catch (cleanupErr) {
            console.error("Stale listing cleanup error:", cleanupErr);
        }
    } else if (!syncSuccess) {
        console.warn("Listing sync encountered errors. Stale cleanup skipped to preserve existing data.");
    }

    console.log(`SNEAK Listing Sync Complete. Processed: ${totalProcessed}, Active Keys: ${allFetchedKeys.size}`);
}

/**
 * Generalized Open House Sync (today - 1 day through today + 30 days)
 */
async function syncSneakOpenHouses(env) {
    console.log("Starting SNEAK Open House Sync...");

    const today = new Date();
    const startDate = new Date(today);
    startDate.setDate(today.getDate() - 1);
    const endDate = new Date(today);
    endDate.setDate(today.getDate() + 30);

    const startStr = startDate.toISOString().split('T')[0];
    const endStr = endDate.toISOString().split('T')[0];

    const ohFilter = `OpenHouseStatus eq 'Active' and OpenHouseDate ge ${startStr} and OpenHouseDate le ${endStr}`;
    const ohURL = `https://api.bridgedataoutput.com/api/v2/OData/bsaor/OpenHouse?$filter=${encodeURIComponent(ohFilter)}&$top=200&$orderby=OpenHouseStartTime asc&access_token=${env.BRIDGE_TOKEN}`;

    let ohRec = [];
    let next = ohURL;
    let syncSuccess = true;

    while (next) {
        let res;
        try {
            res = await fetch(next);
        } catch (err) {
            console.error("Open house sync fetch error:", err);
            syncSuccess = false;
            break;
        }

        if (!res.ok) {
            console.error("Open house sync Bridge error:", res.status);
            syncSuccess = false;
            break;
        }

        const d = await res.json();
        ohRec.push(...(d.value || []));
        next = d['@odata.nextLink'] || null;
        if (next && !next.includes('access_token')) {
            next += (next.includes('?') ? '&' : '?') + 'access_token=' + env.BRIDGE_TOKEN;
        }
    }

    if (!syncSuccess || !ohRec.length) {
        console.log(`Open house sync finished. Found: ${ohRec.length} records. (Success: ${syncSuccess})`);
        return;
    }

    const listingKeys = [...new Set(ohRec.map(r => r.ListingKey))];
    let properties = [];
    const PROP_SEL = 'ListingKey,ListingId,UnparsedAddress,City,PostalCode,ListPrice,PropertyType,PropertySubType,BedroomsTotal,BathroomsTotalInteger,LivingArea,LotSizeAcres,YearBuilt,StandardStatus,SubdivisionName,ListAgentFullName,ListAgentEmail,ListAgentDirectPhone,ListAgentKey,ListOfficeName,ListOfficePhone,ListOfficeMlsId,PublicRemarks,Coordinates,Media';

    for (let i = 0; i < listingKeys.length; i += 25) {
        const chunk = listingKeys.slice(i, i + 25);
        const batchFilter = chunk.map(k => `ListingKey eq '${escapeODataString(k)}'`).join(' or ');
        const pURL = `https://api.bridgedataoutput.com/api/v2/OData/bsaor/Property?$filter=${encodeURIComponent(`(${batchFilter})`)}&$top=100&$select=${PROP_SEL}&access_token=${env.BRIDGE_TOKEN}`;
        try {
            const pres = await fetch(pURL);
            if (pres.ok) {
                const pd = await pres.json();
                properties.push(...(pd.value || []));
            }
        } catch (propErr) {
            console.warn("Error fetching property batch for open houses:", propErr);
        }
    }

    const propMap = new Map(properties.map(p => [p.ListingKey, p]));

    const statements = ohRec.map(oh => {
        const p = propMap.get(oh.ListingKey) || null;
        const id = 'oh_' + (oh.OpenHouseKey || oh.ListingKey);
        return env.DB.prepare(`
            INSERT OR REPLACE INTO sneak_open_houses (
                id, OpenHouseKey, ListingKey, OpenHouseStartTime, OpenHouseEndTime, OpenHouseDate, OpenHouseRemarks, PropertyData, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        `).bind(
            id, oh.OpenHouseKey || oh.ListingKey, oh.ListingKey, oh.OpenHouseStartTime, oh.OpenHouseEndTime, oh.OpenHouseDate, oh.OpenHouseRemarks || '', JSON.stringify(p)
        );
    });

    for (let i = 0; i < statements.length; i += 50) {
        await env.DB.batch(statements.slice(i, i + 50));
    }

    // Safe Stale Cleanup for sneak_open_houses
    const validOhKeys = new Set(ohRec.map(oh => oh.OpenHouseKey || oh.ListingKey));
    if (syncSuccess && validOhKeys.size > 0) {
        try {
            const existing = await env.DB.prepare("SELECT OpenHouseKey FROM sneak_open_houses").all();
            const staleKeys = (existing.results || []).filter(row => !validOhKeys.has(row.OpenHouseKey)).map(r => r.OpenHouseKey);
            for (let i = 0; i < staleKeys.length; i += 50) {
                const chunk = staleKeys.slice(i, i + 50);
                const placeholders = chunk.map(() => "?").join(",");
                await env.DB.prepare(`DELETE FROM sneak_open_houses WHERE OpenHouseKey IN (${placeholders})`).bind(...chunk).run();
            }
        } catch (cleanupErr) {
            console.error("Open house stale cleanup error:", cleanupErr);
        }
    }

    console.log(`Successfully synced ${ohRec.length} SNEAK open houses.`);
}

/* ==========================================================================
   UTILITY HELPERS
   ========================================================================== */

function escapeODataString(str) {
    if (typeof str !== 'string') return '';
    return str.replace(/'/g, "''");
}

function jsonResponse(data, status = 200, allowedOrigin = null, cacheControl = null) {
    const headers = new Headers();
    headers.set('Content-Type', 'application/json');
    if (allowedOrigin) {
        headers.set('Access-Control-Allow-Origin', allowedOrigin);
        headers.set('Vary', 'Origin');
    }
    headers.set('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    headers.set('Access-Control-Allow-Headers', 'Content-Type, Authorization, X-Requested-With, X-Site-Key, X-SNEAK-Session');

    if (cacheControl) {
        headers.set('Cache-Control', cacheControl);
    } else {
        headers.set('Cache-Control', 'no-store');
    }

    return new Response(JSON.stringify(data), { status, headers });
}
