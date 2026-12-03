import { renderPropertyDomainWorker } from './property-domain.js';
import { buildTenantListingScope, isListingIdxEligible, applyListingDisplayControls } from './idx-query.js';
import { isAccountEntitled } from './entitlement.js';

const response = (data, status = 200) => Response.json(data, {status, headers:{'Cache-Control':'no-store'}});
const unavailable = () => response({message:'This listing page is unavailable.'}, 404);
const statuses = "('Active','Active Under Contract','Pending')";

const siteQuery = `SELECT s.*, s.id AS site_id, a.status AS account_status, a.agent_mls_id,
    e.status AS entitlement_status, e.grace_until, e.expires_at,
    b.display_name, b.brokerage, b.agent_photo_url
    FROM sneak_sites s JOIN sneak_accounts a ON a.id=s.account_id
    LEFT JOIN sneak_account_entitlements e ON e.account_id=a.id
    LEFT JOIN sneak_branding b ON b.site_id=s.id`;

function canPublish(site) {
    return site?.status === 'active' && isAccountEntitled(
        site.account_status, site.entitlement_status, site.grace_until, new Date(), site.expires_at
    );
}

function publicationScope(site) {
    const scope = buildTenantListingScope(site);
    if (!scope.valid) return scope;
    if (site.scope_type !== 'market') return scope;
    return site.agent_mls_id ? {...scope, clause:'ListAgentMlsId = ?', binds:[site.agent_mls_id]} : {valid:false};
}

async function listingFor(db, site, key) {
    const scope = publicationScope(site);
    if (!canPublish(site) || !scope.valid) return null;
    const listing = await db.prepare(`SELECT * FROM sneak_listings WHERE ListingKey=? AND ${scope.clause}`)
        .bind(key, ...scope.binds).first();
    return isListingIdxEligible(listing) && listing.StandardStatus ? applyListingDisplayControls(listing) : null;
}

async function renderWithDetails(db, renderPage, {site,listing,preview}) {
    let details = {};
    try {
        const row = await db.prepare(`SELECT details_json FROM sneak_listing_public_details
            WHERE listing_key=? AND refreshed_at>=datetime('now','-2 days')`).bind(listing.ListingKey).first();
        details = row ? JSON.parse(row.details_json) : {};
    } catch {
        // Core listing facts remain available before enrichment or during a partial rollout.
    }
    return renderPage({site,listing,preview,details});
}

export function pagePath(site, slug) {
    return '/property/' + encodeURIComponent(site) + '/' + slug;
}

export async function publishedListingLinks(db, site) {
    const scope = publicationScope({...site, agent_mls_id:site.default_agent_mls_id});
    if (!scope.valid) return [];
    const {results} = await db.prepare(`SELECT l.ListingKey, p.slug FROM sneak_listing_pages p
        JOIN sneak_listings l ON l.ListingKey=p.listing_key
        WHERE p.site_id=? AND p.published=1 AND l.InternetEntireListingDisplayYN=1
        AND l.StandardStatus IN ${statuses} AND ${scope.clause}`)
        .bind(site.site_id,...scope.binds).all();
    return results.map(({ListingKey,slug})=>({listingKey:ListingKey,path:pagePath(site.site_key,slug)}));
}

export async function listingPagesApi(req, env, member, renderPage) {
    const db = env.DB;
    const url = new URL(req.url);
    const siteId = url.searchParams.get('site') || '';
    const {results:sites} = await db.prepare(`${siteQuery} WHERE s.account_id=? ORDER BY s.site_name,s.id`)
        .bind(member.account_id).all();
    const writable = ['owner','admin'].includes(member.member_role);
    const eligible = sites.filter(site => canPublish(site) && publicationScope(site).valid);
    const site = siteId ? eligible.find(item => item.id === siteId) : eligible[0];
    if (req.method === 'GET' && !site && !siteId) return response({sites:[], pages:[], listings:[], writable});
    if (!site) return unavailable();
    const scope = publicationScope(site);
    const base = env.SNEAK_SERVING_URL || (env.SNEAK_ENV === 'production'
        ? 'https://sneak-idx-worker.bonitaspringsrealtors.workers.dev'
        : 'https://sneak-idx-worker-staging.bonitaspringsrealtors.workers.dev');

    if (req.method === 'GET' && url.searchParams.has('preview')) {
        const page = await db.prepare('SELECT * FROM sneak_listing_pages WHERE id=? AND site_id=?')
            .bind(url.searchParams.get('preview'), site.id).first();
        const listing = page && await listingFor(db, site, page.listing_key);
        return listing ? renderWithDetails(db,renderPage,{site,listing,preview:true}) : unavailable();
    }

    if (req.method === 'GET' && url.searchParams.has('domain-worker')) {
        const page = await db.prepare('SELECT * FROM sneak_listing_pages WHERE id=? AND site_id=? AND published=1')
            .bind(url.searchParams.get('domain-worker'),site.id).first();
        if (!page || !await listingFor(db,site,page.listing_key)) return unavailable();
        const pageUrl = new URL(pagePath(site.site_key,page.slug),base).href;
        return new Response(renderPropertyDomainWorker(pageUrl),{headers:{
            'Content-Type':'text/plain; charset=utf-8',
            'Content-Disposition':'attachment; filename="property-domain-worker.js"',
            'Cache-Control':'no-store','X-Content-Type-Options':'nosniff'
        }});
    }

    if (req.method === 'GET') {
        const days = url.searchParams.get('days') === '7' ? 7 : 30;
        const search = (url.searchParams.get('q') || '').trim().slice(0,100);
        const {results:listings} = await db.prepare(`SELECT ListingKey, ListingId, UnparsedAddress, City, InternetAddressDisplayYN
            FROM sneak_listings WHERE ${scope.clause} AND InternetEntireListingDisplayYN=1 AND StandardStatus IN ${statuses}
            AND (?='' OR instr(lower(ListingId),lower(?))>0 OR
            (InternetAddressDisplayYN=1 AND instr(lower(UnparsedAddress),lower(?))>0))
            ORDER BY ModificationTimestamp DESC, ListingKey LIMIT 50`).bind(...scope.binds, search, search, search).all();
        const {results:pages} = await db.prepare(`SELECT p.id,p.slug,p.published,l.ListingId,l.City,
            CASE WHEN l.InternetAddressDisplayYN=1 THEN l.UnparsedAddress END AS address,
            CASE WHEN l.InternetEntireListingDisplayYN=1 AND l.StandardStatus IN ${statuses} THEN 1 ELSE 0 END AS eligible
            FROM sneak_listing_pages p LEFT JOIN sneak_listings l ON l.ListingKey=p.listing_key AND ${publicationScopeForJoin(site)}
            WHERE p.site_id=? ORDER BY p.rowid DESC`).bind(...scope.binds,site.id).all();
        const range = '-' + (days - 1) + ' days';
        const {results:daily} = await db.prepare(`SELECT d.* FROM sneak_listing_page_daily d
            JOIN sneak_listing_pages p ON p.id=d.page_id WHERE p.site_id=? AND d.day>=date('now',?) ORDER BY d.day`)
            .bind(site.id,range).all();
        const {results:inquiries} = await db.prepare(`SELECT page_id, date(created_at) AS day, COUNT(*) AS count
            FROM sneak_leads WHERE site_id=? AND page_id IS NOT NULL AND date(created_at)>=date('now',?)
            GROUP BY page_id,date(created_at)`).bind(site.id,range).all();
        return response({
            sites:eligible.map(({id,site_name})=>({id,name:site_name})), siteId:site.id, writable,
            listings:listings.map(applyListingDisplayControls), days, daily, inquiries,
            pages:pages.map(page=>({...page,url:new URL(pagePath(site.site_key,page.slug),base).href}))
        });
    }

    if (!writable) return response({message:'Only account owners and admins can publish pages.'},403);
    const body = await req.json().catch(()=>null);
    if (req.method === 'POST' && typeof body?.listingKey === 'string' && body.listingKey.length <= 100) {
        const listing = await listingFor(db,site,body.listingKey);
        if (!listing) return unavailable();
        const slug = typeof body.slug === 'string' ? body.slug.trim().toLowerCase() : '';
        if (!/^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(slug) || slug.length > 64) {
            return response({message:'Use up to 64 letters, numbers and single hyphens for the page address.'},400);
        }
        const created = await db.prepare(`INSERT OR IGNORE INTO sneak_listing_pages(id,site_id,listing_key,slug)
            VALUES (?,?,?,?) RETURNING id`).bind(crypto.randomUUID(),site.id,listing.ListingKey,slug).first();
        return created ? response(created,201) : response({message:'This listing or page address already has a page.'},409);
    }
    if (req.method === 'PUT' && typeof body?.id === 'string' && typeof body.published === 'boolean') {
        const page = await db.prepare('SELECT * FROM sneak_listing_pages WHERE id=? AND site_id=?').bind(body.id,site.id).first();
        if (!page || (body.published && !await listingFor(db,site,page.listing_key))) return unavailable();
        await db.prepare('UPDATE sneak_listing_pages SET published=? WHERE id=? AND site_id=?')
            .bind(+body.published,page.id,site.id).run();
        return response({ok:true});
    }
    return response({message:'Invalid listing page request.'},400);
}

function publicationScopeForJoin(site) {
    return site.scope_type === 'market' ? 'l.ListAgentMlsId=?' : buildTenantListingScope(site,'l').clause;
}

export async function publicListingPage(req, env, ctx, match, renderPage, submitLead) {
    const [,siteKey,slug,action] = match;
    let key;
    try { key = decodeURIComponent(siteKey); } catch { return unavailable(); }
    const site = await env.DB.prepare(`${siteQuery} WHERE s.site_key=?`).bind(key).first();
    if (!canPublish(site)) return unavailable();
    const page = await env.DB.prepare('SELECT * FROM sneak_listing_pages WHERE site_id=? AND slug=? AND published=1')
        .bind(site.id,slug).first();
    const listing = page && await listingFor(env.DB,site,page.listing_key);
    if (!listing) return unavailable();
    if (!action && (req.method === 'GET' || req.method === 'HEAD')) {
        const pageResponse = await renderWithDetails(env.DB,renderPage,{site,listing});
        return req.method === 'HEAD' ? new Response(null,{headers:pageResponse.headers}) : pageResponse;
    }
    const url = new URL(req.url);
    if (req.method !== 'POST' || req.headers.get('Origin') !== url.origin) return response({message:'Request rejected.'},403);
    if (action === 'inquiry') {
        const body = await req.json().catch(()=>null);
        if (!body || typeof body !== 'object') return response({message:'Invalid inquiry.'},400);
        const lead = new Request(req.url,{method:'POST',headers:req.headers,body:JSON.stringify({
            name:body.name,email:body.email,phone:body.phone,message:body.message,companyWebsite:body.companyWebsite,
            listingKey:listing.ListingKey,leadType:'property_inquiry',sourceUrl:url.origin+pagePath(key,slug)
        })});
        return submitLead(lead,site,env,ctx,url.origin,page.id);
    }
    if (action === 'view' || action === 'share') {
        const now = Date.now();
        const rateKey = 'page:' + page.id + ':' + action + ':' + (req.headers.get('CF-Connecting-IP') || 'local') + ':' + Math.floor(now / 900000);
        const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(rateKey));
        const rateId = Array.from(new Uint8Array(hash), n => n.toString(16).padStart(2,'0')).join('');
        const allowance = await env.DB.prepare(`INSERT INTO sneak_lead_rate_limits(id,count,expires_at) VALUES(?,1,?)
          ON CONFLICT(id) DO UPDATE SET count=count+1 WHERE count<40 RETURNING count`)
            .bind(rateId,new Date(now+1800000).toISOString()).first();
        if (!allowance) return response({message:'Too many activity requests.'},429);
        const views = +(action === 'view');
        await env.DB.prepare(`INSERT INTO sneak_listing_page_daily(page_id,day,views,shares) VALUES (?,date('now'),?,?)
            ON CONFLICT(page_id,day) DO UPDATE SET views=views+excluded.views, shares=shares+excluded.shares`)
            .bind(page.id,views,1-views).run();
        return response({ok:true});
    }
    return unavailable();
}
