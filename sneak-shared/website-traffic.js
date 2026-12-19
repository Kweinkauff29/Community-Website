const bucketMs = 15 * 60_000;
const trafficOrigins = new Set([
    'https://ursulaweinkauff.com',
    'https://www.ursulaweinkauff.com',
    'https://focus-realestate.com',
    'https://www.focus-realestate.com'
]);
export const websiteSiteKey = 'ursula-weinkauff';
export const quickSearchSiteKey = 'ursulaweinkauff-com';
export const trafficRetentionMs = 35 * 24 * 60 * 60_000;
const uuid = '[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}';
const visitBody = new RegExp(`^(${uuid}):(${uuid})$`, 'i');

export async function recordWebsiteVisit(request, db, limiter, now = Date.now()) {
    const origin = request.headers.get('Origin');
    const headers = { 'Cache-Control': 'no-store', Vary: 'Origin' };
    if (!trafficOrigins.has(origin)) return new Response(null, { status: 403, headers });
    headers['Access-Control-Allow-Origin'] = origin;
    if (request.headers.get('Sec-GPC') === '1' || request.headers.get('DNT') === '1' ||
        request.cf?.botManagement?.verifiedBot) return new Response(null, { status: 204, headers });
    const ip = request.headers.get('CF-Connecting-IP');
    if (limiter && ip && !(await limiter.limit({ key: ip })).success) {
        return new Response(null, { status: 429, headers });
    }

    // Bound reads even for requests without Content-Length.
    const reader = request.body?.getReader();
    if (!reader) return new Response(null, { status: 400, headers });
    const decoder = new TextDecoder();
    let body = '';
    let size = 0;
    while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        size += value.byteLength;
        if (size > 73) {
            await reader.cancel();
            return new Response(null, { status: 413, headers });
        }
        body += decoder.decode(value, { stream: true });
    }
    const ids = size === 73 ? visitBody.exec(body + decoder.decode()) : null;
    if (!ids) return new Response(null, { status: 400, headers });

    const site = await db.prepare(`SELECT s.id FROM sneak_sites s
        JOIN sneak_accounts a ON a.id=s.account_id
        JOIN sneak_contact_settings p ON p.site_id=s.id
        WHERE s.site_key=? AND s.status='active' AND a.status='active'`).bind(websiteSiteKey).first();
    if (!site) return new Response(null, { status: 404, headers });

    await db.batch([
        db.prepare(`INSERT OR IGNORE INTO sneak_website_visit_buckets
            (site_id,bucket_at,visitor_id,session_id) VALUES (?,?,?,?)`)
            .bind(site.id, Math.floor(now / bucketMs) * bucketMs, ids[1].toLowerCase(), ids[2].toLowerCase()),
        db.prepare(`UPDATE sneak_contact_settings SET traffic_started_at=?
            WHERE site_id=? AND traffic_started_at IS NULL`).bind(new Date(now).toISOString(), site.id),
    ]);
    return new Response(null, { status: 204, headers });
}

export async function websiteTraffic(db, siteId, start, end) {
    return db.prepare(`SELECT COUNT(DISTINCT visitor_id || session_id) AS visits,
        COUNT(DISTINCT visitor_id) AS visitors FROM sneak_website_visit_buckets
        WHERE site_id=? AND bucket_at>=? AND bucket_at<?`)
        .bind(siteId, Date.parse(start), Date.parse(end)).first();
}
