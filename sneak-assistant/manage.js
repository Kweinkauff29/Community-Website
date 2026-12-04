import { sourceOrigin, verifiedHosts } from './site.js';

const json = (data, status = 200) => Response.json(data,{status,headers:{'Cache-Control':'no-store'}});

export async function assistantManagement(req, env, accountId, canEdit) {
    if (!env.SNEAK_ASSISTANT_URL) return json({error:'Website assistant is unavailable for this environment.'},503);
    const db = env.DB;
    if (req.method === 'POST') {
        if (!canEdit || req.headers.get('Origin') !== new URL(req.url).origin) return json({error:'Permission denied.'},403);
        const payload = await req.json().catch(() => null);
        if (!payload || typeof payload.siteId !== 'string' || typeof payload.source !== 'string') return json({error:'Select a website and provide its URL.'},400);
        const site = await db.prepare('SELECT id FROM sneak_sites WHERE id=? AND account_id=? AND status=\'active\'').bind(payload.siteId,accountId).first();
        if (!site) return json({error:'Active website not found.'},404);
        const existing = await db.prepare('SELECT source_url,crawl_generation,lease_until FROM sneak_assistant_sites WHERE site_id=?').bind(site.id).first();
        const domains = await verifiedHosts(db,site.id);
        const source = sourceOrigin(payload.source,domains,{allowHttp:existing?.source_url === payload.source});
        if (!source) return json({error:'Use the HTTPS address of an authorized domain for this IDX website.'},400);
        if (existing?.crawl_generation || existing?.lease_until > Date.now()) return json({error:'An index run is already in progress.'},409);
        const result = await db.prepare(`
            INSERT INTO sneak_assistant_sites(site_id,source_url,next_index_at) VALUES (?,?,?)
            ON CONFLICT(site_id) DO UPDATE SET
                last_indexed_at=CASE WHEN source_url=excluded.source_url THEN last_indexed_at END,
                active_generation=CASE WHEN source_url=excluded.source_url THEN active_generation END,
                indexed_pages=CASE WHEN source_url=excluded.source_url THEN indexed_pages ELSE 0 END,
                source_url=excluded.source_url,next_index_at=excluded.next_index_at,error_count=0,crawl_limited=0
            WHERE lease_until < ? AND crawl_generation IS NULL
        `).bind(site.id,source,new Date().toISOString(),Date.now()).run();
        if (!result.meta?.changes) return json({error:'An index run is already in progress.'},409);
        return json({queued:true},202);
    }

    const rows = await db.prepare(`
        SELECT s.id,s.site_key,s.site_name,i.source_url,i.last_indexed_at,i.next_index_at,i.indexed_pages,
               i.crawl_generation,i.error_count,i.crawl_limited
        FROM sneak_sites s LEFT JOIN sneak_assistant_sites i ON i.site_id=s.id
        WHERE s.account_id=? AND s.status='active' ORDER BY s.site_name
    `).bind(accountId).all();
    const sites = await Promise.all(rows.results.map(async row => {
        const domains = await verifiedHosts(db,row.id);
        const stale = row.last_indexed_at && Date.now() - Date.parse(row.last_indexed_at) > 30 * 86400000;
        const source = sourceOrigin(row.source_url,domains,{allowHttp:true});
        const url = source ? new URL('/assistant/' + encodeURIComponent(row.site_key),env.SNEAK_ASSISTANT_URL).href : null;
        const script = new URL('/widget.js',env.SNEAK_ASSISTANT_URL).href;
        return {
            id:row.id,name:row.site_name,domains,source,stale:Boolean(stale),url,
            indexedAt:row.last_indexed_at,nextRun:row.next_index_at,pages:row.indexed_pages || 0,
            inProgress:Boolean(row.crawl_generation),errors:row.error_count || 0,limited:Boolean(row.crawl_limited),
            snippet:url ? `<script src="${script}" data-site="${encodeURIComponent(row.site_key)}" defer></script>` : null
        };
    }));
    return json({sites,canEdit});
}
