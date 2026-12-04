import { isAccountEntitled } from '../sneak-shared/entitlement.js';

export function exactHost(value) {
    const hostname = String(value || '').toLowerCase();
    if (!/^(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z]{2,63}$/.test(hostname)) return null;
    if (/\.(?:local|localhost|internal|test|invalid|workers\.dev)$/.test(hostname)) return null;
    return hostname;
}

export async function verifiedHosts(db, siteId) {
    const rows = await db.prepare(`
        SELECT domain FROM sneak_domains
        WHERE site_id = ? AND status = 'active' AND verified = 1
        ORDER BY created_at DESC, domain
    `).bind(siteId).all();
    return rows.results.map(row => exactHost(row.domain)).filter(Boolean);
}

export function sourceOrigin(candidate, domains, { allowHttp = false } = {}) {
    try {
        const url = new URL(candidate);
        if ((!allowHttp || url.protocol !== 'http:') && url.protocol !== 'https:') return null;
        if (url.port || url.username || url.password || !domains.includes(url.hostname)) return null;
        return url.origin;
    } catch {
        return null;
    }
}

export async function loadAssistantSite(db, siteKey) {
    const row = await db.prepare(`
        SELECT s.id, s.site_key, s.site_name, s.scope_type, s.scope_value, a.status AS account_status,
               b.display_name, b.phone, e.status AS entitlement_status,
               e.grace_until, e.expires_at, i.source_url, COALESCE(i.active_generation,i.crawl_generation) AS active_generation, i.last_indexed_at
        FROM sneak_sites s
        JOIN sneak_accounts a ON a.id = s.account_id
        JOIN sneak_assistant_sites i ON i.site_id = s.id
        LEFT JOIN sneak_branding b ON b.site_id = s.id
        LEFT JOIN sneak_account_entitlements e ON e.account_id = a.id
        WHERE s.site_key = ? AND s.status = 'active'
    `).bind(siteKey).first();
    if (!row || !isAccountEntitled(row.account_status, row.entitlement_status, row.grace_until, new Date(), row.expires_at)) return null;
    row.domains = await verifiedHosts(db, row.id);
    row.source_url = sourceOrigin(row.source_url, row.domains, { allowHttp: true });
    return row.source_url ? row : null;
}
