import { exactHost, sourceOrigin, verifiedHosts } from './site.js';

const pageLimit = 600;
const ttl = 30 * 86400 * 1000;
const safetyPath = /(?:^|\/)(?:wp-admin|wp-json|wp-login(?:\.php)?|admin|account|login|sign-in|cart|checkout|api|idx|property|unsubscribe)(?:\/|$)/i;

export function crawlUrl(value, base, origin) {
    try {
        const url = new URL(value, base);
        if (url.origin !== origin || url.username || url.password || safetyPath.test(decodeURIComponent(url.pathname))) return null;
        if (/\.(?!(?:html?|php|xml)$)[a-z0-9]{2,6}$/i.test(url.pathname)) return null;
        url.search = '';
        url.hash = '';
        return url.href;
    } catch {
        return null;
    }
}

export function readRobots(text) {
    const groups = [];
    const sitemaps = [];
    let group;
    for (const line of text.split(/\r?\n/)) {
        const match = line.split('#', 1)[0].match(/^\s*([a-z-]+)\s*:\s*(.*?)\s*$/i);
        if (!match) continue;
        const [, nameRaw, value] = match;
        const name = nameRaw.toLowerCase();
        if (name === 'sitemap' && value) sitemaps.push(value);
        if (name === 'user-agent') {
            if (!group || group.hasDirectives) {
                group = { agents: [], rules: [] };
                groups.push(group);
            }
            group.agents.push(value.toLowerCase());
        } else if (group && name !== 'sitemap') {
            group.hasDirectives = true;
            if ((name === 'allow' || name === 'disallow') && value.startsWith('/') && value.length < 400) {
                group.rules.push({ allow: name === 'allow', value });
            }
        }
    }
    const specific = groups.filter(g => g.agents.includes('ccor-idx-assistant'));
    const rules = (specific.length ? specific : groups.filter(g => g.agents.includes('*'))).flatMap(g => g.rules);
    return { rules, sitemaps };
}

export function allowedByRobots(url, rules) {
    const path = new URL(url).pathname;
    let best;
    for (const rule of rules) {
        const pattern = rule.value.split('*').map(part => part.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('.*');
        const regex = new RegExp('^' + (rule.value.endsWith('$') ? pattern.slice(0, -2) + '$' : pattern));
        if (regex.test(path) && (!best || best.value.length < rule.value.length ||
            (best.value.length === rule.value.length && rule.allow))) best = rule;
    }
    return best?.allow ?? true;
}

async function readInput(url, origin, fetcher) {
    let location = url;
    for (let hop = 0; hop < 3; hop++) {
        const response = await fetcher(location, {
            redirect: 'manual', signal: AbortSignal.timeout(7000),
            headers: { 'User-Agent': 'CCOR-IDX-Assistant/1.0', Accept: 'text/html, text/plain, application/xml, text/xml' }
        });
        if ([301, 302, 303, 307, 308].includes(response.status)) {
            await response.body?.cancel();
            location = crawlUrl(response.headers.get('Location') || '', location, origin);
            if (!location) return null;
            continue;
        }
        if ([408, 429].includes(response.status) || response.status >= 500) throw Error('Website temporarily unavailable');
        const type = response.headers.get('Content-Type') || '';
        if (!response.ok || !/(?:html|xml|text\/plain)/i.test(type) || !response.body) {
            await response.body?.cancel();
            return null;
        }
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let text = '', length = 0;
        while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            length += value.byteLength;
            if (length > 1800000) {
                await reader.cancel();
                return null;
            }
            text += decoder.decode(value, { stream: true });
        }
        return { url: location, type, text: text + decoder.decode(), noindex: /\bnoindex\b/i.test(response.headers.get('X-Robots-Tag') || '') };
    }
    return null;
}

const flatten = value => value.replace(/\s+/g, ' ').trim();

async function readPage(input, origin) {
    const links = new Set();
    const add = href => {
        const target = crawlUrl(href, input.url, origin);
        if (target && links.size < pageLimit) links.add(target);
    };
    if (/xml/i.test(input.type) || /^\s*<\?xml/.test(input.text)) {
        for (const item of input.text.matchAll(/<loc>\s*([^<]+?)\s*<\/loc>/gi)) add(item[1].replaceAll('&amp;', '&'));
        return { links: [...links] };
    }
    if (!/html/i.test(input.type)) return { links: [] };
    let title = '', description = '', main = '', body = '', isMain = false, noindex = input.noindex;
    const rewriter = new HTMLRewriter()
        .on('script, style, header, footer, nav, aside, noscript, template, [hidden]', { element(el) { el.remove(); } })
        .on('meta[name="robots"], meta[name="CCOR-IDX-Assistant"]', {
            element(el) { if (/\bnoindex\b/i.test(el.getAttribute('content') || '')) noindex = true; }
        })
        .on('meta[name="description"]', { element(el) { description = el.getAttribute('content') || ''; } })
        .on('title', { text(part) { title += part.text; } })
        .on('a[href]', { element(el) { add(el.getAttribute('href')); } })
        .on('main', { element() { isMain = true; }, text(part) { if (main.length < 20000) main += part.text; } })
        .on('body', { text(part) { if (body.length < 20000) body += part.text; } });
    await rewriter.transform(new Response(input.text, {headers:{'Content-Type':'text/html; charset=utf-8'}})).text();
    const pageText = flatten(isMain ? main : body);
    // Listing-search shells often publish their searchable description in metadata.
    const content = (pageText.length < 100 ? flatten(description + ' ' + pageText) : pageText).slice(0, 14000);
    return {
        links: [...links],
        page: !noindex && content.length >= 70 ? { url: input.url, title: flatten(title).slice(0, 220) || new URL(input.url).pathname, body: content } : null
    };
}

export async function discoverSites(db, onboardedAfter) {
    if (!onboardedAfter) return;
    const pending = await db.prepare(`
        SELECT DISTINCT s.id
        FROM sneak_sites s
        JOIN sneak_accounts a ON a.id = s.account_id
        JOIN sneak_account_entitlements e ON e.account_id = a.id
        JOIN sneak_domains d ON d.site_id = s.id
        WHERE s.status = 'active' AND a.status = 'active' AND e.status = 'active'
          AND (e.expires_at IS NULL OR julianday(e.expires_at) >= julianday('now'))
          AND julianday(s.created_at) >= julianday(?)
          AND d.verified = 1 AND d.status = 'active'
          AND d.domain LIKE '%.%' AND d.domain NOT LIKE '%.workers.dev'
          AND d.domain NOT LIKE '*%'
          AND NOT EXISTS (SELECT 1 FROM sneak_assistant_sites i WHERE i.site_id = s.id)
        LIMIT 10
    `).bind(onboardedAfter).all();
    for (const { id } of pending.results) {
        const domain = (await verifiedHosts(db, id)).sort((a,b) => Number(a.startsWith('www.')) - Number(b.startsWith('www.')))[0];
        if (domain && exactHost(domain)) await db.prepare('INSERT OR IGNORE INTO sneak_assistant_sites(site_id, source_url) VALUES (?,?)').bind(id, 'https://' + domain).run();
    }
}

export async function crawlStep(db, siteId, { fetcher = fetch, width = 10, now = new Date() } = {}) {
    const nowIso = now.toISOString();
    const locked = await db.prepare(`
        UPDATE sneak_assistant_sites SET lease_until = ?
        WHERE site_id = ? AND lease_until < ? AND (crawl_generation IS NOT NULL OR next_index_at <= ?)
        RETURNING *
    `).bind(now.getTime() + 110000, siteId, now.getTime(), nowIso).first();
    if (!locked) return;
    const generation = locked.crawl_generation || crypto.randomUUID();
    const domains = await verifiedHosts(db, siteId);
    let origin = sourceOrigin(locked.source_url, domains, {allowHttp:true});
    try {
        if (!origin) throw Error('Verified website origin unavailable');
        if (!locked.crawl_generation && !locked.active_generation) {
            const probe = await fetcher(origin + '/', {redirect:'manual',signal:AbortSignal.timeout(7000)});
            const redirect = probe.headers.get('Location');
            await probe.body?.cancel();
            if (probe.status >= 300 && probe.status < 400 && redirect) {
                const destination = sourceOrigin(new URL(redirect,origin).href,domains);
                if (destination && destination !== origin) {
                    origin = destination;
                    await db.prepare('UPDATE sneak_assistant_sites SET source_url=? WHERE site_id=?').bind(origin,siteId).run();
                }
            }
        }
        const robotsInput = await readInput(origin + '/robots.txt', origin, fetcher);
        const robots = readRobots(robotsInput?.text || '');
        if (!locked.crawl_generation) {
            const seeds = new Set([origin + '/', origin + '/sitemap.xml', ...robots.sitemaps.map(s => crawlUrl(s, origin, origin)).filter(Boolean)]);
            await db.batch([
                db.prepare('UPDATE sneak_assistant_sites SET crawl_generation=?, error_count=0, crawl_limited=0 WHERE site_id=?').bind(generation, siteId),
                ...[...seeds].slice(0,12).map(url => db.prepare('INSERT OR IGNORE INTO sneak_assistant_queue(site_id,generation,url) VALUES (?,?,?)').bind(siteId,generation,url))
            ]);
        }
        const pending = await db.prepare(`
            SELECT url, attempts FROM sneak_assistant_queue WHERE site_id=? AND generation=? AND status='pending'
            ORDER BY attempts, CASE WHEN url LIKE '%.xml' THEN 0 ELSE 1 END, rowid LIMIT ?
        `).bind(siteId,generation,width).all();
        let errors = 0;
        const newLinks = new Set();
        for (let start = 0; start < pending.results.length; start += 4) {
            const pages = await Promise.all(pending.results.slice(start,start+4).map(async row => {
                try {
                    if (!allowedByRobots(row.url, robots.rules)) return { ...row };
                    const input = await readInput(row.url, origin, fetcher);
                    return input && allowedByRobots(input.url,robots.rules) ? { ...row, ...await readPage(input,origin) } : { ...row };
                } catch {
                    return { ...row, retry:true };
                }
            }));
            const statements = [];
            for (const row of pages) {
                const willRetry = row.retry && row.attempts < 2;
                if (row.retry && !willRetry) errors++;
                statements.push(db.prepare('UPDATE sneak_assistant_queue SET status=?, attempts=attempts+1 WHERE site_id=? AND generation=? AND url=?')
                    .bind(willRetry ? 'pending' : 'done',siteId,generation,row.url));
                if (row.page) statements.push(db.prepare(`
                    INSERT INTO sneak_assistant_pages(site_id,generation,url,title,body) VALUES (?,?,?,?,?)
                    ON CONFLICT(site_id,generation,url) DO UPDATE SET title=excluded.title,body=excluded.body
                `).bind(siteId,generation,row.page.url,row.page.title,row.page.body));
                row.links?.forEach(value => newLinks.add(value));
            }
            if (statements.length) await db.batch(statements);
        }
        const queued = await db.prepare('SELECT url FROM sneak_assistant_queue WHERE site_id=? AND generation=?').bind(siteId,generation).all();
        const known = new Set(queued.results.map(row => row.url));
        const remaining = Math.max(0,pageLimit-known.size);
        // Batch INSERTs to limit database round trips and keep the queue restartable.
        const candidates = [...newLinks].filter(value => !known.has(value) && allowedByRobots(value,robots.rules));
        for (let offset = 0; offset < Math.min(candidates.length,remaining); offset += 25) {
            const batch = candidates.slice(offset, Math.min(offset+25,remaining));
            await db.prepare(`INSERT OR IGNORE INTO sneak_assistant_queue(site_id,generation,url) VALUES ${batch.map(() => '(?,?,?)').join(',')}`)
                .bind(...batch.flatMap(url => [siteId,generation,url])).run();
        }
        await db.prepare('UPDATE sneak_assistant_sites SET error_count=error_count+?, crawl_limited=max(crawl_limited,?) WHERE site_id=?')
            .bind(errors,Number(candidates.length > remaining),siteId).run();
        const next = await db.prepare("SELECT 1 FROM sneak_assistant_queue WHERE site_id=? AND generation=? AND status='pending' LIMIT 1").bind(siteId,generation).first();
        if (!next) {
            const stats = await db.prepare('SELECT count(*) AS pages FROM sneak_assistant_pages WHERE site_id=? AND generation=?').bind(siteId,generation).first();
            const complete = await db.prepare('SELECT error_count FROM sneak_assistant_sites WHERE site_id=?').bind(siteId).first();
            // Do not replace a useful prior index with a failed or partial refresh.
            if (!stats.pages || (locked.active_generation && complete.error_count)) throw Error('Index incomplete');
            await db.batch([
                db.prepare(`UPDATE sneak_assistant_sites SET active_generation=?,crawl_generation=NULL,last_indexed_at=?,next_index_at=?,indexed_pages=? WHERE site_id=?`)
                    .bind(generation,nowIso,new Date(now.getTime()+ttl).toISOString(),stats.pages,siteId),
                db.prepare('DELETE FROM sneak_assistant_pages WHERE site_id=? AND generation<>?').bind(siteId,generation),
                db.prepare('DELETE FROM sneak_assistant_queue WHERE site_id=? AND generation=?').bind(siteId,generation)
            ]);
        }
    } catch {
        await db.batch([
            db.prepare('UPDATE sneak_assistant_sites SET crawl_generation=NULL, next_index_at=?, error_count=max(1,error_count) WHERE site_id=?')
                .bind(new Date(now.getTime()+3600000).toISOString(),siteId),
            db.prepare('DELETE FROM sneak_assistant_queue WHERE site_id=? AND generation=?').bind(siteId,generation),
            db.prepare('DELETE FROM sneak_assistant_pages WHERE site_id=? AND generation=?').bind(siteId,generation)
        ]);
    } finally {
        await db.prepare('UPDATE sneak_assistant_sites SET lease_until=0 WHERE site_id=?').bind(siteId).run();
    }
}
