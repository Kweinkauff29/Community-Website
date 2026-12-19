const reply = (data, status = 200) => Response.json(data, {
    status, headers: { 'Cache-Control': 'no-store' }
});

export async function sitePosts(request, env, member) {
    const site = await env.DB.prepare(`SELECT s.id, s.account_id FROM sneak_sites s
        JOIN sneak_accounts a ON a.id=s.account_id
        WHERE s.site_key=? AND s.status='active' AND a.status='active'`)
        .bind(env.SNEAK_PUBLISH_SITE).first();
    if (!site) return reply({error:'Publication unavailable'}, 404);
    if (!member && request.method === 'GET') {
        const {results} = await env.DB.prepare(`SELECT id, published FROM sneak_site_posts
            WHERE site_id=? AND published IS NOT NULL ORDER BY json_extract(published,'$.date') DESC, updated_at DESC`)
            .bind(site.id).all();
        const response = reply(results.map(row => ({id:row.id, ...JSON.parse(row.published)})));
        response.headers.set('Access-Control-Allow-Origin','*');
        return response;
    }
    if (member?.account_id !== site.account_id || !['publisher','admin','owner'].includes(member.member_role)) {
        return reply({error:'This account cannot publish here.'}, 403);
    }
    if (request.method === 'GET') {
        const {results} = await env.DB.prepare(`SELECT id, revision, draft,
            CASE WHEN published IS NULL THEN 'Draft' WHEN published=draft THEN 'Published'
            ELSE 'Unpublished changes' END AS status FROM sneak_site_posts
            WHERE site_id=? ORDER BY updated_at DESC`).bind(site.id).all();
        return reply(results.map(({draft,...row}) => ({...row,...JSON.parse(draft)})));
    }
    if (request.method !== 'PUT') return reply({error:'Method not allowed'},405);
    const input = await request.json().catch(() => null);
    if (!input || !['draft','publish','unpublish'].includes(input.action) ||
        !['blog','newsletter'].includes(input.kind) ||
        typeof input.id !== 'string' || !/^[a-f0-9-]{36}$/.test(input.id) ||
        !Number.isSafeInteger(input.revision) || input.revision < 0 ||
        typeof input.title !== 'string' || !input.title.trim() || input.title.length > 160 ||
        typeof input.body !== 'string' || input.body.length > 30000 ||
        (input.action === 'publish' && !input.body.trim()) ||
        typeof input.date !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(input.date) ||
        !Number.isFinite(Date.parse(input.date)) || new Date(input.date).toISOString().slice(0,10) !== input.date) {
        return reply({error:'Check the title, date and article text.'},400);
    }
    const {id, revision, action, kind, date} = input;
    const draft = JSON.stringify({kind,date,title:input.title.trim(),body:input.body.trim()});
    const updated = new Date().toISOString();
    const published = action === 'publish' ? draft : null;
    const result = revision === 0
        ? await env.DB.prepare(`INSERT INTO sneak_site_posts(site_id,id,revision,draft,published,updated_at)
            VALUES(?,?,1,?,?,?) ON CONFLICT(site_id,id) DO NOTHING`)
            .bind(site.id,id,draft,published,updated).run()
        : await env.DB.prepare(`UPDATE sneak_site_posts SET revision=revision+1, draft=?,
            published=CASE WHEN ?='draft' THEN published ELSE ? END, updated_at=?
            WHERE site_id=? AND id=? AND revision=?`)
            .bind(draft,action,published,updated,site.id,id,revision).run();
    if (!result.meta.changes) return reply({error:'This post changed elsewhere. Copy your text and reload.'},409);
    return reply({revision:revision+1});
}
