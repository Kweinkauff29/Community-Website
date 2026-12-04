import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { answerQuestion, listingIntent } from '../sneak-assistant/answers.js';
import { allowedByRobots, crawlUrl, discoverSites, readRobots } from '../sneak-assistant/crawl.js';
import worker from '../sneak-assistant/worker.js';
import { assistantManagement } from '../sneak-assistant/manage.js';
import { sourceOrigin } from '../sneak-assistant/site.js';

function fixture() {
    const sql = new DatabaseSync(':memory:');
    sql.exec('PRAGMA foreign_keys=ON');
    const migrations = new URL('../migrations/', import.meta.url);
    for (const name of readdirSync(migrations).sort()) {
        if (name.endsWith('.sql')) sql.exec(readFileSync(new URL(name,migrations),'utf8'));
    }
    for (const id of ['test-a','test-b']) {
        sql.prepare('INSERT INTO sneak_accounts(id,account_name) VALUES (?,?)').run(id,id);
        sql.prepare("INSERT INTO sneak_account_entitlements(account_id,status) VALUES (?,'active')").run(id);
        sql.prepare('INSERT INTO sneak_sites(id,account_id,site_key,site_name) VALUES (?,?,?,?)').run(id,id,id,id);
        sql.prepare('INSERT INTO sneak_domains(id,site_id,domain) VALUES (?,?,?)').run(id,id,id+'.example.com');
        sql.prepare('INSERT INTO sneak_assistant_sites(site_id,source_url,active_generation) VALUES (?,?,?)').run(id,'https://'+id+'.example.com','generation');
        sql.prepare('INSERT INTO sneak_assistant_pages(site_id,generation,url,title,body) VALUES (?,?,?,?,?)')
            .run(id,'generation','https://'+id+'.example.com/about','About the broker','The broker speaks German. Distinct content for '+id+'.');
    }
    const DB = { prepare(query) {
        let args = [];
        const request = {
            bind(...values) { args = values; return request; },
            first() { return sql.prepare(query).get(...args) ?? null; },
            all() { return {results:sql.prepare(query).all(...args)}; },
            run() { return {meta:sql.prepare(query).run(...args)}; }
        };
        return request;
    }};
    return {sql,DB};
}

test('only the verified exact website origin can be crawled, respecting robots directives', () => {
    const origin = 'https://owner.example.com';
    assert.equal(sourceOrigin(origin,['owner.example.com']),origin);
    for (const url of ['http://owner.example.com', 'https://attacker.example.com','https://owner.example.com:444','https://user@owner.example.com']) {
        assert.equal(sourceOrigin(url,['owner.example.com']),null);
    }
    assert.equal(crawlUrl('/community?a=b#anchor',origin,origin),origin+'/community');
    for (const url of ['//attacker.example.com/about','/api/hidden','/foo/%61ccount','/assets/private.pdf']) {
        assert.equal(crawlUrl(url,origin,origin),null);
    }
    const {rules} = readRobots('User-agent: *\nDisallow: /private\nAllow: /private/public$\nDisallow: /*.bak$\n');
    assert.equal(allowedByRobots(origin+'/private/public',rules),true);
    assert.equal(allowedByRobots(origin+'/private/public/another',rules),false);
    assert.equal(allowedByRobots(origin+'/home.bak',rules),false);
});

test('AI receives excerpts scoped to the requested tenant and current generation', async () => {
    const {sql,DB} = fixture();
    try {
        sql.prepare('INSERT INTO sneak_assistant_pages(site_id,generation,url,title,body) VALUES (?,?,?,?,?)')
            .run('test-a','older','https://test-a.example.com/previous','German biography','Old text should stay out.');
        const site = { id:'test-a',site_key:'test-a',site_name:'Broker A',source_url:'https://test-a.example.com',active_generation:'generation' };
        const result = await answerQuestion({
            DB,SNEAK_SERVING_URL:'https://idx.example.com',
            AI:{run(_model,{ messages }) {
                assert.match(messages[1].content,/test-a/);
                assert.doesNotMatch(messages[1].content,/test-b|Old text/);
                return {choices:[{message:{content:'The broker speaks German.'}}]};
            }}
        },site,'Does the broker speak German?');
        assert.equal(result.answer,'The broker speaks German.');
        assert.deepEqual(result.links.map(link => link.url),['https://test-a.example.com/about']);
    } finally { sql.close(); }
});

test('live listing recommendations honor budgets, tenant scope and address display without model calls', async () => {
    const {sql,DB} = fixture();
    try {
        const insert = sql.prepare(`INSERT INTO sneak_listings
            (ListingKey,City,UnparsedAddress,ListPrice,PropertyType,StandardStatus,ListAgentMlsId,InternetEntireListingDisplayYN,InternetAddressDisplayYN)
            VALUES (?, 'BONITA SPRINGS', '1 Private Road', ?, 'Residential', ?, ?, ?, ?)`);
        insert.run('matching',675000,'Active','owner',1,0);
        insert.run('over-budget',850000,'Active','owner',1,1);
        insert.run('closed',640000,'Closed','owner',1,1);
        insert.run('other-agent',625000,'Active','other',1,1);
        insert.run('excluded',615000,'Active','owner',0,1);
        const env = {DB,SNEAK_SERVING_URL:'https://idx.example.com',AI:{run(){assert.fail('No MLS to AI');}}};
        const site = {id:'test-a',site_key:'test-a',site_name:'Broker A',scope_type:'agent',scope_value:'owner'};
        const result = await answerQuestion(env,site,'Show me homes under $750k in Bonita Springs');
        assert.equal(result.links.length,2);
        assert.match(result.links[0].url,/ccor_listing=matching$/);
        assert.doesNotMatch(result.links[0].label,/Private Road/i);
        assert.match(result.links[1].url,/maxPrice=750000/);
        assert.equal(listingIntent('Find homes from $400k to $750k')?.min,400000);
        const login = await answerQuestion(env,site,'How do I sign in?');
        assert.match(login.links[0].url,/\/portal\/test-a\?signin=1$/);
    } finally { sql.close(); }
});

test('the public chat and management enforce origin, tenant and member role checks', async () => {
    const {sql,DB} = fixture();
    try {
        const origin = 'https://assistant.example.com';
        const env = {DB,SNEAK_ASSISTANT_URL:origin};
        const page = await worker.fetch(new Request(origin+'/assistant/test-a'),env);
        const csp = page.headers.get('Content-Security-Policy');
        assert.match(csp,/frame-ancestors https:\/\/test-a.example.com/);
        assert.doesNotMatch(csp,/test-b/);
        const chat = await worker.fetch(new Request(origin+'/assistant/test-a/chat',{method:'POST',headers:{Origin:'https://unverified.com'},body:'{}'}),env);
        assert.equal(chat.status,403);
        const endpoint = origin+'/assistant-settings';
        const post = siteId => new Request(endpoint,{method:'POST',headers:{Origin:origin},body:JSON.stringify({siteId,source:'https://test-b.example.com'})});
        assert.equal((await assistantManagement(post('test-b'),env,'test-a',true)).status,404);
        assert.equal((await assistantManagement(post('test-a'),env,'test-a',false)).status,403);
        const options = await (await assistantManagement(new Request(endpoint),env,'test-a',true)).json();
        assert.equal(options.sites.length,1);
        assert.match(options.sites[0].snippet,/data-site="test-a"/);
    } finally { sql.close(); }
});


test('onboarding queues verified new sites once and waits when the domain is unverified', async () => {
    const {sql,DB} = fixture();
    try {
        const makeSite = (id, joined, verified) => {
            sql.prepare('INSERT INTO sneak_accounts(id,account_name) VALUES (?,?)').run(id,id);
            sql.prepare("INSERT INTO sneak_account_entitlements(account_id,status) VALUES (?,'active')").run(id);
            sql.prepare('INSERT INTO sneak_sites(id,account_id,site_key,site_name,created_at) VALUES (?,?,?,?,?)').run(id,id,id,id,joined);
            sql.prepare('INSERT INTO sneak_domains(id,site_id,domain,verified) VALUES (?,?,?,?)').run(id,id,id+'.example.com',verified);
        };
        makeSite('new-buyer-site','2026-12-04T19:00:00Z',1);
        makeSite('pending-site','2026-12-04T19:00:00Z',0);
        makeSite('previous-site','2026-12-03T19:00:00Z',1);
        await discoverSites(DB,'2026-12-04T18:48:00Z');
        await discoverSites(DB,'2026-12-04T18:48:00Z');
        const rows = sql.prepare("SELECT site_id,source_url FROM sneak_assistant_sites WHERE site_id NOT LIKE 'test-%'").all();
        assert.deepEqual(rows.map(row => [row.site_id,row.source_url]), [['new-buyer-site','https://new-buyer-site.example.com']]);
        sql.exec("UPDATE sneak_domains SET verified=1 WHERE site_id='pending-site'");
        await discoverSites(DB,'2026-12-04T18:48:00Z');
        assert.equal(sql.prepare("SELECT COUNT(*) AS count FROM sneak_assistant_sites WHERE site_id='pending-site'").get().count,1);
    } finally { sql.close(); }
});
