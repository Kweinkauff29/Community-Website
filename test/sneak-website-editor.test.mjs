import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { websiteEditor } from '../sneak-member/website-editor.js';
import sitesWorker from '../sneak-sites/worker.js';

const tableDir = new URL('../migrations/', import.meta.url);
const endpoint = 'https://member.example/api/member/website/editor';
const owner = {account_id:'agency',member_role:'owner'};
const website = 'https://sites.example';

function fixture() {
    const sqlite = new DatabaseSync(':memory:');
    for (const file of readdirSync(tableDir).filter(name=>name.endsWith('.sql')).sort()) {
        sqlite.exec(readFileSync(new URL(file,tableDir),'utf8'));
    }
    sqlite.exec(`
      INSERT INTO sneak_accounts(id,account_name,status) VALUES ('agency','Sample Realty','active'),('other','Other','active');
      INSERT INTO sneak_account_entitlements(account_id,status) VALUES ('agency','active');
      INSERT INTO sneak_sites(id,account_id,site_key,site_name,status,scope_type,scope_value)
        VALUES ('site-1','agency','sample-site','Sample Realty','active','agent','AGENT-A'),
               ('site-2','agency','sample-other','Second Website','active','agent','AGENT-B'),
               ('outside','other','outside','Outside','active','market',NULL);
      INSERT INTO sneak_website_configs(site_id,enabled,template_key,hero_heading) VALUES ('site-1',1,'essential','Current headline');
      INSERT INTO sneak_branding(site_id,display_name,primary_color,config_json) VALUES ('site-1','Current branding','#abcdef','{}');
      INSERT INTO sneak_listings(ListingKey,ListingId,City,UnparsedAddress,StandardStatus,ListAgentMlsId,InternetEntireListingDisplayYN,InternetAddressDisplayYN,ModificationTimestamp)
        VALUES ('own-one','MLS111','Estero','101 Sample Way','Active','AGENT-A',1,1,'2026-12-01'),
               ('own-two','MLS222','Naples','102 Sample Way','Active','AGENT-A',1,1,'2026-12-02'),
               ('hidden','MLS333','Estero','103 Hidden Way','Active','AGENT-A',0,0,'2026-12-03'),
               ('foreign','MLS444','Estero','104 Other Way','Active','AGENT-B',1,1,'2026-12-04');
    `);
    const objects=new Map();
    const db = {
        prepare(sql) {
            const statement=sqlite.prepare(sql);
            let values=[];
            return {
                bind(...args) { values=args;return this; },
                async all() { return {results:statement.all(...values)}; },
                async first() { return statement.get(...values) || null; },
                async run() { return {meta:statement.run(...values)}; }
            };
        },
        async batch(commands) {
            sqlite.exec('BEGIN');
            try {
                const results=[];
                for (const command of commands) results.push(await command.run());
                sqlite.exec('COMMIT');
                return results;
            } catch(error) { sqlite.exec('ROLLBACK'); throw error; }
        }
    };
    return {
        DB:db, SNEAK_ENV:'production', SNEAK_SITES_URL:website, SNEAK_WEBSITE_PREVIEW_SECRET:'test-website-preview-secret',
        WEBSITE_MEDIA:{
            async put(key,bytes,metadata) { objects.set(key,{bytes,metadata}); },
            async get(key) {
                const asset=objects.get(key);
                return asset && {body:asset.bytes,httpEtag:'"test"',writeHttpMetadata(headers){headers.set('Content-Type',asset.metadata.httpMetadata.contentType);}};
            }
        }
    };
}

const save = (data, site = 'site-1') => new Request(endpoint + '?site=' + site,{method:'PUT',body:JSON.stringify(data)});

test('member choices, hosting state, branding, gallery and section order survive a save and signed preview', async () => {
    const env=fixture();
    const customization={
        featuredListings:['own-one','own-two'],
        sections:[{id:'team',visible:true},{id:'listings',visible:true},{id:'communities',visible:false}],
        team:[{name:'Avery Agent',role:'Broker',bio:'Local real estate',photo:'https://photos.example/avery.webp'}],
        media:[{type:'photo',url:'https://photos.example/sunset.webp',caption:'Sunset'},
            {type:'video',url:'https://youtu.be/dQw4w9WgXcQ',caption:'Neighborhood video'}],
        highlights:[{title:'Relocation',body:'Explore local services',linkLabel:'Learn more',url:'https://example.com/relocation'}]
    };
    const put=await websiteEditor(save({website:{template_key:'coastal',about_body:'Updated biography',enabled:0},
        branding:{brokerage:'Updated Realty',logo_url:'https://photos.example/logo.webp'},customization}),env,owner);
    assert.equal(put.status,200);

    const loaded=await (await websiteEditor(new Request(endpoint+'?site=site-1'),env,owner)).json();
    assert.equal(loaded.website.enabled,1);
    assert.equal(loaded.website.hero_heading,'Current headline');
    assert.equal(loaded.branding.primary_color,'#abcdef');
    assert.equal(loaded.branding.brokerage,'Updated Realty');
    assert.deepEqual(loaded.featured.map(row=>row.ListingKey),['own-one','own-two']);
    const preview=await (await websiteEditor(new Request(endpoint+'/preview?site=site-1'),env,owner)).json();
    const rendered=await sitesWorker.fetch(new Request(preview.previewUrl),env,{});
    assert.equal(rendered.status,200);
    const html=await rendered.text();
    for (const text of ['Updated biography','Updated Realty','Avery Agent','Relocation','youtube-nocookie.com/embed/dQw4w9WgXcQ','Sunset']) assert.ok(html.includes(text),text);
    assert.ok(html.indexOf('Avery Agent') < html.indexOf('101 Sample Way'));
    assert.ok(html.indexOf('101 Sample Way') < html.indexOf('102 Sample Way'));
    assert.doesNotMatch(html, /id="communities"/);
});

test('protects cross-account settings and listing visibility', async () => {
    const env=fixture();
    assert.equal((await websiteEditor(save({website:{about_body:'Outside'}},'outside'),env,owner)).status,404);
    assert.equal((await websiteEditor(save({website:{about_body:'Viewer'}},'site-1'),env,{...owner,member_role:'viewer'})).status,403);
    for (const key of ['hidden','foreign']) {
        assert.equal((await websiteEditor(save({customization:{featuredListings:[key]}}),env,owner)).status,400);
    }
    const data=await (await websiteEditor(new Request(endpoint+'/listings?site=site-1&q=Estero'),env,owner)).json();
    assert.deepEqual(data.listings.map(row=>row.ListingKey),['own-one']);
    assert.equal((await websiteEditor(save({customization:{media:[{type:'video',url:'https://example.com/arbitrary.html'}]}}),env,owner)).status,400);
});

test('uploads only supported images and serves the resulting public asset', async () => {
    const env=fixture();
    const asset = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aSBsAAAAASUVORK5CYII=','base64');
    const upload = body => new Request(endpoint+'/media?site=site-1',{method:'POST',headers:{'Content-Type':'image/png'},body});
    assert.equal((await websiteEditor(upload('not a PNG'),env,owner)).status,415);
    const result=await websiteEditor(upload(asset),env,owner);
    assert.equal(result.status,201);
    const {url}=await result.json();
    const served=await sitesWorker.fetch(new Request(url),env,{});
    assert.equal(served.headers.get('Content-Type'),'image/png');
    assert.deepEqual(Buffer.from(await served.arrayBuffer()),asset);
});
