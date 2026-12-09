import { mkdir } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { renderMemberUI } from '../sneak-member/ui.js';
import { renderAdminHtml } from '../sneak-admin/ui.js';
import { generateEmbedSnippets } from '../sneak-admin/embed-generator.js';

const { chromium } = createRequire(import.meta.url)('playwright');
const output = fileURLToPath(new URL('./public/showcase/screens/', import.meta.url));
await mkdir(output, { recursive: true });
const memberData = {
    account: { account_name: 'Sable & Tide Realty · Sample account', plan: 'pro' },
    billing: { entitlement_status: 'active' },
    site: { site_key: 'sable-tide-demo', scope_type: 'agent', scope_value: 'SHOWCASE-AGENT' },
    inventory: { activeListings: 5 }, clientsCount: 28, activeClients7dCount: 9,
    savedHomesCount: 41, savedSearchesCount: 12, leadsCount: 7,
    domains: [{ id: 'domain', domain: 'sableandtide.example', verified: 1, status: 'active' }],
    embed: generateEmbedSnippets('sable-tide-demo', ['sableandtide.example'], {}, { SNEAK_ENV: 'production' })
};
const daily = Array.from({ length: 30 }, (_, index) => ({
    page_id: 'juniper', day: new Date(Date.now() - (29 - index) * 86400000).toISOString().slice(0, 10),
    views: [2,5,3,8,6,12,9,16,12,20][index % 10] + Math.floor(index / 4), shares: index % 3
}));
const fixture = {
    '/api/member/overview': memberData,
    '/api/member/listing-pages': {
        sites: [{ id:'sample', name:'Sable & Tide Realty' }], siteId:'sample', writable:true, days:30, daily,
        listings: [{ ListingKey:'SC101', ListingId:'SC101', UnparsedAddress:'18 Juniper Quay', City:'Bonita Springs' }],
        pages: [{ id:'juniper', address:'18 Juniper Quay', slug:'18-juniper-quay', eligible:true, published:true, url:'https://sableandtide.example/property/18-juniper-quay' }],
        inquiries: [{ page_id:'juniper', day:daily.at(-1).day, count:3 }]
    },
    '/api/member/contacts': {
        contacts: [
            {id:'c1',site_id:'sample',site_name:'Sable & Tide Realty',name:'Casey Sample',email:'casey@example.test',inquiry_count:2,last_activity_at:daily.at(-1).day},
            {id:'c2',site_id:'sample',site_name:'Sable & Tide Realty',name:'Jordan Sample',email:'jordan@example.test',inquiry_count:1,last_activity_at:daily.at(-2).day}
        ],
        total:2,page:1,totalPages:1,recipients:['agent@example.test'],deliveries:[],
        settings:[{site_id:'sample',site_name:'Sable & Tide Realty',signup_notifications:1,inquiry_notifications:1,weekly_digest:1,digest_day:5,digest_hour:17,timezone:'America/New_York',popup_mode:'optional',popup_after_views:3}]
    },
    '/api/admin/dashboard': {
        accounts:{total:6,active:5,suspended:1},
        sites:{total:8,agentSites:6,officeSites:1,marketSites:1},
        inventory:{activeListings:5,futureOpenHouses:2},authorizedDomains:8,
        recentAudit:[{action:'updated',entity_type:'site',entity_id:'sample',summary:'Sample account branding updated',created_at:daily.at(-1).day}]
    }
};

const browser = await chromium.launch();
const context = await browser.newContext({ viewport:{ width:1440,height:1000 }, deviceScaleFactor:1 });
try {
    const page = await context.newPage();
    await page.route('https://portal-preview.example/**', route => {
        const path = new URL(route.request().url()).pathname;
        if (path === '/member') return route.fulfill({contentType:'text/html',body:renderMemberUI()});
        if (path === '/admin') return route.fulfill({contentType:'text/html',body:renderAdminHtml({ SNEAK_ENV:'production' })});
        if (fixture[path]) return route.fulfill({json:fixture[path]});
        return route.fulfill({status:404,json:{error:'Unavailable in screenshot preview'}});
    });
    async function capture(name) {
        await page.evaluate(() => document.fonts.ready);
        const jpg = output + name + '.jpg';
        await page.screenshot({ path:jpg, type:'jpeg', quality:92, animations:'disabled' });
        const converted = spawnSync('python3', ['-c','from PIL import Image; import sys; Image.open(sys.argv[1]).save(sys.argv[2], quality=86, method=5)',jpg,output + name + '.webp']);
        if (converted.status !== 0) throw new Error('WebP screenshot conversion failed');
        const { unlink } = await import('node:fs/promises');
        await unlink(jpg);
    }
    await page.goto('https://portal-preview.example/member');
    await page.getByRole('heading', { name:'Your IDX workspace' }).waitFor();
    await page.addStyleTag({ content: '[data-tab=assistant] { display: none; }' });
    await capture('workspace');
    await page.locator('[data-tab="listing-pages"]').click();
    await page.getByText('Daily views', { exact:true }).waitFor();
    await capture('analytics');
    await page.locator('[data-tab="contacts"]').click();
    await page.getByRole('cell', { name:/Casey Sample/ }).waitFor();
    await capture('contacts');
    await page.getByText('Website setup & billing', { exact:true }).click();
    await page.locator('[data-tab="embed"]').click();
    await page.getByText('Generated HTML Embed Snippet', { exact:true }).waitFor();
    await capture('embeds');
    await page.goto('https://portal-preview.example/admin');
    await page.getByRole('heading', { name:'IDX administration' }).waitFor();
    await capture('admin');
} finally {
    await browser.close();
}
