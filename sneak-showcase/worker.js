import idx from '../SneakIDXWorker.js';
import * as essential from '../sneak-sites/templates/essential.js';
import * as coastal from '../sneak-sites/templates/coastal.js';
import * as brokerage from '../sneak-sites/templates/brokerage.js';
import { pageFor, siteKey } from './pages.js';

const templates = { essential, coastal, brokerage };
const templateSections = { '/': 'Home', '/search': 'Search', '/open-houses': 'OpenHouses', '/about': 'About', '/contact': 'Contact' };
const html = body => new Response(body, { headers: { 'Content-Type': 'text/html; charset=utf-8', 'X-Content-Type-Options': 'nosniff' } });
const demoSuccess = () => Response.json({
    success: true, demo: true, message: 'Demo complete. No inquiry was sent.'
}, { headers: { 'Cache-Control': 'no-store' } });

function sampleNotice(text) {
    return `<div style="padding:9px 16px;background:#153d37;color:#fff;text-align:center;font:14px/1.5 system-ui"><a style="color:inherit" href="/product">Back to the IDX walkthrough</a> · ${text}</div>`;
}

async function renderTemplate(url, env, template, section) {
    const format = template[0].toUpperCase() + template.slice(1);
    const render = templates[template]['render' + format + templateSections[section]];
    if (!render) return new Response('Template page not found.', { status: 404 });

    const basePath = '/templates/' + template;
    if (section === '/search' && url.searchParams.has('key')) {
        url.searchParams.set('ccor_listing', url.searchParams.get('key'));
        url.searchParams.delete('key');
        return Response.redirect(url, 302);
    }
    const siteBundle = {
        site: { site_key: siteKey },
        branding: { display_name: 'Sable & Tide Realty', brokerage: 'Demo brokerage' },
        websiteConfig: {
            template_key: template, site_title: 'Sable & Tide Realty', seo_description: 'A fictional CCOR IDX website template preview.',
            tagline: 'Real estate along Florida’s Gulf Coast',
            hero_image_url: { essential: '/showcase/juniper.webp', coastal: '/showcase/coast.webp', brokerage: '/showcase/copper.webp' }[template],
            hero_heading: { essential: 'Find a home that fits.', coastal: 'Life along the Gulf.', brokerage: 'Real estate across Southwest Florida.' }[template],
            hero_subheading: 'Explore homes in Bonita Springs, Estero, and Naples with Sable & Tide Realty.',
            about_image_url: '/showcase/copper.webp', about_body: 'Meet Avery Lane, a fictional Southwest Florida agent. This page previews how your own bio and service area would appear.',
            contact_cta_text: 'Try a sample inquiry. It is simulated and will not be delivered or saved.',
            footer_text: 'Sample site. Listings and brokerage details are fictional.',
            featured_areas: [
                { name: 'Bonita Springs', description: 'Explore homes near the Gulf and Estero Bay.', image_url: '/showcase/coast.webp' },
                { name: 'Naples', description: 'Browse residences in and around Naples.', image_url: '/showcase/sandpiper.webp' },
                { name: 'Estero', description: 'Find homes and explore neighborhoods in Estero.', image_url: '/showcase/indigo.webp' }
            ]
        }
    };
    const featured = section === '/' ? await env.DB.prepare(
        "SELECT *, PrimaryPhoto AS MediaURL FROM sneak_listings WHERE ListAgentMlsId='SHOWCASE-AGENT' ORDER BY ListingKey"
    ).all() : { results: [] };
    const events = ['/', '/open-houses'].includes(section) ? await env.DB.prepare(
        'SELECT l.*, l.PrimaryPhoto AS MediaURL, o.OpenHouseDate FROM sneak_open_houses o JOIN sneak_listings l USING (ListingKey) WHERE o.OpenHouseDate >= date(\'now\') ORDER BY o.OpenHouseDate'
    ).all() : { results: [] };

    const result = render({ siteBundle, featuredListings: featured.results, openHouses: events.results, basePath, servingOrigin: url.origin });
    return html(result
        .replace(/<body(?:\s[^>]*)?>/i, tag => tag + sampleNotice(format + ' template preview. All listings are fictional.'))
        .replace(/<meta name="robots" content="index, follow"\s*\/?>/i, '<meta name="robots" content="noindex">'));
}

export default {
    async fetch(req, env, ctx) {
        const url = new URL(req.url);
        const path = url.pathname.replace(/\/$/, '') || '/';
        // The public showroom has no production bindings and never accepts visitor leads.
        if (req.method === 'POST') {
            if (req.headers.get('Origin') !== url.origin) return new Response(null, { status: 403 });
            if (path === '/idx/v1/lead' || /^\/templates\/(essential|coastal|brokerage)\/api\/contact$/.test(path) ||
                path === '/property/' + siteKey + '/18-juniper-quay/inquiry') return demoSuccess();
            if (/^\/property\/sable-tide-demo\/18-juniper-quay\/(view|share)$/.test(path)) {
                return new Response(null, { status: 204 });
            }
            return new Response(null, { status: 405 });
        }

        if (req.method === 'GET' || req.method === 'HEAD') {
            const page = pageFor(path);
            if (page) return html(req.method === 'HEAD' ? null : page);
            const template = path.match(/^\/templates\/(essential|coastal|brokerage)(\/.*)?$/);
            if (template) return renderTemplate(url, env, template[1], template[2] || '/');
        }

        const response = await idx.fetch(req, env, ctx);
        if (req.method !== 'GET' || !response.ok || !response.headers.get('Content-Type')?.includes('text/html')) return response;
        if (path === '/capture') {
            return new Response((await response.text()).replace('Thank you. Your request has been sent to the real estate team.',
                'Demo complete. A live widget sends this inquiry to the real estate team.'), { headers: response.headers });
        }
        if (path.startsWith('/property/')) {
            const body = (await response.text()).replace(/<body(?:\s[^>]*)?>/i, value => value + sampleNotice('Fictional property. Inquiry delivery is simulated.'))
                .replace('Thanks. Your inquiry was sent.', 'Demo complete. No inquiry was sent.');
            return new Response(body, { headers: response.headers });
        }
        return response;
    },
    async scheduled(_event, env) {
        await env.DB.prepare(`UPDATE sneak_open_houses SET
            OpenHouseDate=date('now',CASE id WHEN 'showcase-open-1' THEN 'weekday 6' ELSE 'weekday 0' END),
            OpenHouseStartTime=date('now',CASE id WHEN 'showcase-open-1' THEN 'weekday 6' ELSE 'weekday 0' END) || 'T17:00:00Z',
            OpenHouseEndTime=date('now',CASE id WHEN 'showcase-open-1' THEN 'weekday 6' ELSE 'weekday 0' END) || 'T20:00:00Z'
            WHERE id IN ('showcase-open-1','showcase-open-2')`).run();
    }
};
