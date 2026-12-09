import { templateStyles } from './styles.js';
import { videoSource, websiteSectionsFor } from '../../sneak-shared/website-customization.js';

const profiles = {
    essential: { title: 'Find a home', listings: 'Featured Properties', areas: 'Search by community', about: 'Your local real estate guide', primary: '#153a36', accent: '#286556' },
    coastal: { title: 'Explore properties', listings: 'Selected Coastal Residences', areas: 'Find your stretch of coast', about: 'Local knowledge, from shore to neighborhood', primary: '#17343e', accent: '#466d6f' },
    brokerage: { title: 'Property search', listings: 'Brokerage Exclusive & Office Listings', areas: 'Markets we serve', about: 'Meet the brokerage', primary: '#17293f', accent: '#3d5978' }
};
const esc = value => String(value ?? '').replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;').replaceAll("'", '&#39;');
const hex = (value, fallback) => /^#[\da-f]{6}$/i.test(value || '') ? value : fallback;
const paths = [['/search', 'Search'], ['/open-houses', 'Open houses'], ['/about', 'About'], ['/contact', 'Contact']];
const money = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 0 });
const number = new Intl.NumberFormat('en-US');

function imageUrl(value) {
    return typeof value === 'string' && /^\/(?![\/\\])|^https:\/\//i.test(value) ? value : '';
}

function image(src, alt = '', options = 'loading="lazy"') {
    const url = imageUrl(src);
    return url ? `<img src="${esc(url)}" alt="${esc(alt)}" ${options}>` : '';
}

function link(base, path, label, className = '') {
    return `<a href="${esc(base + path)}"${className ? ` class="${className}"` : ''}>${esc(label)}</a>`;
}

function layout(kind, page, { siteBundle, basePath = '', previewToken }, content) {
    const { branding, websiteConfig: config, resolvedDomain } = siteBundle;
    const profile = profiles[kind];
    const name = branding.display_name || config.site_title;
    const title = page === '/' ? config.seo_title || config.site_title : `${({ '/search': profile.title, '/open-houses': 'Open houses', '/contact': 'Contact', '/about': 'About' })[page]} | ${config.site_title}`;
    const canonical = !previewToken && resolvedDomain ? `<link rel="canonical" href="https://${esc(resolvedDomain)}${page}">` : '';
    const phone = /^\+?[\d ().-]{7,30}$/.test(branding.phone || '') ? link('', 'tel:' + branding.phone.replace(/[^\d+]/g, ''), branding.phone) : '';
    const email = /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(branding.email || '') ? link('', 'mailto:' + branding.email, branding.email) : '';
    const nav = paths.map(([path, label]) => `<a href="${esc(basePath + path)}"${page === path ? ' aria-current="page"' : ''}>${label}</a>`).join('');
    const logo = image(branding.logo_url, '', 'width="42" height="42"');
    const mark = logo || `<span class="brand-mark" aria-hidden="true">${esc(name.trim().split(/\s+/).filter(word => /\p{L}/u.test(word)).slice(0, 2).map(word => word[0]).join(''))}</span>`;
    const firm = branding.brokerage && branding.brokerage !== name ? branding.brokerage : '';
    return `<!doctype html><html lang="en"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>${esc(title)}</title><meta name="description" content="${esc(config.seo_description)}">
<meta name="robots" content="${previewToken ? 'noindex, nofollow' : 'index, follow'}" />${canonical}
<meta property="og:title" content="${esc(title)}"><meta property="og:description" content="${esc(config.seo_description)}">
<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=Instrument+Serif:ital@0;1&family=Manrope:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<style>:root{--brand:${hex(branding.primary_color, profile.primary)};--accent:${hex(branding.secondary_color, profile.accent)}}${templateStyles}</style>
</head><body class="theme-${kind}"><a class="skip" href="#main">Skip to content</a>
${previewToken ? '<div class="preview-banner">PREVIEW MODE · Hosted website preview</div>' : ''}
<header class="site-header"><div class="wrap mast"><a class="brand" href="${esc(basePath + '/')}"${page === '/' ? ' aria-current="page"' : ''}>${mark}<span><strong>${esc(name)}</strong>${firm ? `<small>${esc(firm)}</small>` : ''}</span></a>
<nav aria-label="Main navigation">${nav}</nav>${link(basePath, '/search', 'Find a home', 'button nav-action')}</div></header>
<main id="main">${content}</main>
<footer><div class="wrap footer"><div><strong>${esc(name)}</strong>${firm ? `<p>${esc(firm)}</p>` : ''}<p>${esc(config.tagline)}</p></div>
<div><strong>Explore</strong>${paths.map(([path, label]) => link(basePath, path, label)).join('')}</div>
<div><strong>Get in touch</strong>${phone}${email}${link(basePath, '/contact', 'Send a message')}</div></div>
<div class="wrap fineprint"><span>${esc(config.footer_text)}</span><span>Equal Housing Opportunity · IDX technology powered by <strong>SNEAK</strong></span></div></footer>
</body></html>`;
}

function searchForm(base, className = '') {
    return `<form class="home-search ${className}" action="${esc(base + '/search')}" method="get" role="search">
<label for="home-query">City, neighborhood, ZIP, address, or MLS number</label>
<div class="search-input"><input id="home-query" name="q" type="search" placeholder="Where are you looking?"><button class="button" type="submit">Search homes</button></div></form>`;
}

function hero(kind, config, base, showCommunities) {
    const headline = `<div class="hero-copy"><h1>${esc(config.hero_heading)}</h1><p>${esc(config.hero_subheading)}</p>
${kind === 'coastal' ? `<div class="actions">${link(base, '/search', 'Explore properties', 'button')}${showCommunities ? link(base, '/#communities', 'Explore communities', 'button outline') : ''}</div>` : searchForm(base)}</div>`;
    const photo = image(config.hero_image_url, '', 'fetchpriority="high"');
    if (kind === 'coastal') return `<section class="coastal-hero ${photo ? 'with-photo' : ''}">${photo}<div class="wrap">${headline}</div></section>`;
    if (kind === 'brokerage') return `<section class="broker-hero"><div class="wrap broker-hero-grid">${headline}${photo ? `<div class="broker-image">${photo}</div>` : ''}</div></section>`;
    return `<section class="essential-hero"><div class="wrap essential-hero-grid">${headline}${photo ? `<div class="essential-image">${photo}</div>` : ''}</div></section>`;
}

function listingCard(property, base, openHouse = false) {
    const address = property.UnparsedAddress || 'Address available on request';
    const city = [property.City, property.StateOrProvince].filter(Boolean).join(', ');
    const facts = [
        property.BedroomsTotal > 0 && `${property.BedroomsTotal} beds`,
        property.BathroomsTotalInteger > 0 && `${property.BathroomsTotalInteger} baths`,
        property.LivingArea > 0 && `${number.format(property.LivingArea)} sq ft`
    ].filter(Boolean).join(' · ');
    const price = Number(property.ListPrice);
    const event = openHouse && formatOpenHouse(property);
    const photo = image(property.PrimaryPhoto || property.MediaURL, '');
    const attribution = [property.ListOfficeName, property.OriginatingSystemName].filter(Boolean).join(' · ');
    return `<article class="listing-card">
<a class="listing-link" href="${esc(base + '/search?ccor_listing=' + encodeURIComponent(property.ListingKey))}">
<div class="listing-photo${photo ? '' : ' no-photo'}">${photo}${event ? `<span>${esc(event)}</span>` : ''}</div>
<div class="listing-copy"><span class="price">${price > 0 ? money.format(price) : 'Price on request'}</span><h3>${esc(address)}</h3>
<p>${esc(city)}${property.PostalCode ? ' ' + esc(property.PostalCode) : ''}</p>${facts ? `<p class="facts">${esc(facts)}</p>` : ''}</div></a>
${attribution ? `<p class="attribution">Listing courtesy of ${esc(attribution)}</p>` : ''}</article>`;
}

function formatOpenHouse(property) {
    const day = new Date((property.OpenHouseDate || '') + 'T12:00:00Z');
    if (!Number.isFinite(day.getTime())) return 'Upcoming open house';
    const date = new Intl.DateTimeFormat('en-US', { weekday: 'short', month: 'short', day: 'numeric', timeZone: 'UTC' }).format(day);
    const start = new Date(property.OpenHouseStartTime);
    const end = new Date(property.OpenHouseEndTime);
    if (!property.OpenHouseStartTime || !property.OpenHouseEndTime || ![start, end].every(value => Number.isFinite(value.getTime()))) return date;
    const time = new Intl.DateTimeFormat('en-US', { hour: 'numeric', minute: '2-digit', timeZone: 'America/New_York' });
    return `${date} · ${time.format(start)}–${time.format(end)} ET`;
}

function listings(title, entries, base, openHouse = false, isPage = false) {
    const heading = isPage ? 'h1' : 'h2';
    const routes = openHouse ? ['/open-houses', 'See all open houses'] : ['/search', 'See all properties'];
    const content = entries.length ? `<div class="listing-grid">${entries.map(property => listingCard(property, base, openHouse)).join('')}</div>` :
        `<p>${openHouse ? 'No open houses are scheduled right now.' : 'Explore current listings using the property search.'}</p>`;
    return `<section class="wrap block ${isPage ? 'interior' : ''}"><div class="section-heading"><${heading}>${esc(title)}</${heading}>
${isPage ? '' : link(base, ...routes, 'subtle-link')}</div>${content}</section>`;
}

function communities(entries, title, base) {
    if (!Array.isArray(entries) || !entries.length) return '';
    return `<section class="community-section" id="communities"><div class="wrap block"><div class="section-heading"><h2>${title}</h2></div>
<div class="community-grid">${entries.filter(area => area?.name).map(area => `<a class="community" href="${esc(base + '/search?city=' + encodeURIComponent(area.filter || area.name))}">
${image(area.image_url)}<div><h3>${esc(area.name)}</h3>${area.description ? `<p>${esc(area.description)}</p>` : ''}</div></a>`).join('')}</div></div></section>`;
}

function agent(config, branding, profile, base, isPage = false) {
    const heading = isPage ? 'h1' : 'h2';
    return `<section class="wrap block agent ${isPage ? 'interior' : ''}">${image(config.about_image_url || branding.agent_photo_url)}
<div><${heading}>${esc(config.about_heading || profile.about)}</${heading}><p>${esc(config.about_body)}</p>
<div class="actions">${link(base, '/contact', 'Get in touch', 'button')}</div></div></section>`;
}

function services(base) {
    return `<section class="wrap block services"><h2>Client Services</h2><div class="service-grid">
<article><h3>Buy a home</h3><p>Search current listings and schedule a showing.</p>${link(base, '/search', 'Search properties', 'subtle-link')}</article>
<article><h3>Sell a home</h3><p>Talk through pricing, timing, and how to bring your home to market.</p>${link(base, '/contact?interest=selling', 'Talk about selling', 'subtle-link')}</article>
<article><h3>Connect with the brokerage</h3><p>Get help choosing a community or planning your next move.</p>${link(base, '/contact', 'Contact the office', 'subtle-link')}</article></div></section>`;
}

function team(entries = []) {
    if (!entries.length) return '';
    return `<section class="wrap block" id="team"><div class="section-heading"><h2>Meet the team</h2></div>
<div class="website-card-grid">${entries.map(person=>`<article class="website-card">${image(person.photo)}
<div><h3>${esc(person.name)}</h3>${person.role ? `<p><strong>${esc(person.role)}</strong></p>` : ''}
${person.bio ? `<p class="website-copy">${esc(person.bio)}</p>` : ''}</div></article>`).join('')}</div></section>`;
}

function gallery(entries = []) {
    if (!entries.length) return '';
    return `<section class="wrap block" id="media"><div class="section-heading"><h2>Photos and videos</h2></div>
<div class="website-card-grid">${entries.map(entry=>{
        const source = entry.type === 'video' ? videoSource(entry.url) : null;
        const title = esc(entry.caption || 'Website video');
        const media = source?.embed
            ? `<iframe src="${esc(source.embed)}" title="${title}" loading="lazy" allowfullscreen referrerpolicy="strict-origin-when-cross-origin"></iframe>`
            : source?.file ? `<video src="${esc(source.file)}" aria-label="${title}" controls playsinline preload="metadata"></video>`
                : entry.type === 'photo' ? image(entry.url,entry.alt || entry.caption) : '';
        return media ? `<figure class="website-card">${media}${entry.caption ? `<figcaption>${esc(entry.caption)}</figcaption>` : ''}</figure>` : '';
    }).join('')}</div></section>`;
}

function highlights(entries = []) {
    return entries.map(entry=>`<section class="wrap block website-highlight">${image(entry.image)}
<div><h2>${esc(entry.title)}</h2>${entry.body ? `<p class="website-copy">${esc(entry.body)}</p>` : ''}
${entry.linkLabel && imageUrl(entry.url)?.startsWith('https://') ? link('',entry.url,entry.linkLabel,'button') : ''}</div></section>`).join('');
}

function homeBlocks(kind, customization, renderSections) {
    const configured = Array.isArray(customization.sections) ? customization.sections : [];
    const visibility = new Map(configured.map(section=>[section.id,section.visible]));
    const order = new Set([...visibility.keys(), ...websiteSectionsFor(kind)]);
    return [...order].filter(id=>visibility.get(id)!==false).map(id=>renderSections[id]?.() || '').join('');
}

function contact(config, base) {
    const action = esc(base + '/api/contact');
    return `<section class="wrap block interior contact"><div><h1>Get in touch</h1><p>${esc(config.contact_cta_text)}</p></div>
<form id="contact-form" method="post" action="${action}"><div hidden><label>Leave blank<input name="website_hp" tabindex="-1" autocomplete="off"></label></div>
<div class="contact-fields"><label>Name<input name="name" autocomplete="name" required></label><label>Email<input type="email" name="email" autocomplete="email" required></label>
<label>Phone <span>(optional)</span><input type="tel" name="phone" autocomplete="tel"></label>
<label class="wide">How can we help?<textarea name="message" rows="5" required></textarea></label></div>
<button type="submit" class="button">Send message</button><p role="status" aria-live="polite"></p></form>
<script>
async function submitContactForm(event) {
    event.preventDefault();
    const form = event.currentTarget;
    const status = form.querySelector('[role=status]');
    const button = form.querySelector('button');
    status.textContent = 'Sending…';
    button.disabled = true;
    try {
        const response = await fetch(form.action, {method:'POST', headers:{'Content-Type':'application/json'},
            body:JSON.stringify(Object.fromEntries(new FormData(form)))});
        const result = await response.json();
        if (!response.ok) throw new Error(result.message || 'Please try again.');
        status.textContent = result.message || 'Your message was received.';
        form.reset();
    } catch (error) { status.textContent = error.message || 'Please try again.'; }
    finally { button.disabled = false; }
}
const contactForm = document.getElementById('contact-form');
contactForm.addEventListener('submit', submitContactForm);
if (new URLSearchParams(location.search).get('interest') === 'selling') {
    contactForm.elements.message.value = 'I would like to discuss selling my home.';
}
</script></section>`;
}

export function renderTemplate(kind, page, options) {
    const { siteBundle, basePath = '', featuredListings = [], openHouses = [], servingOrigin = '', previewToken, searchParams } = options;
    const { branding, websiteConfig: config, site } = siteBundle;
    const customization = siteBundle.customization || {};
    const profile = profiles[kind];
    let content;
    switch (page) {
        case '/': {
            const coastalSearch = kind === 'coastal' ? `<div class="wrap coastal-search">${searchForm(basePath)}</div>` : '';
            const clientServices = kind === 'brokerage' ? services(basePath) : '';
            const blocks = homeBlocks(kind,customization,{
                listings:()=>listings(profile.listings,featuredListings,basePath),
                communities:()=>communities(config.featured_areas,profile.areas,basePath),
                openHouses:()=>openHouses.length ? listings('Upcoming open houses',openHouses,basePath,true) : '',
                about:()=>agent(config,branding,profile,basePath),
                team:()=>team(customization.team),
                media:()=>gallery(customization.media),
                highlights:()=>highlights(customization.highlights)
            });
            const showCommunities = config.featured_areas?.length &&
                !customization.sections?.some(section=>section.id==='communities' && section.visible===false);
            content = hero(kind, config, basePath, showCommunities) + coastalSearch + clientServices + blocks;
            break;
        }
        case '/search': {
            const embed = servingOrigin + '/embed.js';
            const fallback = new URLSearchParams();
            for (const key of ['city', 'location', 'minPrice', 'maxPrice', 'beds', 'propertyType', 'propertySubType', 'ccor_listing']) {
                const value = searchParams?.get(key);
                if (value) fallback.set(key, value);
            }
            if (!fallback.has('location') && searchParams?.get('q')) fallback.set('location', searchParams.get('q'));
            const portal = servingOrigin + '/portal/' + encodeURIComponent(site.site_key) + (fallback.size ? '?' + fallback : '');
            const search = previewToken && servingOrigin
                ? `<p>Open your secure property search to view results for this preview.</p>${link('', portal, 'Open property search', 'button')}`
                : `<div id="sneak-idx-root"></div><script src="${esc(embed)}" data-site="${esc(site.site_key)}" data-widget="search" data-target="#sneak-idx-root" async></script>`;
            content = `<section class="wrap block interior"><h1>${profile.title}</h1><div class="idx-region">${search}</div></section>`;
            break;
        }
        case '/open-houses':
            content = listings('Upcoming open houses', openHouses, basePath, true, true);
            break;
        case '/about':
            content = agent(config, branding, profile, basePath, true) + team(customization.team);
            break;
        case '/contact':
            content = contact(config, basePath);
            break;
    }
    return layout(kind, page, options, content);
}
