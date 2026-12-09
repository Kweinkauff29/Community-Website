import { generateEmbedSnippets } from '../sneak-admin/embed-generator.js';

export const siteKey = 'sable-tide-demo';
export const sampleProperty = '/property/sable-tide-demo/18-juniper-quay';
const assets = '/showcase';
const escape = value => String(value).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');

const navigation = [
    ['/', 'Home'], ['/homes', 'Find a home'], ['/open-houses', 'Open houses'],
    ['/buyers', 'Buyer tools'], ['/product', 'For agents']
];

function layout(title, description, path, content) {
    const nav = navigation.map(([url, label]) => `<a href="${url}"${path === url ? ' aria-current="page"' : ''}>${label}</a>`).join('');
    return `<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta name="description" content="${escape(description)}">
<meta property="og:title" content="${escape(title)}"><meta property="og:description" content="${escape(description)}">
<title>${escape(title)}</title><link rel="stylesheet" href="${assets}/style.css"><script src="${assets}/ui.js" defer></script></head>
<body><a class="skip" href="#main">Skip to content</a>
<div class="demo-strip"><div class="wrap">Interactive CCOR IDX demo <span>·</span> Fictional brokerage and listings</div></div>
<header><div class="wrap mast"><a class="brand" href="/" aria-label="Sable and Tide Realty home"><span class="brand-mark">S<span> &amp; </span>T</span><span>SABLE &amp; TIDE<small>REALTY</small></span></a><nav aria-label="Main navigation">${nav}</nav></div></header>
<main id="main">${content}</main>
<footer><div class="wrap foot"><div><a class="brand" href="/">SABLE &amp; TIDE</a><p>An example agent website powered by CCOR IDX.</p></div><div><a href="/product">Product walkthrough</a><a href="/product#installation">Installation guide</a><a href="/product#templates">Template previews</a></div><div><a href="/homes">Property search</a><a href="/buyers">Buyer tools</a><a href="/about-avery">Meet the demo agent</a></div></div></footer>
</body></html>`;
}

function embed(id, type, settings = {}) {
    const options = Object.entries(settings).map(([key, value]) => ` data-${key}="${escape(value)}"`).join('');
    return `<div class="embed-slot" id="${id}"></div><script src="/embed.js" data-site="${siteKey}" data-target="#${id}" data-widget="${type}"${options} async></script>`;
}

function introduction(category, heading, description) {
    return `<section class="wrap page-intro"><p class="eyebrow">${category}</p><h1>${heading}</h1><p class="lede">${description}</p></section>`;
}

function search(options = {}) {
    return embed('property-results', 'search', { 'results-per-page': 4, ...options });
}

const home = () => `<section class="hero"><img src="${assets}/coast.webp" alt="Aerial view of the Southwest Florida coastline" fetchpriority="high">
<div class="hero-shade"></div><div class="wrap hero-content"><p class="eyebrow">SOUTHWEST FLORIDA REAL ESTATE</p><h1>Find your place<br>on the Gulf.</h1>
<p>Explore homes from Bonita Springs to Naples with Avery Lane.</p><div class="actions"><a class="button ivory" href="/homes">Explore homes</a><a class="button light-outline" href="/open-houses">See open houses</a></div></div></section>
<div class="wrap home-search" id="homepage-search" aria-label="Quick property search">${embed('quick-home-search', 'quick-search', { heading: 'Find your Southwest Florida home', 'redirect-url': '/homes' })}</div>
<section class="wrap section"><div class="section-head"><div><p class="eyebrow">SABLE &amp; TIDE REALTY</p><h2>Featured homes</h2></div><a class="text-link" href="/featured">Browse Avery’s listings</a></div>
${embed('featured-homes', 'search', { layout: 'grid', featured: 'true', 'results-per-page': 4 })}
</section>
<section class="section linen"><div class="wrap section-head"><div><p class="eyebrow">FIND YOUR NEIGHBORHOOD</p><h2>Explore the Gulf Coast</h2></div></div><div class="wrap city-grid">
<a href="/homes-for-sale-in-bonita-springs-fl"><img loading="lazy" src="${assets}/juniper.webp" alt=""><strong>Bonita Springs</strong><span>Browse homes</span></a>
<a href="/homes-for-sale-in-naples-fl"><img loading="lazy" src="${assets}/sandpiper.webp" alt=""><strong>Naples</strong><span>Browse homes</span></a>
<a href="/homes-for-sale-in-estero-fl"><img loading="lazy" src="${assets}/indigo.webp" alt=""><strong>Estero</strong><span>Browse homes</span></a>
</div></section>
<section class="wrap section property-feature"><img loading="lazy" src="${assets}/juniper.webp" alt="Illustrative photo of a contemporary home"><div><p class="eyebrow">PROPERTY SPOTLIGHT</p><h2>18 Juniper Quay</h2><p>Tour this sample listing, explore its property details, and see what a dedicated website can look like for a seller.</p><a class="button" href="${sampleProperty}">Visit the property website</a></div></section>
<section class="wrap section cta"><h2>See this site from the agent’s side.</h2><a class="button ivory" href="/product">Explore the IDX platform</a></section>`;

const widgets = [
    ['search_bar','Quick search','Add city, address and MLS lookup to your homepage.','/'],
    ['search','Search and map','Give visitors a full MLS search with filters and a map.','/homes'],
    ['listing_grid','Listing grid','Display inventory as responsive property cards.','/listing-grid'],
    ['open_houses','Open houses','Show upcoming open houses from the feed.','/open-houses'],
    ['featured_agent','Agent listings','Show your participating agent’s eligible properties.','/featured'],
    ['pinned_listings','Pinned listings','Put your eligible listings first in a wider search.','/pinned'],
    ['landing_page','City and price pages','Create specific entry points for communities and price ranges.','/homes-for-sale-in-bonita-springs-fl-500000-to-750000'],
    ['lead_capture','Contact popup','Give visitors a way to ask about a home or schedule a tour.','/contact']
];

const screenshots = [
    ['workspace','Member workspace','Your starting point for listings, contacts, leads, and website setup.'],
    ['analytics','Listing pages & analytics','Publish eligible properties, then see views, shares, and inquiries by listing.'],
    ['contacts','Contacts & Email','Review inquiries and activity. Choose who receives signup notices, lead alerts, and weekly digests.'],
    ['embeds','Embed codes','Copy the widget snippet for your approved website and choose where it appears.'],
    ['admin','Admin workspace','Platform staff manage member accounts, authorization, and service readiness.']
];

function product() {
    const snippets = generateEmbedSnippets('YOUR-SITE-KEY', [], {}, { SNEAK_ENV: 'production' }).snippets;
    return `<section class="product-hero"><div class="wrap product-grid"><div><p class="eyebrow">CCOR IDX</p>
<h1>IDX for your website.</h1><p class="lede">Add property search to the website you already have, or have CCOR host and manage a complete real estate website with IDX built in.</p>
<div class="actions"><a class="button ivory" href="#offerings">Compare the offerings</a><a class="button light-outline" href="/">Open the sample site</a></div></div>
<img src="${assets}/screens/analytics.webp" alt="Listing Pages and Analytics in the CCOR IDX member portal, populated with sample figures"></div></section>
<section class="wrap section" id="offerings" aria-labelledby="offerings-title"><h2 id="offerings-title">Two ways to use CCOR IDX</h2>
<div class="offering-grid">
<article><p class="eyebrow">IDX PLUGINS</p><h3>Add IDX to your existing website</h3>
<p>Keep your current website and hosting. Copy the embeds from your member portal and place them where buyers need them.</p>
<ul><li>Three embed layouts to preview</li><li>Quick search, listing displays, open houses, and inquiry forms</li><li>Copy-and-paste setup for your approved website domain</li></ul>
<a class="button outline" href="#widgets">Explore IDX plugins</a></article>
<article><p class="eyebrow">MANAGED WEBSITE</p><h3>Have CCOR host and run your website</h3>
<p>Our higher-priced offering includes a complete site, hosting, ongoing site management, and IDX built in.</p>
<ul><li>Choose Essential, Coastal, or Brokerage</li><li>CCOR handles website setup, hosting, and ongoing management</li><li>Update supported settings, such as branding and widgets, in your member portal</li></ul>
<a class="button" href="#templates">Preview managed website templates</a></article>
</div></section>
<section class="wrap section offering-detail" aria-labelledby="widgets"><div class="section-head"><div><p class="eyebrow">IDX PLUGINS</p><h2 id="widgets">Three embed layouts</h2></div><a class="text-link" href="#installation">See how to install them</a></div>
<div class="template-grid embed-layouts">
<article><h3>Quick Search Bar</h3><p>A compact homepage search that sends buyers to a results page.</p><a class="text-link" href="/#homepage-search">Try Quick Search</a></article>
<article><h3>Listing Card Grid</h3><p>A responsive, map-free grid for a homepage, agent page, or community page.</p><a class="text-link" href="/listing-grid">Try the Listing Grid</a></article>
<article><h3>Search &amp; Map</h3><p>A full search experience with filters, a map, and listing details.</p><a class="text-link" href="/homes">Try Search &amp; Map</a></article>
</div>
<p class="display-policy">The embeds are designed to support IDX display requirements, including applicable attribution and disclosures. Live use depends on your MLS authorization and display rules. <a href="https://www.nar.realtor/handbook-on-multiple-listing-policy/policies-data">NAR IDX policy</a></p>
<h3 class="integration-heading">More ways to use the plugins</h3>
<div class="widget-grid">${widgets.map(([,name,description,url]) => `<article><h3>${name}</h3><p>${description}</p><a class="text-link" href="${url}">Try ${name.toLowerCase()}</a></article>`).join('')}</div>
<div class="feature-note"><p><strong>After the search</strong> Buyers can return to favorites and recently viewed homes, compare listings, and use a secure email link for account features such as saved searches and alerts. This demo lets you try browser-local favorites and property browsing. Buyer email and inquiries are simulated.</p><a href="/buyers">Explore buyer tools</a></div></section>
<section class="linen section" id="dashboard"><div class="wrap"><p class="eyebrow">THE AGENT EXPERIENCE</p><h2>Inside the IDX platform</h2><p>Actual portal screens with sample account information and activity.</p>
<div class="screen-nav" aria-label="Dashboard screenshots">${screenshots.map(([id,name],i)=>`<button type="button" data-screen="${id}" aria-pressed="${i === 0}">${escape(name)}</button>`).join('')}</div>
${screenshots.map(([id,name,description],i)=>`<figure class="screen" id="screen-${id}"${i ? ' hidden' : ''}><a href="${assets}/screens/${id}.webp" target="_blank" rel="noopener"><img loading="lazy" src="${assets}/screens/${id}.webp" alt="${escape(name)} in the CCOR IDX platform with sample data"></a><figcaption><strong>${escape(name)}</strong> ${description}</figcaption></figure>`).join('')}</div></section>
<section class="wrap section" id="templates"><p class="eyebrow">MANAGED WEBSITE</p><h2>Choose your website template</h2><p class="lede">CCOR sets up, hosts, and manages your website with IDX built in. Choose one of three templates and use the member portal to update supported settings.</p>
<div class="template-grid template-previews">${[
    ['essential','Essential','A search-first agent site with featured homes, community shortcuts, and a direct path to contact.'],
    ['coastal','Coastal','An editorial layout for waterfront and luxury markets, with photography, featured communities, and selected properties.'],
    ['brokerage','Brokerage','A company site with distinct paths for buyers, sellers, and people looking to reach the office.']
].map(([id,name,description])=>`<article><a href="/templates/${id}/" aria-label="Preview ${name}"><img src="${assets}/screens/template-${id}.webp" alt="" width="900" height="548" loading="lazy"></a><div><h3>${name}</h3><p>${description}</p><a class="text-link" href="/templates/${id}/">Open ${name} template</a></div></article>`).join('')}</div>
<div class="feature-note"><p><strong>Give a listing its own website</strong> Pick an eligible listing in your dashboard, publish a dedicated page, and share the hosted link. You can also connect a property domain through the Cloudflare Worker available in the member portal.</p><a href="${sampleProperty}">View an example listing website</a></div></section>
<section class="section dark" id="installation"><div class="wrap setup-grid"><div><p class="eyebrow">ADD IDX TO YOUR WEBSITE</p><h2>From approved domain to live search</h2>
<ol><li><strong>Activate your account.</strong> Confirm your eligible MLS inventory, website domain, branding, and where leads should go.</li><li><strong>Copy your snippet.</strong> Find the widget under Website setup &amp; billing in the member portal. Choose the page where it belongs.</li><li><strong>Paste and check.</strong> Add it to a Custom HTML or Embed block that allows scripts. Publish, then test on your verified domain.</li></ol><p>Using Quick Search? Set its destination to the page with Full Search &amp; Map. The standard embed adjusts its height to the content.</p></div>
<div class="code-box"><label for="widget-code">Example widget snippet</label><select id="widget-code">${widgets.map(([id,name])=>`<option value="${id}">${name}</option>`).join('')}</select>
${widgets.map(([id],i)=>`<pre id="code-${id}"${i ? ' hidden' : ''}><code>${escape(snippets[id].htmlSnippet)}</code></pre>`).join('')}
<button type="button" class="button ivory" id="copy-code">Copy example code</button><p id="copy-result" role="status">Your dashboard supplies the site key for your verified domain.</p></div></div></section>
<section class="wrap section cta"><div><h2>Bring CCOR IDX to your website.</h2><p>Ask the CCOR team about eligibility, website templates, and getting your domain set up.</p></div><a class="button ivory" href="https://members.bonitaesterorealtors.com/contactus">Contact CCOR about IDX</a></section>`;
}

export function pageFor(path) {
    if (path === '/') return layout('Sable & Tide Realty | CCOR IDX Demo','Explore a sample Southwest Florida real estate website powered by CCOR IDX.',path,home());
    if (path === '/product') return layout('CCOR IDX | Product Walkthrough','Try the IDX widgets, see member dashboards, tour website templates, and learn how to install IDX.',path,product());

    const routes = {
        '/homes': ['Find a home', 'Try the search filters, switch to the map, and open a property to see its details.', search()],
        '/open-houses': ['Upcoming open houses', 'Explore the open house widget with sample times and properties.', embed('scheduled-open-houses', 'open_houses')],
        '/featured': ['Avery’s featured listings','See an IDX grid scoped to an individual agent.',embed('avery-grid','search',{layout:'grid',featured:'true'})],
        '/listing-grid': ['Browse homes in a grid','See how a responsive, map-free property grid fits into an existing site.',embed('listing-grid','search',{layout:'grid','results-per-page':4})],
        '/pinned': ['Agent listings first','Avery’s eligible listings are prioritized in this example of a wider search.',search({'pin-own':'true'})],
        '/homes-for-sale-in-bonita-springs-fl': ['Homes for sale in Bonita Springs','This prefiltered page opens with Bonita Springs selected.',search({'route-mode':'auto'})],
        '/homes-for-sale-in-bonita-springs-fl-500000-to-750000': ['Bonita Springs homes from $500,000 to $750,000','This landing page applies a city and price range from its URL.',search({'route-mode':'auto'})],
        '/homes-for-sale-in-naples-fl': ['Homes for sale in Naples','This prefiltered page opens with Naples selected.',search({'route-mode':'auto'})],
        '/homes-for-sale-in-estero-fl': ['Homes for sale in Estero','This prefiltered page opens with Estero selected.',search({'route-mode':'auto'})],
        '/contact': ['Ask about a home','Open the IDX contact popup to see how a visitor can request a showing or ask a question. Use sample details. This demo does not deliver or store your submission.',embed('contact-popup','lead-capture',{heading:'Try the inquiry form'})],
        '/about-avery': ['Meet Avery Lane','Avery is the fictional Southwest Florida agent behind this sample site.',`<p>Use this page as an example of where your experience, specialties, and service area would go.</p><div class="actions"><a href="/featured" class="button">Avery’s featured listings</a><a href="/contact" class="button outline">Try the contact popup</a></div>`],
        '/buyers': ['Buyer tools','Start in property search, open a listing, and tap the heart to save it on this browser. Open the saved homes panel to revisit it.',`<div class="widget-grid"><article><h3>Save a home</h3><p>Tap the heart on a property card. Your demo favorites stay in this browser.</p><a href="/homes" class="text-link">Try saving a home</a></article><article><h3>Revisit a listing</h3><p>Open a property and close its details to see it in Recently Viewed.</p><a href="/homes" class="text-link">Open a property</a></article><article><h3>Save a search and get alerts</h3><p>On an activated agent site, visitors sign in with an email link and manage saved searches and alerts from their account.</p><a href="/product#dashboard" class="text-link">See the member dashboard</a></article></div>`]
    };
    const entry = routes[path];
    if (!entry) return null;
    const [title, description, demo] = entry;
    return layout(`${title} | Sable & Tide Realty`,description,path,`${introduction('SABLE &amp; TIDE REALTY',title,description)}<section class="wrap interior">${demo}</section>`);
}
