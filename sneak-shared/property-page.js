import { marketingValue, propertyFields, publicHttps } from './property-fields.js';
import { getListingMediaUrls } from './listing-media.js';

const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const number = value => Number(value).toLocaleString('en-US');

export function renderPropertyPage({site, listing, preview = false, details = {}}) {
    const local = [listing.City, [listing.StateOrProvince, listing.PostalCode].filter(Boolean).join(' ')].filter(Boolean).join(', ');
    const title = listing.UnparsedAddress || listing.PropertySubType || 'Featured property';
    const brokerage = listing.ListOfficeName || site.brokerage || site.site_name;
    const images = getListingMediaUrls(listing).filter(url => /^https:\/\//i.test(url)).slice(0,60);
    const facts = [
        [listing.BedroomsTotal,'Bedrooms'],
        [listing.BathroomsFull != null ? listing.BathroomsFull + (listing.BathroomsHalf || 0)/2 : listing.BathroomsTotalInteger,'Bathrooms'],
        [listing.LivingArea,'Sq ft'],[listing.LotSizeAcres,'Acres'],[listing.YearBuilt,'Year built']
    ].filter(([value]) => value != null && value > 0);
    const agent = listing.ListAgentFullName || site.display_name || brokerage;
    const agentMatches = site.agent_mls_id && site.agent_mls_id === listing.ListAgentMlsId;
    const agentPhoto = agentMatches && /^https:\/\//i.test(site.agent_photo_url || '') ? site.agent_photo_url : '';
    const features = [
        [listing.SubdivisionName, 'Community'], [listing.PropertySubType || listing.PropertyType, 'Property type'],
        [listing.GarageSpaces > 0 ? number(listing.GarageSpaces) : '', 'Garage spaces'],
        [listing.PoolPrivateYN === 1 ? 'Yes' : '', 'Private pool'],
        [listing.WaterfrontYN === 1 ? 'Yes' : '', 'Waterfront'],
        [listing.ListingId, 'MLS number']
    ].filter(([value]) => value);
    const currency = value => typeof value === 'number' ? '$' + number(value) : value;
    const tour = publicHttps(details.tour);
    const factsList = rows => '<dl class="property-specs">'+rows.map(([value,label])=>
        '<div><dt>'+escape(label)+'</dt><dd>'+escape(value)+'</dd></div>').join('')+'</dl>';
    const extraSections = Object.entries(propertyFields).map(([heading,fields])=>{
        const rows = Object.entries(fields).flatMap(([key,label])=>{
            const value = marketingValue(details[key] ?? listing[key]);
            if (value === '' || value == null) return [];
            if (value === 0 && ['GarageSpaces','NewConstructionYN'].includes(key)) return [];
            const formatted = typeof value === 'boolean' ? (value ? 'Yes' : 'No')
                : key.endsWith('YN') && (value === 0 || value === 1) ? (value ? 'Yes' : 'No')
                : /^(TaxAnnualAmount|AssociationFee2?)$/.test(key) ? currency(value) : value;
            return [[formatted,label]];
        });
        return rows.length ? '<section><h3>'+escape(heading)+'</h3>'+factsList(rows)+'</section>' : '';
    }).join('');
    const listingFacts = [
        [listing.ListingId,'MLS number'], [listing.StandardStatus,'Status'],
        [listing.ListingContractDate?.slice(0,10),'Listed on'],
        [listing.ListPrice > 0 ? currency(listing.ListPrice) : null,'List price'],
        [listing.OriginalListPrice > 0 ? currency(listing.OriginalListPrice) : null,'Original list price'],
        [listing.ListPrice > 0 && listing.LivingArea > 0 ? currency(Math.round(listing.ListPrice/listing.LivingArea)) : null,'Price per sq ft'],
        [agent,'Listing agent'], [brokerage,'Listing office'], [listing.OriginatingSystemName,'MLS source']
    ].filter(([value])=>value);
    const photoLinks = images.map((url,i) =>
        '<a href="' + escape(url) + '" data-photo="' + i + '"><img ' +
        (i === 0 ? 'fetchpriority="high"' : 'loading="lazy"') +
        ' src="' + escape(url) + '" alt="Property photo ' + (i + 1) + '"></a>'
    );
    const nonce = crypto.randomUUID();
    const address = listing.InternetAddressDisplayYN === 1 && listing.UnparsedAddress ? title+', '+local : local;
    const map = address ? 'https://www.google.com/maps/search/?api=1&query='+encodeURIComponent(address) : '';
    return new Response(`<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>${escape(title)} | ${escape(brokerage)}</title>
<meta name="description" content="${escape((listing.PublicRemarks || title).slice(0,155))}">
<meta property="og:title" content="${escape(title)}">${images.length ? '<meta property="og:image" content="'+escape(images[0])+'">' : ''}
${preview ? '<meta name="robots" content="noindex">' : ''}
<style nonce="${nonce}">
*{box-sizing:border-box}html{scroll-behavior:smooth}
body{margin:0;background:#fff;color:#182638;font:16px/1.6 system-ui,sans-serif}
header,main,footer{width:min(1240px,calc(100% - 48px));margin:auto}
.site-bar{border-bottom:1px solid #e0e6ef}header{min-height:66px;display:flex;align-items:center;justify-content:space-between;gap:16px}
.brand{display:grid;line-height:1.25}.brand small,.muted{color:#526275}
a{color:#164677}button,.cta{font:inherit;font-weight:700;border:1px solid transparent;border-radius:8px;background:#163d66;color:#fff;padding:10px 16px;cursor:pointer;text-decoration:none;display:inline-block}
.secondary{background:#fff;color:#163d66;border-color:#b9c7d7}
h1,h2,h3,p{margin:0}h3{margin:16px 0 8px;font-size:1rem}h1{font-size:clamp(1.75rem,4vw,3rem);line-height:1.1;letter-spacing:-.035em}
h2{font-size:clamp(1.25rem,3vw,1.65rem);line-height:1.2;letter-spacing:-.02em;margin-bottom:14px}
p+p{margin-top:12px}
.summary{padding:26px 0 19px;display:flex;align-items:end;justify-content:space-between;gap:18px}
.price{font-size:clamp(1.65rem,3vw,2.6rem);font-weight:800;white-space:nowrap;letter-spacing:-.045em}
.status{display:inline-block;border-radius:30px;background:#e8f3ec;color:#215744;font-size:.79rem;font-weight:750;padding:2px 10px;margin-bottom:7px}
.mosaic-wrap{position:relative}
.mosaic{height:clamp(310px,42vw,490px);display:grid;grid-template-columns:2fr 1fr 1fr;grid-template-rows:1fr 1fr;gap:5px;overflow:hidden;border-radius:14px}
.mosaic a{display:block;min-height:0}.mosaic a:first-child{grid-row:span 2}
.mosaic[data-count="1"]{grid-template-columns:1fr}.mosaic[data-count="2"],.mosaic[data-count="3"]{grid-template-columns:2fr 1fr}
.mosaic[data-count="2"] a:last-child{grid-row:span 2}.mosaic[data-count="4"] a:last-child{grid-column:span 2}
.mosaic img{display:block;width:100%;height:100%;object-fit:cover}
.photo-action{position:absolute;bottom:14px;right:14px;box-shadow:0 2px 8px #172b4933}
.property-nav{display:flex;gap:20px;flex-wrap:wrap;border-bottom:1px solid #e0e6ef;padding:13px 0;margin:0 0 24px}
.property-nav a{text-decoration:none;font-weight:650}.property-nav a:hover{text-decoration:underline}
.facts,.features{display:grid;grid-template-columns:repeat(auto-fit,minmax(100px,1fr));gap:12px;background:#f2f6fb;padding:16px;border-radius:12px;margin:0 0 26px}
.facts strong,.features strong{display:block;color:#14283f}.facts strong{font-size:1.3rem}
.facts span,.features span{font-size:.875rem;color:#526275}
.columns{display:grid;grid-template-columns:minmax(0,1.8fr) minmax(285px,1fr);gap:34px;align-items:start}
.property-specs{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,205px),1fr));gap:0 18px;margin:0}
.property-specs div{border-bottom:1px solid #dce5ef;padding:9px 0;overflow-wrap:anywhere}
.property-specs dt{color:#4a5c70;font-size:.82rem}.property-specs dd{margin:0;font-weight:650}
.content section{margin-bottom:30px}.remarks{white-space:pre-line}.contact{background:#f7f9fc;border:1px solid #dae3ef;padding:20px;border-radius:14px}
.agent{display:flex;align-items:center;gap:12px;margin-bottom:14px}.agent img{width:58px;height:58px;border-radius:50%;object-fit:cover}
label{display:block;margin:0 0 10px;font-weight:650;font-size:.9rem}
input,textarea{display:block;width:100%;padding:8px 10px;border:1px solid #a9b8ca;border-radius:6px;font:inherit;background:#fff}
form button{width:100%}#result:not(:empty){margin-top:8px}
footer{border-top:1px solid #dce5ef;padding:20px 0;margin-top:25px;font-size:.875rem;color:#43556a}
.preview{background:#f2dfb6;padding:8px;text-align:center}.hidden,[hidden]{display:none!important}
dialog{width:min(1050px,94vw);max-height:90vh;background:#102136;color:white;border:0;border-radius:14px;padding:14px}
dialog::backdrop{background:#091524cc}.photo-toolbar{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:10px}
dialog img{display:block;width:100%;height:min(65vh,690px);object-fit:contain}.photo-controls{display:flex;gap:8px;justify-content:center;margin-top:10px}
@media(max-width:720px){header,main,footer{width:calc(100% - 28px)}.columns{grid-template-columns:1fr;gap:12px}.summary{display:block;padding-top:18px}.price{margin-top:6px}.mosaic,.mosaic[data-count]{height:clamp(225px,60vw,360px);display:block}.mosaic a{height:100%}.mosaic a:not(:first-child){display:none}.property-nav{gap:12px}.facts{margin-bottom:16px}}
</style></head><body>
${preview ? '<div class="preview">Private preview</div>' : ''}
<div class="site-bar"><header><div class="brand"><strong>${escape(site.display_name || agent)}</strong><small>${escape(brokerage)}</small></div>
${preview ? '' : '<button id="share" class="secondary" type="button">Copy link</button>'}</header></div>
<main><div class="summary"><div><div class="status">${escape(listing.StandardStatus)}</div>
<h1>${escape(title)}</h1><div class="muted">${escape(local)}</div></div>
<div class="price">${listing.ListPrice != null ? '$'+number(listing.ListPrice) : ''}</div></div>
${images.length ? '<div class="mosaic-wrap"><div class="mosaic" data-count="'+Math.min(5,images.length)+'">'+photoLinks.slice(0,5).join('')+'</div><button type="button" class="secondary photo-action" id="photos">See all '+images.length+' '+(images.length===1?'photo':'photos')+'</button></div>' : ''}
<nav class="property-nav" aria-label="Property sections"><a href="#overview">Overview</a><a href="#features">Property details</a>
${map ? '<a href="#location">Location</a>' : ''}${tour ? '<a href="'+escape(tour)+'" target="_blank" rel="noopener noreferrer">Virtual tour ↗</a>' : ''}<a href="#listing-info">MLS information</a><a href="#inquiry">Contact agent</a></nav>
<div class="columns"><div class="content"><section id="overview"><h2>Overview</h2>
${facts.length ? '<div class="facts">'+facts.map(([v,l])=>'<div><strong>'+escape(l==='Year built'?v:number(v))+'</strong><span>'+l+'</span></div>').join('')+'</div>' : ''}
${listing.PublicRemarks ? '<p class="remarks">'+escape(listing.PublicRemarks)+'</p>' : ''}</section>
<section id="features"><h2>Property details</h2>${factsList(features)}${extraSections}</section>
${map ? '<section id="location"><h2>Location</h2><p>'+escape(address)+'</p><a href="'+escape(map)+'" target="_blank" rel="noopener noreferrer">Open in Google Maps</a></section>' : ''}
<section id="listing-info"><h2>MLS information</h2>${factsList(listingFacts)}</section>
</div><section class="contact" id="inquiry"><h2>Ask about this property</h2>
<div class="agent">${agentPhoto ? '<img src="'+escape(agentPhoto)+'" alt="">' : ''}<div><strong>${escape(agent)}</strong><div class="muted">${escape(brokerage)}</div></div></div>
${preview ? '<p>The inquiry form is available once you publish.</p>' : `<form id="lead">
<label>Name<input name="name" autocomplete="name" maxlength="100" required></label>
<label>Email<input name="email" type="email" autocomplete="email" maxlength="150" required></label>
<label>Phone (optional)<input name="phone" type="tel" autocomplete="tel" maxlength="30"></label>
<label>How can we help?<textarea name="message" maxlength="2000" rows="3"></textarea></label>
<input class="hidden" type="text" name="companyWebsite" tabindex="-1" autocomplete="off" aria-hidden="true">
<button type="submit">Send inquiry</button><p id="result" role="status"></p></form>`}
</section></div></main>
<footer>Listing courtesy of ${escape(brokerage)} · ${escape(listing.OriginatingSystemName || 'MLS')} · Information deemed reliable and subject to change.</footer>
<dialog id="gallery" aria-label="Property photo gallery">
 <div class="photo-toolbar"><span id="photo-count" aria-live="polite"></span><button id="photo-close" type="button">Close</button></div>
 <img id="gallery-image" alt="">
 <div class="photo-controls"><button id="photo-prev" type="button">Previous</button><button id="photo-next" type="button">Next</button></div>
</dialog>
<script nonce="${nonce}">
const imageUrls = ${JSON.stringify(images).replaceAll('<', '\\u003c')};
const gallery = document.getElementById('gallery');
let photoIndex = 0, photoTrigger;
function showPhoto(index) {
 photoIndex = (index + imageUrls.length) % imageUrls.length;
 const image = document.getElementById('gallery-image');
 image.src = imageUrls[photoIndex];
 image.alt = 'Property photo ' + (photoIndex+1);
 document.getElementById('photo-count').textContent = (photoIndex+1) + ' of ' + imageUrls.length;
}
function openGallery(index, trigger) {
 photoTrigger = trigger;
 showPhoto(index);
 gallery.showModal();
}
document.getElementById('photos')?.addEventListener('click', e=>openGallery(0,e.currentTarget));
document.querySelectorAll('[data-photo]').forEach(a=>a.addEventListener('click',e=>{
 e.preventDefault();
 openGallery(Number(a.dataset.photo),a);
}));
document.getElementById('photo-close').onclick=()=>gallery.close();
gallery.onclose=()=>photoTrigger?.focus();
document.getElementById('photo-prev').onclick=()=>showPhoto(photoIndex-1);
document.getElementById('photo-next').onclick=()=>showPhoto(photoIndex+1);
gallery.onkeydown=e=>{
 if(e.key==='ArrowRight') showPhoto(photoIndex+1);
 if(e.key==='ArrowLeft') showPhoto(photoIndex-1);
};
</script>
${preview ? '' : `<script nonce="${nonce}">
const endpoint = location.pathname.replace(/\\/$/, '');
function post(action, data) {
 return fetch(endpoint+'/'+action,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data||{})});
}
const viewed = 'idx-view:'+endpoint;
let countView = true;
try { countView = !sessionStorage.getItem(viewed); } catch {}
if(countView) post('view').then(r=>{if(r.ok) sessionStorage.setItem(viewed,'1');}).catch(()=>{});
document.getElementById('share').onclick = async e => {
 try {
  await navigator.clipboard.writeText(location.origin+(endpoint || '/'));
  e.target.textContent='Link copied';
  post('share').catch(()=>{});
 } catch { e.target.textContent='Copy from the address bar'; }
};
document.getElementById('lead').onsubmit = async e => {
 e.preventDefault();
 const form=e.currentTarget, button=form.querySelector('button'), result=document.getElementById('result');
 button.disabled=true;
 try {
  const r=await post('inquiry',Object.fromEntries(new FormData(form)));
  const body=await r.json();
  result.textContent=r.ok?'Thanks. Your inquiry was sent.':body.message||'Please try again.';
  if(r.ok) form.reset();
 } catch { result.textContent='Could not send your inquiry. Please try again.'; }
 finally { button.disabled=false; }
};
</script>`}
</body></html>`, {headers:{
        'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-store','Referrer-Policy':'strict-origin-when-cross-origin',
        'Content-Security-Policy':`default-src 'none'; img-src https:; style-src 'nonce-${nonce}'; script-src 'nonce-${nonce}'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'`,
        'X-Content-Type-Options':'nosniff'
    }});
}
