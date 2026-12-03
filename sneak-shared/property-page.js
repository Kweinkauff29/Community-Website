import { getListingMediaUrls } from './listing-media.js';

const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const number = value => Number(value).toLocaleString('en-US');

export function renderPropertyPage({site, listing, preview = false}) {
    const local = [listing.City, [listing.StateOrProvince, listing.PostalCode].filter(Boolean).join(' ')].filter(Boolean).join(', ');
    const title = listing.UnparsedAddress || listing.PropertySubType || 'Featured property';
    const brokerage = listing.ListOfficeName || site.brokerage || site.site_name;
    const images = getListingMediaUrls(listing).filter(url => /^https:\/\//i.test(url)).slice(0,60);
    const facts = [
        [listing.BedroomsTotal,'Bedrooms'],
        [listing.BathroomsFull != null ? listing.BathroomsFull + (listing.BathroomsHalf || 0)/2 : listing.BathroomsTotalInteger,'Bathrooms'],
        [listing.LivingArea,'Sq ft'],[listing.LotSizeAcres,'Acres'],[listing.YearBuilt,'Year built']
    ].filter(([value]) => value != null && value > 0);
    const nonce = crypto.randomUUID();
    const address = listing.InternetAddressDisplayYN === 1 && listing.UnparsedAddress ? title+', '+local : local;
    const map = address ? 'https://www.google.com/maps/search/?api=1&query='+encodeURIComponent(address) : '';
    return new Response(`<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>${escape(title)} | ${escape(brokerage)}</title>
<meta name="description" content="${escape((listing.PublicRemarks || title).slice(0,155))}">
<meta property="og:title" content="${escape(title)}">${images.length ? '<meta property="og:image" content="'+escape(images[0])+'">' : ''}
${preview ? '<meta name="robots" content="noindex">' : ''}
<style nonce="${nonce}">
*{box-sizing:border-box}html{scroll-behavior:smooth}body{margin:0;background:#f7f5ef;color:#172e31;font:16px/1.55 system-ui,sans-serif}header,main,footer{width:min(1180px,calc(100% - 40px));margin:auto}header{padding:20px 0;display:flex;align-items:center;justify-content:space-between;gap:16px}header strong{max-width:65%}a{color:#16595a}button,.cta{font:inherit;font-weight:650;border:0;border-radius:8px;background:#16494a;color:white;padding:10px 16px;cursor:pointer;text-decoration:none;display:inline-block}header button{background:transparent;color:#16494a;border:1px solid #16494a}h1,h2{font-family:Georgia,serif;font-weight:500;line-height:1.1}h1{font-size:clamp(2.3rem,6vw,5rem);margin:.15em 0}h2{font-size:2rem;margin:0 0 14px}p{margin:.5em 0 1em}.hero{width:100%;display:block;max-height:62vh;aspect-ratio:2/1;object-fit:cover;border-radius:16px}.summary{padding:28px 0;display:flex;align-items:end;justify-content:space-between;gap:18px}.price{font-size:clamp(1.4rem,3vw,2.25rem);white-space:nowrap}.status{font-size:.8rem;font-weight:750;text-transform:uppercase;letter-spacing:.10em}.facts{display:flex;gap:16px 34px;flex-wrap:wrap;background:#e5ede6;padding:20px;border-radius:12px;margin-bottom:32px}.facts strong{display:block;font-size:1.25rem}.columns{display:grid;grid-template-columns:1.4fr 1fr;gap:40px}.remarks{white-space:pre-line}.gallery{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin-bottom:34px}.gallery img{width:100%;aspect-ratio:4/3;object-fit:cover;border-radius:8px;display:block}form{background:#fff;border:1px solid #d7ded7;border-radius:12px;padding:22px}label{display:block;margin:0 0 10px;font-weight:600}input,textarea{display:block;width:100%;padding:10px;border:1px solid #829490;border-radius:6px;font:inherit}footer{border-top:1px solid #b8c2b9;padding:20px 0;margin-top:36px;font-size:.875rem}.preview{background:#f2dfb6;padding:8px;text-align:center}.hidden{display:none}@media(max-width:680px){.columns{grid-template-columns:1fr;gap:20px}.summary{display:block}.price{margin-top:12px}.gallery{grid-template-columns:1fr 1fr}}
</style></head><body>
${preview ? '<div class="preview">Private preview</div>' : ''}
<header><strong>${escape(site.display_name || brokerage)}</strong>${preview ? '' : '<button id="share">Copy link</button>'}</header>
<main>${images.length ? '<img class="hero" src="'+escape(images[0])+'" alt="Featured property photo">' : ''}
<div class="summary"><div><div class="status">${escape(listing.StandardStatus)} · ${escape(listing.PropertySubType || listing.PropertyType || 'Property')}</div>
<h1>${escape(title)}</h1><div>${escape(local)}</div></div>
<div><div class="price">${listing.ListPrice != null ? '$'+number(listing.ListPrice) : ''}</div>${preview ? '' : '<a class="cta" href="#inquiry">Ask about this property</a>'}</div></div>
${facts.length ? '<div class="facts">'+facts.map(([v,l])=>'<div><strong>'+escape(l==='Year built'?v:number(v))+'</strong>'+l+'</div>').join('')+'</div>' : ''}
<div class="columns"><section><h2>About the property</h2>
${listing.PublicRemarks ? '<p class="remarks">'+escape(listing.PublicRemarks)+'</p>' : ''}
<p>MLS #${escape(listing.ListingId)}${listing.SubdivisionName ? ' · '+escape(listing.SubdivisionName) : ''}</p>
${map ? '<p><a href="'+escape(map)+'" target="_blank" rel="noopener noreferrer">View location on map</a></p>' : ''}
${images.length>1 ? '<h2>Photo gallery</h2><div class="gallery">'+images.map((url,i)=>'<a href="'+escape(url)+'" target="_blank" rel="noopener noreferrer"><img loading="lazy" src="'+escape(url)+'" alt="Property photo '+(i+1)+'"></a>').join('')+'</div>' : ''}
</section><section id="inquiry"><h2>Get in touch</h2>
<p>${escape(listing.ListAgentFullName || site.display_name || brokerage)}<br>${escape(brokerage)}</p>
${preview ? '<p>The inquiry form is available once you publish.</p>' : `<form id="lead">
<label>Name<input name="name" autocomplete="name" maxlength="100" required></label>
<label>Email<input name="email" type="email" autocomplete="email" maxlength="150" required></label>
<label>Phone (optional)<input name="phone" type="tel" autocomplete="tel" maxlength="30"></label>
<label>How can we help?<textarea name="message" maxlength="2000" rows="3"></textarea></label>
<input class="hidden" type="text" name="companyWebsite" tabindex="-1" autocomplete="off" aria-hidden="true">
<button type="submit">Send inquiry</button><p id="result" role="status"></p></form>`}
</section></div></main>
<footer>Listing courtesy of ${escape(brokerage)} · ${escape(listing.OriginatingSystemName || 'MLS')} · Information deemed reliable and subject to change.</footer>
${preview ? '' : `<script nonce="${nonce}">
const endpoint = location.pathname;
function post(action, data) {
 return fetch(endpoint+'/'+action,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data||{})});
}
const viewed = 'idx-view:'+endpoint;
let countView = true;
try { countView = !sessionStorage.getItem(viewed); } catch {}
if(countView) post('view').then(r=>{if(r.ok) sessionStorage.setItem(viewed,'1');}).catch(()=>{});
document.getElementById('share').onclick = async e => {
 try {
  await navigator.clipboard.writeText(location.origin+endpoint);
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
