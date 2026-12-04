export const listingPagesMarkup = `
<section id="tab-listing-pages" class="tab-pane" style="display:none">
    <div class="panel">
        <h2>Listing pages</h2>
        <p>Publish a property website from your MLS listing and see how visitors engage.</p>
        <label for="lpSite">IDX site</label><select id="lpSite" class="form-control"></select>
        <p id="lpMessage" role="status" aria-live="polite"></p>
        <form id="lpCreate" hidden>
            <label>Find your listing <input id="lpSearch" class="form-control" placeholder="Address or MLS number" type="search"></label>
            <button type="button" id="lpFind" class="btn btn-secondary">Find listings</button>
            <label>MLS listing <select id="lpListing" aria-label="MLS listing" class="form-control" required></select></label>
            <label>Page address <input id="lpSlug" class="form-control" required maxlength="64" pattern="[a-z0-9]+(-[a-z0-9]+)*"></label>
            <button id="lpDraft" class="btn btn-primary" type="submit">Create draft</button>
        </form>
    </div>
    <div id="lpDashboard" class="panel" hidden>
        <div class="panel-header"><h3>Listing performance</h3>
        <label>Period <select id="lpDays" class="form-control"><option value="30">Last 30 days</option><option value="7">Last 7 days</option></select></label></div>
        <label>Page <select id="lpFilter" class="form-control"><option value="">All pages</option></select></label>
        <div class="grid-cards" id="lpTotals"></div>
        <p class="lp-note">Views count browser-tab visits. Shares count copied links. Inquiries count forms sent from a listing page.</p>
        <div id="lpTrend" class="lp-trend"></div>
        <details><summary>Daily activity</summary><div id="lpDaily" class="table-responsive"></div></details>
    </div>
    <div class="panel"><h3>Your pages</h3>
        <p class="lp-note">Published pages appear as a Property website link on matching listing cards in this site's IDX embeds. To add a link anywhere else, copy the page URL into your website editor.</p>
        <div id="lpPages"></div></div>
</section>
<style>
.idx-start{margin-bottom:22px;background:linear-gradient(135deg,#fff,#eef4fb);border-color:#d6e2f0}
.idx-start h1{font-size:clamp(1.65rem,4vw,2.7rem);margin:0 0 4px}
.idx-launch{display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:10px;margin-top:16px}
.idx-workspace-link{display:grid;gap:5px;align-content:start;text-align:left;min-height:92px;padding:15px;font:inherit;color:var(--text-primary);background:white;border:1px solid var(--border-strong);border-radius:10px;cursor:pointer}
.idx-workspace-link:hover{border-color:var(--accent-primary);background:#f7fbff}
.idx-workspace-link strong{color:var(--accent-primary)}
.idx-workspace-link span{font-size:.82rem;color:var(--text-secondary)}
.idx-section-title{font-size:1rem;margin:0 0 10px}
#lpCreate{display:flex;flex-wrap:wrap;gap:12px;align-items:end}
#lpCreate[hidden],#lpDashboard[hidden]{display:none}
#lpCreate label{flex:1 1 180px;min-width:0}
#lpCreate input,#lpCreate select,#lpSite,#lpFilter{display:block;width:100%;margin:4px 0}
#lpTotals{margin:18px 0 8px;grid-template-columns:repeat(3,minmax(0,1fr))}
.lp-metric{cursor:pointer;text-align:left;font:inherit;color:inherit;min-width:0;border-top:3px solid var(--metric-color)}
.lp-metric[aria-pressed="true"]{outline:2px solid var(--metric-color);outline-offset:-2px}
.lp-metric:focus-visible{outline:3px solid var(--accent-primary)}
.lp-views{--metric-color:#225ca0}.lp-shares{--metric-color:#7854a0}.lp-inquiries{--metric-color:#16765a}
@media(max-width:420px){#lpTotals{gap:5px}#lpTotals .stat-card{padding:8px 5px}#lpTotals .stat-label{font-size:.64rem}#lpTotals .stat-val{font-size:1.2rem}}
.lp-row{padding:16px 0;border-top:1px solid var(--border-subtle);overflow-wrap:anywhere}
.lp-row strong,.lp-row small{display:block}
.lp-actions{display:flex;flex-wrap:wrap;gap:8px;margin:10px 0}
.lp-trend{margin:12px 0 16px}
.lp-bars{display:flex;gap:4px;align-items:end;height:130px;background:var(--bg-surface-elevated);border-bottom:1px solid var(--border-strong);border-radius:6px;padding:8px 6px 0}
.lp-bars span{flex:1;background:var(--metric-color,var(--accent-primary));min-width:0;border-radius:3px 3px 0 0}
.lp-axis{display:flex;justify-content:space-between;font-size:.75rem;color:var(--text-secondary);margin-top:4px}
#lpDashboard label{color:var(--text-secondary);font-size:.85rem}
#lpDashboard summary{cursor:pointer;font-weight:700;color:var(--accent-primary)}
.lp-note,.lp-row small{color:var(--text-secondary)}
.lp-dns{width:100%;font:inherit;padding:8px;margin:6px 0;background:var(--bg-surface);color:var(--text-primary);border:1px solid var(--border-strong);border-radius:6px}
</style>`;

export const listingPagesScript = `
(() => {
 const node = id => document.getElementById('lp'+id);
 const site = node('Site'), days = node('Days'), filter = node('Filter');
 const form = node('Create'), listing = node('Listing'), slug = node('Slug'), message = node('Message');
 const endpoint = '/api/member/listing-pages';
 let data, requestId = 0;
 let activeMetric = 0;
 function params() {
  const p = new URLSearchParams({days:days.value,q:node('Search').value});
  if(site.value) p.set('site',site.value);
  return p;
 }
 async function api(method, body) {
  const response = await fetch(endpoint+'?'+params(), {
   method, ...(body ? {headers:{'Content-Type':'application/json'},body:JSON.stringify(body)} : {})
  });
  const payload = await response.json();
  if(!response.ok) throw Error(payload.message || 'The listing page request failed.');
  return payload;
 }
 function element(tag, text, className) {
  const el = document.createElement(tag);
  if(text != null) el.textContent = text;
  if(className) el.className = className;
  return el;
 }
 function choices(select, values, selected) {
  select.replaceChildren(...values.map(([value,text])=>new Option(text,value)));
  if(values.some(([value])=>value===selected)) select.value=selected;
 }
 function suggest() {
  const row = data?.listings.find(row=>row.ListingKey===listing.value);
  slug.value = row ? (row.InternetAddressDisplayYN===1 && row.UnparsedAddress ? row.UnparsedAddress : 'mls-'+row.ListingId)
    .toLowerCase().replace(/[^a-z0-9]+/g,'-').slice(0,64).replace(/^-|-$/g,'') : '';
 }
 const title = page => page.address || (page.ListingId ? 'MLS #'+page.ListingId : page.slug);
 function paintAnalytics() {
  if(!data?.daily) return;
  const include = id => !filter.value || filter.value === id;
  const byDay = {};
  const totals = [0,0,0];
  for (let offset=data.days-1;offset>=0;offset--) {
   const day = new Date(Date.now()-offset*86400000).toISOString().slice(0,10);
   byDay[day]=[0,0,0];
  }
  for(const row of data.daily) if(include(row.page_id) && byDay[row.day]) {
   byDay[row.day][0]+=row.views; byDay[row.day][1]+=row.shares;
  }
  for(const row of data.inquiries) if(include(row.page_id) && byDay[row.day]) byDay[row.day][2]+=row.count;
  Object.values(byDay).forEach(values=>values.forEach((value,i)=>totals[i]+=value));
  const labels = ['Views','Shares','Inquiries'];
  const activity=Object.entries(byDay);
  const metrics=['lp-views','lp-shares','lp-inquiries'];
  const cards = labels.map((label,i)=>{
   const card=element('button',null,'stat-card lp-metric '+metrics[i]);
   card.type='button';
   card.append(element('div',label,'stat-label'),element('div',totals[i].toLocaleString(),'stat-val'));
   card.onclick=()=>{activeMetric=i;paintTrend();};
   return card;
  });
  node('Totals').replaceChildren(...cards);
  function paintTrend() {
   cards.forEach((card,i)=>card.setAttribute('aria-pressed',String(i===activeMetric)));
   const max=Math.max(1,...activity.map(([,values])=>values[activeMetric]));
   const bars=element('div',null,'lp-bars '+metrics[activeMetric]);
   bars.setAttribute('aria-hidden','true');
   for(const [day,values] of activity) {
    const bar=element('span');
    const value=values[activeMetric];
    bar.title=day+' · '+value+' '+labels[activeMetric].toLowerCase();
    bar.style.height=(value ? Math.max(4,value/max*100) : 0)+'%';
    bars.append(bar);
   }
   const axis=element('div',null,'lp-axis');
   axis.append(element('span',activity[0][0]),element('span',activity.at(-1)[0]));
   node('Trend').replaceChildren(element('strong','Daily '+labels[activeMetric].toLowerCase()),bars,axis);
  }
  paintTrend();
  const table=element('table',null,'table');
  const head=table.createTHead().insertRow();
  ['Date (UTC)',...labels].forEach(label=>head.append(element('th',label)));
  const body=table.createTBody();
  Object.entries(byDay).reverse().forEach(([day,values])=>{
   const row=body.insertRow();
   [day,...values].forEach(value=>row.append(element('td',value)));
  });
  node('Daily').replaceChildren(table);
 }
 function link(text, url) {
  const a=element('a',text,'btn btn-secondary');
  a.href=url; a.target='_blank'; a.rel='noopener';
  return a;
 }
 async function changePage(button, page) {
  button.disabled=true;
  message.textContent='';
  try {
   await api('PUT',{id:page.id,published:!page.published});
   await load();
   message.textContent=page.published?'Page unpublished.':'Listing page published.';
  } catch(error) { message.textContent=error.message; }
  finally { button.disabled=false; }
 }
 function paintPages() {
  const pages=node('Pages');
  pages.replaceChildren();
  if(!data.pages.length) pages.append(element('p','No listing pages yet.'));
  for(const page of data.pages) {
   const row=element('article',null,'lp-row');
   row.append(element('strong',title(page)),element('small',page.published?(page.eligible?'Published':'Unavailable in IDX'):'Draft'));
   const actions=element('div',null,'lp-actions');
   const preview=new URLSearchParams({site:site.value,preview:page.id});
   if(page.eligible) actions.append(link('Preview',endpoint+'?'+preview));
   if(page.published && page.eligible) {
    actions.append(link('Open live page',page.url));
    const copyLink=element('button','Copy page link','btn btn-secondary');
    copyLink.onclick=async()=>{
     try {
      await navigator.clipboard.writeText(page.url);
      message.textContent='Page link copied.';
     } catch {
      const address=row.querySelector('.lp-dns');
      address.closest('details').open=true;
      address.select();
      message.textContent='Copy the selected page link.';
     }
    };
    actions.append(copyLink);
   }
   if(data.writable) {
    const button=element('button',page.published?'Unpublish':'Publish','btn btn-primary');
    button.disabled=!page.published && !page.eligible;
    button.onclick=()=>changePage(button,page);
    actions.append(button);
   }
   row.append(actions);
   if(page.published && page.eligible) {
    const domain=element('details');
    domain.append(element('summary','Use your own domain'),
     element('p','To keep your property domain in the address bar, add a domain you own to Cloudflare. Create a Worker, replace its code with the download below, deploy it, then add your property domain under the Worker’s Settings → Domains & Routes.'),
     link('Download domain Worker',endpoint+'?'+new URLSearchParams({site:site.value,'domain-worker':page.id})),
     element('p','For a simpler setup, use HTTPS forwarding at your registrar. Visitors will land on the hosted page URL below.'));
    const address=element('input',null,'lp-dns');
    address.value=page.url; address.readOnly=true; address.setAttribute('aria-label','Forwarding destination');
    const copy=element('button','Copy destination','btn btn-secondary');
    copy.onclick=async()=>{try {await navigator.clipboard.writeText(page.url);copy.textContent='Copied';}catch{address.select();}};
    domain.append(address,copy);row.append(domain);
   }
   pages.append(row);
  }
 }
 async function load() {
  const id=++requestId;
  message.textContent='Loading listing pages…';
  try {
   const result=await api('GET');
   if(id!==requestId) return;
   data=result;
   choices(site,result.sites.map(s=>[s.id,s.name]),result.siteId);
   form.hidden=!result.writable || !result.siteId;
   node('Dashboard').hidden=!result.pages.length;
   choices(listing,[['','Choose a listing'],...result.listings.map(l=>[l.ListingKey,(l.UnparsedAddress||l.City||'Property')+' · MLS #'+l.ListingId])],listing.value);
   suggest();
   choices(filter,[['','All pages'],...result.pages.map(p=>[p.id,title(p)])],filter.value);
   paintAnalytics(); paintPages();
   message.textContent=!result.siteId?'A site with an active subscription and a listing agent or office is required.':
    result.writable && !result.listings.length?'No eligible listings match your search.':'';
  } catch(error) {
   if(id===requestId) message.textContent=error.message;
  }
 }
 listing.onchange=suggest; site.onchange=()=>{node('Search').value='';load();};
 days.onchange=load; filter.onchange=paintAnalytics; node('Find').onclick=load;
 node('Search').onkeydown=e=>{if(e.key==='Enter'){e.preventDefault();load();}};
 form.onsubmit=async e=>{
  e.preventDefault();
  node('Draft').disabled=true;
  try {
   await api('POST',{listingKey:listing.value,slug:slug.value});
   await load();
   message.textContent='Draft created. Preview it before publishing.';
  } catch(error) {message.textContent=error.message;}
  finally {node('Draft').disabled=false;}
 };
 window.loadListingPages=load;
})();
`;
