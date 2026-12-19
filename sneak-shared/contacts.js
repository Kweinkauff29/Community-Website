import { buildTenantListingScope, isListingIdxEligible, applyListingDisplayControls } from './idx-query.js';
import { isAccountEntitled } from './entitlement.js';
import { sendTransactionalEmail } from './email-provider.js';
import { quickSearchSiteKey, websiteSiteKey, trafficRetentionMs, websiteTraffic } from './website-traffic.js';

const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const reply = (data,status=200) => new Response(JSON.stringify(data),{status,headers:{'Content-Type':'application/json','Cache-Control':'no-store'}});
const rows = async statement => (await statement.all()).results || [];
const changes = result => result?.meta?.changes ?? result?.changes ?? 0;

export async function contactsApi(db,accountId,request,canEdit=true) {
 const url=new URL(request.url);
 if(request.method==='PUT') {
  if(!canEdit)return reply({error:'Forbidden'},403);
  let b;try{b=await request.json();}catch{return reply({error:'InvalidJSON'},400);}
  if(!b || typeof b.site_id!=='string' || typeof b.timezone!=='string')return reply({error:'InvalidSettings'},400);
  const site=await db.prepare('SELECT id,site_key FROM sneak_sites WHERE id=? AND account_id=?').bind(b.site_id,accountId).first();
  if(!site)return reply({error:'SiteNotFound'},404);
  if(![b.signup_notifications,b.inquiry_notifications,b.weekly_digest].every(x=>typeof x==='boolean') || !Number.isInteger(b.digest_day)||b.digest_day<0||b.digest_day>6||!Number.isInteger(b.digest_hour)||b.digest_hour<0||b.digest_hour>23||!['off','optional','after_views'].includes(b.popup_mode)||!Number.isInteger(b.popup_after_views)||b.popup_after_views<1||b.popup_after_views>50)return reply({error:'InvalidSettings'},400);
  if ([b.daily_traffic,b.daily_account_recap].some(value => value !== undefined && typeof value !== 'boolean')) return reply({error:'InvalidSettings'},400);
  if (b.daily_traffic && site.site_key !== websiteSiteKey) return reply({error:'WebsiteTrafficUnavailable'},400);
  try{new Intl.DateTimeFormat('en-US',{timeZone:b.timezone}).format();}catch{return reply({error:'InvalidTimezone'},400);}
  await db.prepare(`UPDATE sneak_contact_settings SET signup_notifications=?,inquiry_notifications=?,weekly_digest=?,
    digest_day=?,digest_hour=?,timezone=?,popup_mode=?,popup_after_views=?,
    daily_traffic=COALESCE(?,daily_traffic),daily_account_recap=COALESCE(?,daily_account_recap),
    updated_at=CURRENT_TIMESTAMP WHERE site_id=?`).bind(
      +b.signup_notifications,+b.inquiry_notifications,+b.weekly_digest,b.digest_day,b.digest_hour,b.timezone,
      b.popup_mode,b.popup_after_views,b.daily_traffic === undefined ? null : +b.daily_traffic,
      b.daily_account_recap === undefined ? null : +b.daily_account_recap,b.site_id).run();
  return reply({success:true});
 }
 const contactId=url.searchParams.get('contact');
 if(contactId){
  const contact=await db.prepare('SELECT c.* FROM sneak_contacts c JOIN sneak_sites s ON s.id=c.site_id WHERE c.id=? AND s.account_id=?').bind(contactId,accountId).first();
  if(!contact)return reply({error:'ContactNotFound'},404);
  const inquiries=await rows(db.prepare('SELECT id,listing_key,lead_type,name,email,phone,message,created_at FROM sneak_leads WHERE site_id=? AND lower(trim(email))=? ORDER BY created_at DESC LIMIT 100').bind(contact.site_id,contact.email));
  const activity=await rows(db.prepare(`SELECT e.event_type,e.listing_key,e.created_at,CASE WHEN l.InternetAddressDisplayYN=0 THEN 'Address withheld' ELSE l.UnparsedAddress END AS address FROM sneak_consumer_activity_events e LEFT JOIN sneak_listings l ON l.ListingKey=e.listing_key WHERE e.site_id=? AND e.user_id=? ORDER BY e.created_at DESC LIMIT 100`).bind(contact.site_id,contact.consumer_id||''));
  const logins=await rows(db.prepare('SELECT event_type,created_at FROM sneak_contact_events WHERE site_id=? AND contact_id=? ORDER BY created_at DESC LIMIT 100').bind(contact.site_id,contactId));
  return reply({contact,inquiries,activity,logins});
 }
 const search=(url.searchParams.get('search')||'').trim().slice(0,100);
 const page=Math.max(1,parseInt(url.searchParams.get('page'),10)||1);
 const like='%'+search+'%';
 const total=await db.prepare(`SELECT COUNT(*) total FROM sneak_contacts c JOIN sneak_sites s ON s.id=c.site_id WHERE s.account_id=? AND (c.email LIKE ? OR c.name LIKE ? OR c.phone LIKE ?)`).bind(accountId,like,like,like).first();
 const contacts=await rows(db.prepare(`SELECT c.*,s.site_name,u.last_login_at,u.status AS login_status,(SELECT count(*) FROM sneak_leads l WHERE l.site_id=c.site_id AND lower(trim(l.email))=c.email) inquiry_count FROM sneak_contacts c JOIN sneak_sites s ON s.id=c.site_id LEFT JOIN sneak_consumer_users u ON u.id=c.consumer_id AND u.site_id=c.site_id WHERE s.account_id=? AND (c.email LIKE ? OR c.name LIKE ? OR c.phone LIKE ?) ORDER BY datetime(c.last_activity_at) DESC LIMIT 50 OFFSET ?`).bind(accountId,like,like,like,(page-1)*50));
 const settings=await rows(db.prepare(`SELECT p.*,s.site_name,s.site_key FROM sneak_contact_settings p JOIN sneak_sites s ON s.id=p.site_id WHERE s.account_id=?`).bind(accountId));
 const recipients=await rows(db.prepare("SELECT email FROM sneak_member_users WHERE account_id=? AND role IN ('owner','admin') AND status IN ('active','invited')").bind(accountId));
 const deliveries=await rows(db.prepare(`SELECT d.recipient,d.status,d.attempts,d.last_error,d.sent_at,n.kind,n.created_at FROM sneak_owner_email_deliveries d JOIN sneak_owner_notifications n ON n.id=d.notification_id JOIN sneak_sites s ON s.id=n.site_id WHERE s.account_id=? ORDER BY n.created_at DESC LIMIT 25`).bind(accountId));
 return reply({contacts,total:total?.total||0,page,totalPages:Math.ceil((total?.total||0)/50),settings,recipients:recipients.map(x=>x.email),deliveries});
}

function localParts(date,timeZone){return Object.fromEntries(new Intl.DateTimeFormat('en-CA',{timeZone,year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23'}).formatToParts(date).filter(p=>p.type!=='literal').map(p=>[p.type,Number(p.value)]));}
function zonedTime(year,month,day,hour,timeZone){const target=Date.UTC(year,month-1,day,hour);let guess=target;for(let i=0;i<4;i++){const p=localParts(new Date(guess),timeZone);const observed=Date.UTC(p.year,p.month-1,p.day,p.hour,p.minute,p.second);guess+=target-observed;}return new Date(guess);}
export function weeklyWindow(now,settings){
 const p=localParts(now,settings.timezone);const date=new Date(Date.UTC(p.year,p.month-1,p.day));
 let delta=(date.getUTCDay()-settings.digest_day+7)%7;
 if(delta===0&&p.hour<settings.digest_hour)delta=7;
 date.setUTCDate(date.getUTCDate()-delta);
 const key=date.toISOString().slice(0,10);
 const end=zonedTime(date.getUTCFullYear(),date.getUTCMonth()+1,date.getUTCDate(),settings.digest_hour,settings.timezone);
 date.setUTCDate(date.getUTCDate()-7);
 const start=zonedTime(date.getUTCFullYear(),date.getUTCMonth()+1,date.getUTCDate(),settings.digest_hour,settings.timezone);
 return {key,start:start.toISOString(),end:end.toISOString()};
}

export function dailyWindow(now, timeZone) {
 const {year,month,day} = localParts(now,timeZone);
 const end = zonedTime(year,month,day,0,timeZone);
 const date = new Date(Date.UTC(year,month-1,day-1));
 const start = zonedTime(date.getUTCFullYear(),date.getUTCMonth()+1,date.getUTCDate(),0,timeZone);
 return {key:date.toISOString().slice(0,10),start:start.toISOString(),end:end.toISOString()};
}

async function reportSiteIds(db,site) {
 if (site.site_key !== websiteSiteKey) return [site.id];
 const related = await db.prepare(`SELECT s.id FROM sneak_sites s JOIN sneak_sites primary_site
   ON primary_site.account_id=s.account_id WHERE primary_site.id=? AND s.site_key=?`)
   .bind(site.id,quickSearchSiteKey).first();
 return related ? [site.id,related.id] : [site.id];
}

async function accountRecap(db,siteIds,start,end) {
 return rows(db.prepare(`SELECT c.email, MAX(NULLIF(c.name,'')) AS name,
   MAX(CASE WHEN datetime(u.activated_at)>=datetime(?) AND datetime(u.activated_at)<datetime(?) THEN 1 ELSE 0 END) AS new_account,
   SUM(CASE WHEN u.activated_at IS NULL OR datetime(e.created_at)<>datetime(u.activated_at) THEN 1 ELSE 0 END) AS returning_sign_ins
   FROM sneak_contact_events e JOIN sneak_contacts c ON c.id=e.contact_id AND c.site_id=e.site_id
   JOIN sneak_consumer_users u ON u.id=c.consumer_id AND u.site_id=e.site_id
   WHERE e.site_id IN (?,?) AND e.event_type='login' AND datetime(e.created_at)>=datetime(?)
     AND datetime(e.created_at)<datetime(?) GROUP BY c.email ORDER BY c.email`)
     .bind(start,end,siteIds[0],siteIds[1] ?? siteIds[0],start,end));
}

async function trafficLines(db,site,start,end) {
 if (site.site_key !== websiteSiteKey) return [];
 if (!site.traffic_started_at || Date.parse(site.traffic_started_at) >= Date.parse(end)) {
  return ['Website traffic data is not available for this period.'];
 }
 const {visits,visitors} = await websiteTraffic(db,site.id,start,end);
 const lines = [`Website traffic: ${visits} visits · ${visitors} unique visitors (browsers).`];
 if (Date.parse(site.traffic_started_at) > Date.parse(start)) lines.push('Traffic collection began partway through this period.');
 return lines;
}

export async function weeklyActivity(db,siteId,start,end){
 const contacts=await rows(db.prepare(`SELECT c.id,c.name,c.email,c.consumer_id,
 (SELECT count(*) FROM sneak_contact_events e WHERE e.contact_id=c.id AND e.site_id=c.site_id AND e.event_type='login' AND datetime(e.created_at)>=datetime(?) AND datetime(e.created_at)<datetime(?)) logins,
 (SELECT count(*) FROM sneak_leads l WHERE l.site_id=c.site_id AND lower(trim(l.email))=c.email AND datetime(l.created_at)>=datetime(?) AND datetime(l.created_at)<datetime(?)) inquiries
 FROM sneak_contacts c WHERE c.site_id=? AND (
 EXISTS(SELECT 1 FROM sneak_contact_events e WHERE e.contact_id=c.id AND e.site_id=c.site_id AND datetime(e.created_at)>=datetime(?) AND datetime(e.created_at)<datetime(?)) OR
 EXISTS(SELECT 1 FROM sneak_consumer_activity_events e WHERE e.user_id=c.consumer_id AND e.site_id=c.site_id AND datetime(e.created_at)>=datetime(?) AND datetime(e.created_at)<datetime(?))) ORDER BY c.email`).bind(start,end,start,end,siteId,start,end,start,end));
 const activity=await rows(db.prepare(`SELECT e.user_id,e.event_type,e.listing_key,COUNT(*) AS count,CASE WHEN l.InternetAddressDisplayYN=0 THEN 'Address withheld' ELSE l.UnparsedAddress END AS address FROM sneak_consumer_activity_events e LEFT JOIN sneak_listings l ON l.ListingKey=e.listing_key WHERE e.site_id=? AND datetime(e.created_at)>=datetime(?) AND datetime(e.created_at)<datetime(?) GROUP BY e.user_id,e.event_type,e.listing_key`).bind(siteId,start,end));
 return contacts.map(c=>({...c,activity:activity.filter(e=>e.user_id===c.consumer_id)}));
}

export async function renderOwnerNotification(db,notification,site,env={}){
 const heading=site.site_name||'Your IDX website';
 let subject,lines,propertyUrl;
 if(notification.kind==='weekly'){
  const siteIds=await reportSiteIds(db,site);
  const contactsByEmail=new Map();
  for (const id of siteIds) {
   for (const contact of await weeklyActivity(db,id,notification.period_start,notification.period_end)) {
    const existing=contactsByEmail.get(contact.email);
    if (!existing) contactsByEmail.set(contact.email,contact);
    else {
     existing.logins+=contact.logins;
     existing.inquiries+=contact.inquiries;
     existing.activity.push(...contact.activity);
    }
   }
  }
  const contacts=[...contactsByEmail.values()];
  subject=`Weekly IDX activity — ${heading}`;
  lines=[`${heading}: ${notification.period_start} to ${notification.period_end}`,
   ...await trafficLines(db,site,notification.period_start,notification.period_end),
   `${contacts.length} identified contacts used your IDX site.`,...contacts.flatMap(c=>[`${c.name?c.name+' — ':''}${c.email}: ${c.logins} sign-ins, ${c.inquiries} inquiries`,...c.activity.map(a=>`  ${a.event_type.replaceAll('_',' ')}: ${a.address||a.listing_key||'Saved search/account activity'} (${a.count})`)])];
  if(!contacts.length)lines.push('No identified contact activity this week.');
  lines.push('Website traffic is counted separately from identified IDX activity.');
 }else if(notification.kind==='daily'){
  const contacts=site.daily_account_recap ? await accountRecap(db,await reportSiteIds(db,site),notification.period_start,notification.period_end) : [];
  if (!site.daily_traffic && !contacts.length) return null;
  const format = new Intl.DateTimeFormat('en-US',{dateStyle:'long',timeZone:site.timezone});
  const date = format.format(new Date(notification.period_start));
  subject=`Daily IDX recap — ${heading} — ${date}`;
  lines=[`${heading} · ${date}`];
  if (site.daily_traffic) lines.push(...await trafficLines(db,site,notification.period_start,notification.period_end));
  if (site.daily_account_recap) {
   const newAccounts=contacts.filter(contact=>contact.new_account);
   const returning=contacts.filter(contact=>contact.returning_sign_ins);
   lines.push(`New verified sign-ups: ${newAccounts.length}.`,...newAccounts.map(contact=>contactLabel(contact)));
   lines.push(`Returning sign-ins: ${returning.reduce((total,contact)=>total+contact.returning_sign_ins,0)}.`,
    ...returning.map(contact=>`${contactLabel(contact)} (${contact.returning_sign_ins})`));
  }
 }else if(notification.kind==='signup'){
  const u=await db.prepare('SELECT email FROM sneak_consumer_users WHERE id=? AND site_id=? AND status=\'active\'').bind(notification.reference_id,site.id).first();
  if(!u)return null;
  subject=`New verified IDX contact — ${heading}`;lines=[`${u.email} signed in to ${heading} for the first time.`];
 }else{
  const l=await db.prepare('SELECT * FROM sneak_leads WHERE id=? AND site_id=?').bind(notification.reference_id,site.id).first();if(!l)return null;
  const requestLabels={contact_agent:'Speak with an agent',schedule_tour:'Schedule a tour',property_inquiry:'Learn more about this property',contact:'Contact request',dream:'Dream home request',valuation:'Market analysis request',general:'General contact'};
  subject=`New property inquiry — ${heading}`;
  lines=[`Name: ${l.name}`,`Email: ${l.email}`,`Phone: ${l.phone||'Not supplied'}`,`Request: ${requestLabels[l.lead_type]||l.lead_type}`];
  if(l.listing_key){
   const tenant=await db.prepare('SELECT site_key,scope_type,scope_value FROM sneak_sites WHERE id=?').bind(site.id).first();
   const scope=buildTenantListingScope(tenant||{});
   const raw=scope.valid?await db.prepare(`SELECT * FROM sneak_listings WHERE (ListingKey=? OR ListingId=?) AND ${scope.clause} ORDER BY CASE WHEN ListingKey=? THEN 0 ELSE 1 END LIMIT 1`).bind(l.listing_key,l.listing_key,...scope.binds,l.listing_key).first():null;
   if(isListingIdxEligible(raw)){
    const property=applyListingDisplayControls(raw);
    const locality=[property.City,[property.StateOrProvince,property.PostalCode].filter(Boolean).join(' ')].filter(Boolean).join(', ');
    lines.push(`Property: ${[property.UnparsedAddress||'Address unavailable',locality].filter(Boolean).join(', ')}`);
    if(property.ListingId)lines.push(`MLS #: ${property.ListingId}`);
    if(property.ListPrice!=null)lines.push('Price: '+new Intl.NumberFormat('en-US',{style:'currency',currency:'USD',maximumFractionDigits:0}).format(property.ListPrice));
    const facts=[];
    if(property.BedroomsTotal!=null)facts.push(`${property.BedroomsTotal} beds`);
    const baths=property.BathroomsFull!=null?property.BathroomsFull+(property.BathroomsHalf||0)/2:property.BathroomsTotalInteger;
    if(baths!=null)facts.push(`${baths} baths`);
    if(property.LivingArea>0)facts.push(new Intl.NumberFormat('en-US').format(property.LivingArea)+' sqft');
    if(facts.length)lines.push(facts.join(' · '));
    if(property.StandardStatus)lines.push(`Status: ${property.StandardStatus}`);
    const defaultHost=env.SNEAK_ENV==='staging'?'https://sneak-idx-worker-staging.bonitaspringsrealtors.workers.dev':'https://sneak-idx-worker.bonitaspringsrealtors.workers.dev';
    let host;try{host=new URL(env.SNEAK_SERVING_URL||defaultHost);if(host.protocol!=='https:')host=new URL(defaultHost);}catch{host=new URL(defaultHost);}
    const link=new URL('/portal',host.origin);link.searchParams.set('site',tenant.site_key);link.searchParams.set('ccor_listing',property.ListingKey);propertyUrl=link.href;
    lines.push('View property: '+propertyUrl);
   }else lines.push('Property details are no longer available for this website.',`Listing reference: ${l.listing_key}`);
  }else lines.push('Listing: General contact');
  lines.push(`Message: ${l.message||''}`);
 }
 const dashboard='https://sneak-idx-member.bonitaspringsrealtors.workers.dev/';
 lines.push('Open your Contacts & Email dashboard: '+dashboard);
 return {subject,text:lines.join('\n'),html:`<h2>${escape(subject)}</h2>${lines.filter(l=>l!=='View property: '+propertyUrl).map(l=>`<p>${escape(l)}</p>`).join('')}${propertyUrl?`<p><a href="${escape(propertyUrl)}">View property details</a></p>`:''}<p><a href="${dashboard}">View contacts and activity</a></p>`};
}

const contactLabel = contact => contact.name ? `${contact.name} — ${contact.email}` : contact.email;
const storedDate = value => Date.parse(value.includes('T') ? value : value.replace(' ','T')+'Z');
const notificationEnabled = (site,kind) => {
 if (kind==='signup') return site.signup_notifications;
 if (kind==='inquiry') return site.inquiry_notifications;
 if (kind==='daily') return site.daily_traffic || site.daily_account_recap;
 return site.weekly_digest;
};

// A single synthetic buyer per run. The fixed delivery ID prevents duplicate
// forwards even if the browser resubmits the same inquiry.
async function stagingIxactDelivery(db, env, site, event) {
 const capture = env.SNEAK_IXACT_CAPTURE?.trim().toLowerCase();
 const mailbox = env.SNEAK_STAGING_MAILBOX?.trim().toLowerCase();
 const target = capture === 'preview' ? mailbox?.replace('@','-ixact@') : capture;
 const buyer = env.SNEAK_IXACT_TEST_EMAIL?.trim().toLowerCase();
 if (env.SNEAK_ENV !== 'staging' || !env.SNEAK_STAGING_MAILBOX ||
     !env.SNEAK_STAGING_QA_SITE || site.site_key !== env.SNEAK_STAGING_QA_SITE ||
     event.kind !== 'inquiry' || !buyer || !target ||
     !(capture === 'preview' ? /^[^@+]+\+[^@]+@gmail\.com$/.test(mailbox) : /^i[0-9]+@ixactcontact\.com$/.test(target))) return null;
 const lead = await db.prepare(
  'SELECT email FROM sneak_leads WHERE id=? AND site_id=?'
 ).bind(event.reference_id,site.id).first();
 if (lead?.email.toLowerCase() !== buyer) return null;
 return {email:target,id:'ixact-test-'+site.id+'-'+buyer};
}

export async function processOwnerNotifications({db,env,now=new Date(),dryRun=false,notificationId=null}){
 if(env.OWNER_NOTIFICATIONS_ENABLED!=='true')return {disabled:true};
 const nowIso=now.toISOString();
 if(!dryRun&&!notificationId)await db.prepare('DELETE FROM sneak_lead_rate_limits WHERE expires_at<?').bind(nowIso).run();
 if (!dryRun&&!notificationId) await db.prepare('DELETE FROM sneak_website_visit_buckets WHERE bucket_at<?').bind(now.getTime()-trafficRetentionMs).run();
 const sites=(await rows(db.prepare(`SELECT s.id,s.site_key,s.site_name,p.*,a.status AS account_status,e.status AS entitlement_status,e.grace_until,e.expires_at FROM sneak_sites s JOIN sneak_accounts a ON a.id=s.account_id LEFT JOIN sneak_account_entitlements e ON e.account_id=a.id JOIN sneak_contact_settings p ON p.site_id=s.id WHERE s.status='active' AND a.status='active'`))).filter(s=>isAccountEntitled(s.account_status,s.entitlement_status,s.grace_until,now,s.expires_at));
 for(const site of sites){
  if(notificationId||dryRun)continue;
  const windows=[];
  if(site.weekly_digest) windows.push(['weekly',weeklyWindow(now,site)]);
  if(notificationEnabled(site,'daily')) {
   const period=dailyWindow(now,site.timezone);
   const end=Date.parse(period.end);
   if (now.getTime()-end>=5*60_000 && end>storedDate(site.updated_at)) windows.push(['daily',period]);
  }
  for (const [kind,period] of windows) {
   if(Date.parse(period.end)<storedDate(site.created_at))continue;
   await db.prepare(`INSERT OR IGNORE INTO sneak_owner_notifications(id,site_id,kind,period_start,period_end) VALUES(?,?,?,?,?)`)
    .bind(kind+'_'+site.id+'_'+period.key,site.id,kind,period.start,period.end).run();
  }
 }
 const pending=await rows(db.prepare(`SELECT n.* FROM sneak_owner_notifications n JOIN sneak_sites s ON s.id=n.site_id JOIN sneak_accounts a ON a.id=s.account_id WHERE n.processed_at IS NULL AND (? IS NULL OR n.id=?) AND s.status='active' AND a.status='active' ORDER BY n.created_at LIMIT 100`).bind(notificationId,notificationId));
 for(const n of pending){
  const config=sites.find(s=>s.id===n.site_id);if(!config)continue;
  const enabled=notificationEnabled(config,n.kind);
  const recipients=enabled?await rows(db.prepare(`SELECT DISTINCT lower(u.email) email FROM sneak_member_users u JOIN sneak_sites s ON s.account_id=u.account_id WHERE s.id=? AND u.status IN ('active','invited') AND u.role IN ('owner','admin')`).bind(n.site_id)):[];
  if(enabled&&!recipients.length)continue;
  if(!dryRun){
   const forward = enabled && await stagingIxactDelivery(db,env,config,n);
   if(forward) recipients.push(forward);
   await db.batch([...recipients.map(r=>db.prepare('INSERT OR IGNORE INTO sneak_owner_email_deliveries(id,notification_id,recipient) VALUES(?,?,?)').bind(r.id ?? crypto.randomUUID(),n.id,r.email)),db.prepare('UPDATE sneak_owner_notifications SET processed_at=? WHERE id=?').bind(nowIso,n.id)]);
  }
 }
 const due=await rows(db.prepare(`SELECT d.*,n.site_id,n.kind,n.reference_id,n.period_start,n.period_end FROM sneak_owner_email_deliveries d JOIN sneak_owner_notifications n ON n.id=d.notification_id JOIN sneak_sites s ON s.id=n.site_id JOIN sneak_accounts a ON a.id=s.account_id WHERE (? IS NULL OR n.id=?) AND s.status='active' AND a.status='active' AND d.attempts<5 AND ((d.status IN ('pending','failed') AND (d.next_attempt_at IS NULL OR d.next_attempt_at<=?)) OR (d.status='sending' AND d.claimed_at<?)) ORDER BY n.created_at LIMIT 25`).bind(notificationId,notificationId,nowIso,new Date(now-15*60000).toISOString()));
 const stats={pending:pending.length,due:due.length,sent:0,failed:0,dryRun};
 for(const d of due){
  const site=sites.find(s=>s.id===d.site_id);if(!site)continue;
  const enabled=notificationEnabled(site,d.kind);
  const recipient=await db.prepare(`SELECT u.id FROM sneak_member_users u JOIN sneak_sites s ON s.account_id=u.account_id WHERE s.id=? AND lower(u.email)=? AND u.status IN ('active','invited') AND u.role IN ('owner','admin')`).bind(d.site_id,d.recipient).first();
  const forward = d.id.startsWith('ixact-test-') && await stagingIxactDelivery(db,env,site,d);
  const isIxact = forward && forward.id === d.id && forward.email === d.recipient;
  const content=enabled&&(recipient || isIxact)?await renderOwnerNotification(db,d,site,env):null;
  if(!content){if(!dryRun)await db.prepare("UPDATE sneak_owner_email_deliveries SET status='cancelled',last_error='NotificationNoLongerApplicable' WHERE id=?").bind(d.id).run();continue;}
  if(dryRun)continue;
  const claim=await db.prepare(`UPDATE sneak_owner_email_deliveries SET status='sending',attempts=attempts+1,claimed_at=? WHERE id=? AND attempts=? AND (status IN ('pending','failed') OR (status='sending' AND claimed_at<?))`).bind(nowIso,d.id,d.attempts,new Date(now-15*60000).toISOString()).run();
  if(!changes(claim))continue;
  const copy=site.notification_cc && await db.prepare(`SELECT MIN(recipient) AS first_recipient,
    MAX(CASE WHEN lower(recipient)=lower(?) THEN 1 ELSE 0 END) AS cc_is_recipient
    FROM sneak_owner_email_deliveries WHERE notification_id=?`).bind(site.notification_cc,d.notification_id).first();
  const cc=copy?.first_recipient===d.recipient && !copy.cc_is_recipient ? site.notification_cc : undefined;
  const mailEnv = isIxact ? {...env,SNEAK_STAGING_MAILBOX:forward.email} : env;
  if(isIxact) content.subject = '[STAGING TEST] ' + content.subject;
  const customId = isIxact ? 'ixact-' + d.reference_id : d.id;
  const result=await sendTransactionalEmail(mailEnv,{to:d.recipient,cc,...content,customId});
  await db.prepare(`UPDATE sneak_owner_email_deliveries SET status=?,sent_at=?,provider_message_id=?,last_error=?,next_attempt_at=?,attempts=? WHERE id=?`).bind(result.success?'sent':'failed',result.success?nowIso:null,result.providerMessageId||null,result.errorCode||null,new Date(now.getTime()+Math.min(360,5*2**d.attempts)*60000).toISOString(),result.success||result.retryable?d.attempts+1:5,d.id).run();
  stats[result.success?'sent':'failed']++;
 }
 return stats;
}
