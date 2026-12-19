import {test} from 'node:test';
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {readFileSync,readdirSync} from 'node:fs';
import {contactsApi,dailyWindow,weeklyWindow,processOwnerNotifications,renderOwnerNotification} from '../sneak-shared/contacts.js';
import {websiteTraffic} from '../sneak-shared/website-traffic.js';
import {handleInternalMail} from '../sneak-member/mailer.js';
import {contactsDashboardScript} from '../sneak-shared/contacts-ui.js';
import {matchNewListingsForAlert} from '../sneak-alerts/matcher.js';
import alertWorker, {processAlerts} from '../sneak-alerts/worker.js';
import servingWorker, {handleHostedPortal} from '../SneakIDXWorker.js';
function fixture(){
 const sql=new DatabaseSync(':memory:');sql.exec('PRAGMA foreign_keys=ON');
 for(const file of readdirSync(new URL('../migrations/',import.meta.url)).sort())if(file.endsWith('.sql'))sql.exec(readFileSync(new URL('../migrations/'+file,import.meta.url),'utf8'));
 for(const suffix of ['a','b']){
  sql.prepare('INSERT INTO sneak_accounts(id,account_name) VALUES(?,?)').run(suffix,'Team '+suffix);
  sql.prepare('INSERT INTO sneak_account_entitlements(account_id,status) VALUES(?,?)').run(suffix,'active');
  sql.prepare('INSERT INTO sneak_sites(id,account_id,site_key,site_name) VALUES(?,?,?,?)').run(suffix,suffix,suffix,'Site '+suffix);
  sql.prepare('INSERT INTO sneak_member_users(id,account_id,email,status) VALUES(?,?,?,?)').run(suffix,suffix,suffix+'@example.com','active');
 }
 const db={prepare(query){let values=[];const stmt={bind(...args){values=args;return stmt;},async first(){return sql.prepare(query).get(...values)||null;},async all(){return {results:sql.prepare(query).all(...values)};},async run(){const r=sql.prepare(query).run(...values);return {meta:{changes:Number(r.changes)}};}};return stmt;},async batch(statements){sql.exec('BEGIN');try{const out=[];for(const s of statements)out.push(await s.run());sql.exec('COMMIT');return out;}catch(e){sql.exec('ROLLBACK');throw e;}}};
 return {sql,db};
}
function inquiry(sql,id='l1',site='a',email='buyer@example.com'){sql.prepare("INSERT INTO sneak_leads(id,site_id,name,email,message,lead_type) VALUES(?,?,?,?,?,'schedule_tour')").run(id,site,'Buyer',email,'Please show me the home');}
function login(sql,id='u1',site='a',email='buyer@example.com'){sql.prepare('INSERT INTO sneak_consumer_users(id,site_id,email) VALUES(?,?,?)').run(id,site,email);sql.prepare("UPDATE sneak_consumer_users SET status='active',activated_at='2026-09-25T10:00:00Z',last_login_at='2026-09-25T10:00:00Z' WHERE id=?").run(id);}
const env={OWNER_NOTIFICATIONS_ENABLED:'true',SNEAK_MAILER_SECRET:'test-secret',MAILER:{fetch:async()=>Response.json({success:true,providerMessageId:'123'})}};
test('serving and alerts entry modules export only their Worker handlers', async () => {
 const entries = await Promise.all([import('../sneak-idx-entry.js'), import('../sneak-alerts/entry.js')]);
 for (const entry of entries) {
  assert.deepEqual(Object.keys(entry), ['default']);
  assert.equal(typeof entry.default.fetch, 'function');
 }
 assert.equal(typeof entries[1].default.scheduled, 'function');
});
test('canonical migration and triggers merge inquiries with verified login only within a tenant',()=>{
 const {sql}=fixture();try{inquiry(sql);login(sql);login(sql,'u2','b');
 assert.equal(sql.prepare('SELECT count(*) n FROM sneak_contacts').get().n,2);
 const c=sql.prepare("SELECT * FROM sneak_contacts WHERE site_id='a'").get();assert.equal(c.consumer_id,'u1');assert.equal(c.name,'Buyer');
 sql.exec("UPDATE sneak_consumer_users SET last_login_at='2026-09-25T11:00:00Z' WHERE id='u1'");
 assert.equal(sql.prepare("SELECT count(*) n FROM sneak_owner_notifications WHERE kind='signup' AND site_id='a'").get().n,1);
 assert.equal(sql.prepare("SELECT count(*) n FROM sneak_contact_events WHERE event_type='login' AND site_id='a'").get().n,2);
 assert.deepEqual(sql.prepare('PRAGMA foreign_key_check').all(),[]);
 }finally{sql.close();}
});
test('contacts API isolates details/settings and blocks viewer writes',async()=>{
 const {sql,db}=fixture();try{inquiry(sql);login(sql);login(sql,'u2','b');
 let res=await contactsApi(db,'a',new Request('https://member/api/member/contacts'));assert.equal(res.status,200);let data=await res.json();assert.equal(data.contacts.length,1);assert.deepEqual(data.recipients,['a@example.com']);
 const other=sql.prepare("SELECT id FROM sneak_contacts WHERE site_id='b'").get().id;
 assert.equal((await contactsApi(db,'a',new Request('https://member/api/member/contacts?contact='+other))).status,404);
 const payload={site_id:'b',signup_notifications:true,inquiry_notifications:true,weekly_digest:true,digest_day:5,digest_hour:17,timezone:'America/New_York',popup_mode:'after_views',popup_after_views:3};
 const put=()=>new Request('https://member/api/member/contacts',{method:'PUT',body:JSON.stringify(payload)});
 assert.equal((await contactsApi(db,'a',put())).status,404);payload.site_id='a';assert.equal((await contactsApi(db,'a',put(),false)).status,403);
 assert.equal((await contactsApi(db,'a',put())).status,200);payload.timezone='Bogus/Zone';assert.equal((await contactsApi(db,'a',put())).status,400);
 assert.equal((await contactsApi(db,'a',new Request('https://member/api/member/contacts',{method:'PUT',body:'null'}))).status,400);
 }finally{sql.close();}
});
test('weekly scheduling uses customer timezone across DST and does not run early',()=>{
 const settings={timezone:'America/New_York',digest_day:5,digest_hour:17};
 assert.equal(weeklyWindow(new Date('2026-09-25T20:59:00Z'),settings).end,'2026-09-18T21:00:00.000Z');
 const w=weeklyWindow(new Date('2026-11-06T22:01:00Z'),settings);
 assert.equal(w.end,'2026-11-06T22:00:00.000Z');assert.equal(w.start,'2026-10-30T21:00:00.000Z');
});
test('website visits include anonymous browsers and deduplicate visits within the report',async()=>{
 const {sql,db}=fixture();
 try {
  sql.exec("UPDATE sneak_sites SET site_key='ursula-weinkauff' WHERE id='a'");
  const endpoint='https://idx.example/idx/v1/website-visit';
  const post=(browser,session,origin='https://ursulaweinkauff.com',extra={})=>servingWorker.fetch(
   new Request(endpoint,{method:'POST',headers:{Origin:origin,...extra},body:browser+':'+session}),{DB:db});
  const browser=crypto.randomUUID(), session=crypto.randomUUID();
  assert.equal((await post(browser,session,'https://unrelated.example')).status,403);
  assert.equal((await post('invalid',session)).status,400);
  assert.equal((await post(crypto.randomUUID(),session,undefined,{'Sec-GPC':'1'})).status,204);
  assert.equal((await post(browser,session)).status,204);
  assert.equal((await post(browser,session)).status,204);
  for (const origin of ['https://focus-realestate.com', 'https://www.focus-realestate.com']) {
   const response = await post(browser,session,origin);
   assert.equal(response.status,204);
   assert.equal(response.headers.get('Access-Control-Allow-Origin'),origin);
  }
  assert.equal((await post(crypto.randomUUID(),session,'https://www.focus-realestate.com',{'DNT':'1'})).status,204);
  await post(browser,crypto.randomUUID());
  await post(crypto.randomUUID(),crypto.randomUUID());
  const totals=await websiteTraffic(db,'a',new Date(Date.now()-86_400_000).toISOString(),new Date(Date.now()+86_400_000).toISOString());
  assert.deepEqual({...totals},{visits:3,visitors:2});
 } finally {sql.close();}
});

test('end-of-day recap distinguishes verified sign-ups and returning sign-ins across the website keys',async()=>{
 const {sql,db}=fixture();
 try {
  const period=dailyWindow(new Date('2026-11-02T05:05:00Z'),'America/New_York');
  assert.equal(period.start,'2026-11-01T04:00:00.000Z');
  assert.equal(period.end,'2026-11-02T05:00:00.000Z');
  sql.exec("UPDATE sneak_sites SET site_key='ursula-weinkauff' WHERE id='a'");
  sql.exec("INSERT INTO sneak_sites(id,account_id,site_key,site_name) VALUES('quick','a','ursulaweinkauff-com','Quick Search')");
  login(sql,'old','quick','returning@example.com');
  login(sql,'outside','b','outside@example.com');
  sql.exec("INSERT INTO sneak_consumer_users(id,site_id,email) VALUES('new','a','new@example.com')");
  sql.exec("UPDATE sneak_consumer_users SET status='active',activated_at='2026-11-02T04:45:00Z',last_login_at='2026-11-02T04:45:00Z' WHERE id='new'");
  sql.exec("UPDATE sneak_consumer_users SET last_login_at='2026-11-02T04:46:00Z' WHERE id IN ('old','outside')");
  const notification={kind:'daily',period_start:period.start,period_end:period.end};
  const site={id:'a',site_key:'ursula-weinkauff',site_name:'A',timezone:'America/New_York',daily_account_recap:1};
  const message=await renderOwnerNotification(db,notification,site);
  assert.match(message.text,/New verified sign-ups: 1\.\nnew@example.com/);
  assert.match(message.text,/Returning sign-ins: 1\.\nreturning@example.com/);
  assert.doesNotMatch(message.text,/outside@example.com/);
  assert.equal(await renderOwnerNotification(db,{...notification,period_start:'2026-11-03T05:00:00Z',period_end:'2026-11-04T05:00:00Z'},site),null);
 } finally {sql.close();}
});
test('delivery outbox sends once, retries transient failure and respects settings changes',async()=>{
 const {sql,db}=fixture();try{
 sql.exec("UPDATE sneak_contact_settings SET weekly_digest=0");
 sql.exec("UPDATE sneak_contact_settings SET notification_cc='cc@example.com' WHERE site_id='a'");
 inquiry(sql);login(sql);
 const now=new Date('2026-09-25T15:00:00Z');let sent=[];
 const testEnv={...env,MAILER:{fetch:async(url,opts)=>{sent.push(JSON.parse(opts.body));return Response.json({success:true,providerMessageId:'123'});}}};
 const result=await processOwnerNotifications({db,env:testEnv,now});assert.equal(result.sent,2);assert.ok(sent.every(x=>x.to==='a@example.com' && x.cc==='cc@example.com'));
 assert.equal((await processOwnerNotifications({db,env:testEnv,now})).sent,0);
 inquiry(sql,'l2');const failure={...env,MAILER:{fetch:async()=>Response.json({success:false,retryable:true,errorCode:'Temporary'})}};
 assert.equal((await processOwnerNotifications({db,env:failure,now})).failed,1);
 assert.equal((await processOwnerNotifications({db,env:testEnv,now})).sent,0);
 sql.exec("UPDATE sneak_contact_settings SET inquiry_notifications=0 WHERE site_id='a'");
 await processOwnerNotifications({db,env:testEnv,now:new Date('2026-09-25T15:06:00Z')});
 assert.equal(sql.prepare("SELECT status FROM sneak_owner_email_deliveries WHERE notification_id='inquiry_l2'").get().status,'cancelled');
 }finally{sql.close();}
});
test('weekly summaries include scoped activity, conceal withheld addresses, escape contact names',async()=>{
 const {sql,db}=fixture();try{inquiry(sql);login(sql);login(sql,'u2','b');
 sql.exec("INSERT INTO sneak_listings(ListingKey,UnparsedAddress,InternetAddressDisplayYN) VALUES('home1','Private address',0)");
 sql.exec("INSERT INTO sneak_consumer_activity_events(id,site_id,user_id,event_type,listing_key,created_at) VALUES('v1','a','u1','listing_view','home1','2026-09-25T11:00:00Z'),('v2','b','u2','listing_view','home1','2026-09-25T11:00:00Z')");
 sql.exec("UPDATE sneak_contacts SET name='<script>bad</script>' WHERE site_id='a'");
 const msg=await renderOwnerNotification(db,{kind:'weekly',period_start:'2026-09-25T00:00:00Z',period_end:'2026-09-26T00:00:00Z'},{id:'a',site_name:'A'});
 assert.match(msg.text,/1 identified contacts/);assert.match(msg.text,/Address withheld/);assert.doesNotMatch(msg.text,/Private address/);assert.doesNotMatch(msg.html,/<script>/);assert.match(msg.html,/&lt;script&gt;/);
 }finally{sql.close();}
});
test('shared mailer rejects unauthenticated and invalid messages; dashboard script parses',async()=>{
 assert.equal((await handleInternalMail(new Request('https://mailer/internal/email',{method:'POST',body:'{}'}),{SNEAK_MAILER_SECRET:'test'})).status,401);
 assert.equal((await handleInternalMail(new Request('https://mailer/internal/email',{method:'POST',headers:{Authorization:'Bearer test'},body:'null'}),{SNEAK_MAILER_SECRET:'test'})).status,400);
 assert.doesNotThrow(()=>new Function(contactsDashboardScript()));
});
test('secure hosted portal enforces entitlement and strips handoff code from top URL',async()=>{
 const {sql,db}=fixture();try{
 const e={DB:db,SNEAK_SIGNING_SECRET:'a-long-enough-test-signing-secret'};
 const res=await handleHostedPortal(new Request('https://idx.example/portal?site=a&signin=1&auth_code=one-use'),e);assert.equal(res.status,200);const html=await res.text();assert.match(html,/history.replaceState/);assert.match(html,/auth_code=one-use/);assert.equal(res.headers.get('Referrer-Policy'),'no-referrer');
 sql.exec("UPDATE sneak_account_entitlements SET status='canceled' WHERE account_id='a'");
 assert.equal((await handleHostedPortal(new Request('https://idx.example/portal?site=a'),e)).status,403);
 }finally{sql.close();}
});

test('publisher sessions can edit only their site and stale writes cannot disclose drafts',async()=>{
 const {default:worker}=await import('../sneak-member/worker.js');
 const {createMemberSession}=await import('../sneak-member/auth.js');
 const {sql,db}=fixture();
 try {
  sql.prepare("UPDATE sneak_member_users SET role='publisher' WHERE id='a'").run();
  const token=await createMemberSession(db,'a','a',3600);
  const headers={Host:'member.example',Origin:'https://member.example',Cookie:'__Host-sneak_member_session='+token};
  const request=(path,options={},site='a')=>worker.fetch(new Request('https://member.example'+path, {
   headers,...options
  }),{DB:db,SNEAK_PUBLISH_SITE:site});
  const article={id:crypto.randomUUID(),kind:'newsletter',title:'April',date:'2026-04-01',body:'Public copy'};
  const save=(revision,action,body=article.body)=>request('/api/member/posts',{
   method:'PUT',body:JSON.stringify({...article,revision,action,body})
  });
  assert.equal((await request('/api/member/contacts')).status,403);
  assert.equal((await request('/api/member/posts',{},'b')).status,403);
  assert.equal((await save(0,'publish')).status,200);
  assert.equal((await save(1,'draft','Private changes')).status,200);
  assert.equal((await save(1,'publish','Stale')).status,409);
  assert.deepEqual(await (await request('/published-posts')).json(),[article]);
  assert.equal((await save(2,'unpublish')).status,200);
  assert.deepEqual(await (await request('/published-posts')).json(),[]);
 } finally {sql.close();}
});

test('member route uses owner role from the verified session to authorize settings writes',async()=>{
 const {default:worker}=await import('../sneak-member/worker.js');const {sha256Hex}=await import('../sneak-member/auth.js');
 const {sql,db}=fixture();try{
 const token='owner-session-token-for-this-test-only-123';const now=new Date().toISOString();
 sql.prepare('INSERT INTO sneak_member_sessions(id,user_id,account_id,token_hash,created_at,expires_at) VALUES(?,?,?,?,?,?)').run('session','a','a',await sha256Hex(token),now,'2099-01-01T00:00:00Z');
 const req=new Request('https://member.example/api/member/contacts',{method:'PUT',headers:{Host:'member.example',Origin:'https://member.example',Cookie:'__Host-sneak_member_session='+token,'Content-Type':'application/json'},body:JSON.stringify({site_id:'a',signup_notifications:true,inquiry_notifications:true,weekly_digest:true,digest_day:5,digest_hour:17,timezone:'America/New_York',popup_mode:'after_views',popup_after_views:3})});
 const res=await worker.fetch(req,{DB:db});assert.equal(res.status,200,await res.text());
 }finally{sql.close();}
});
test('lead endpoint validates fields, stores inquiries and rate limits before creating excess notifications',async()=>{
 const {default:worker}=await import('../SneakIDXWorker.js');const {sql,db}=fixture();try{
 const notified=[];const env={DB:db,SNEAK_SIGNING_SECRET:'a-long-enough-test-signing-secret',SNEAK_ENV:'production',OWNER_NOTIFIER:{dispatch:async id=>notified.push(id)}};
 const portal=await handleHostedPortal(new Request('https://idx.example/portal?site=a'),env);
 const html=await portal.text();const src=html.match(/<iframe src="([^"]+)/)[1].replaceAll('&amp;','&');const token=new URL(src).searchParams.get('session');
 const post=body=>worker.fetch(new Request('https://idx.example/idx/v1/lead?site=a',{method:'POST',headers:{Authorization:'Bearer '+token,'Content-Type':'application/json','CF-Connecting-IP':'192.0.2.1'},body:JSON.stringify(body)}),env,{});
 assert.equal((await post({name:123,email:'buyer@example.com'})).status,400);
 assert.equal((await post({companyWebsite:'bot.example'})).status,201);
 for(let i=0;i<10;i++)assert.equal((await post({name:'Buyer',email:'buyer@example.com',message:'Tour please'})).status,201);
 assert.equal((await post({name:'Buyer',email:'buyer@example.com'})).status,429);
 assert.equal(sql.prepare('SELECT count(*) n FROM sneak_leads').get().n,10);assert.equal(notified.length,10);assert.ok(notified.every(id=>sql.prepare('SELECT id FROM sneak_owner_notifications WHERE id=?').get(id)));
 }finally{sql.close();}
});
test('Mailjet validation mode never reports a delivered email',async t=>{
 const {sendTransactionalEmail}=await import('../sneak-shared/email-provider.js');let payload;
 t.mock.method(globalThis,'fetch',async(url,options)=>{payload=JSON.parse(options.body);return Response.json({Messages:[{Status:'success'}]});});
 const result=await sendTransactionalEmail({MAILJET_API_KEY:'test',MAILJET_SECRET_KEY:'test'},{to:'qa@example.com',subject:'Validate configuration',html:'<p>Test</p>',sandbox:true});
 assert.equal(payload.SandboxMode,true);assert.equal(result.validated,true);assert.equal(result.success,false);assert.equal(result.status,'validated');
});

test('local staging completes buyer sign-in, saved searches, alerts and lead delivery', async () => {
 const { default: worker } = await import('../sneak-consumer/worker.js');
 const { sql, db } = fixture();
 const emails = [];
 const origin = 'https://consumer.example';
 const portalOrigin = 'https://idx.example';
 const authEnv = {
  DB: db, SNEAK_ENV: 'staging', CONSUMER_AUTH_ENABLED: 'true', EMAIL_ALERTS_ENABLED: 'true',
  SNEAK_SERVING_URL: 'https://idx.example', CONSUMER_WORKER_URL: origin,
  SNEAK_MAILER_SECRET: 'test',
  MAILER: { fetch: async (_url, opts) => {
   emails.push(JSON.parse(opts.body));
   return Response.json({ success: true, providerMessageId: '123' });
  } },
 };
 const request = (path, options) => worker.fetch(new Request(new URL(path, origin), options), authEnv);
 const hosted = (path, options) => servingWorker.fetch(new Request(new URL(path, portalOrigin), options), {
  DB: db, SNEAK_ENV: 'staging', SNEAK_SIGNING_SECRET: 'test-fixture-signing-secret',
  BUYER_AUTH: { fetch: req => worker.fetch(req, authEnv) },
  OWNER_NOTIFIER: {
   dispatch: notificationId => processOwnerNotifications({
    db, env: {...authEnv, OWNER_NOTIFICATIONS_ENABLED: 'true'}, notificationId,
   }),
  },
 });
 const authenticated = (token, method = 'GET', body) => ({
  method, headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
  body: body ? JSON.stringify(body) : undefined,
 });
 async function signIn() {
  const mail = await request('/api/consumer/auth/magic-link', {
   method: 'POST', headers: { 'Content-Type': 'application/json' },
   body: JSON.stringify({ site: 'a', email: 'newbuyer@example.com', returnUrl: 'https://idx.example/portal/a' }),
  });
  assert.equal(mail.status, 200);
  assert.equal((await mail.json()).success, true);
  const url = new URL(emails.at(-1).text.match(/https:\/\/idx\.example\/\S+/)[0]);
  assert.equal(url.pathname, '/portal/a/sign-in');
  const token = url.searchParams.get('token');
  const preview = await hosted(url);
  assert.equal(preview.status, 200);
  const confirmation = await preview.text();
  assert.match(confirmation, /Site a/);
  assert.match(confirmation, /action="\/portal\/a\/sign-in"/);
  assert.equal((await hosted(url, { method: 'HEAD' })).status, 200);
  const post = { method: 'POST', headers: { Origin: portalOrigin }, body: new URLSearchParams({ token }) };
  assert.equal((await hosted('/portal/b/sign-in', post)).status, 401);
  assert.equal((await hosted(url.pathname, { ...post, headers: { Origin: origin } })).status, 401);
  assert.equal(sql.prepare('SELECT used_at FROM sneak_consumer_magic_links ORDER BY created_at DESC LIMIT 1').get().used_at, null);
  const confirm = () => hosted(url.pathname, post);
  const redirect = await confirm();
  assert.equal(redirect.status, 303);
  assert.equal((await confirm()).status, 401);
  const destination = new URL(redirect.headers.get('Location'));
  assert.equal(destination.origin, 'https://idx.example');
  assert.equal(destination.pathname, '/portal/a');
  const page = await hosted(destination);
  assert.equal(page.status, 200);
  assert.match(await page.text(), /Property Search \| Site a/);
  const code = destination.searchParams.get('auth_code');
  const exchange = () => request('/api/consumer/auth/exchange', {
   method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ code, site: 'a' }),
  });
  const signedIn = await exchange();
  assert.equal(signedIn.status, 200);
  assert.equal((await exchange()).status, 401);
  return signedIn.json();
 }
 try {
  sql.prepare("INSERT INTO sneak_listings (ListingKey, InternetEntireListingDisplayYN, StandardStatus) VALUES ('qa-house', 1, 'Active')").run();
  const initial = await signIn();
  assert.equal(initial.user.email, 'newbuyer@example.com');
  assert.equal((await request('/api/consumer/favorites', authenticated(initial.consumerSession, 'POST', { site: 'a', listingKey: 'qa-house' }))).status, 200);
  const searches = '/api/consumer/saved-searches';
  const createdSearch = await request(searches, authenticated(initial.consumerSession, 'POST', {
   site: 'a', name: 'Staging Naples homes',
   state: {version: 1, search: {q: 'Naples', propertyType: 'sale', beds: 3}},
  }));
  assert.equal(createdSearch.status, 200);
  const searchId = (await createdSearch.json()).savedSearch.id;
  assert.equal((await request('/api/consumer/auth/logout', authenticated(initial.consumerSession, 'POST'))).status, 200);
  assert.equal((await request('/api/consumer/auth/me?site=a', authenticated(initial.consumerSession))).status, 401);
  const returning = await signIn();
  assert.equal(returning.user.id, initial.user.id);
  assert.notEqual(returning.consumerSession, initial.consumerSession);
  const list = () => request('/api/consumer/favorites?site=a', authenticated(returning.consumerSession));
  assert.equal((await (await list()).json()).favorites[0].listingKey, 'qa-house');
  const saved = await request(searches + '?site=a', authenticated(returning.consumerSession));
  assert.equal(saved.status, 200);
  const savedSearch = (await saved.json()).savedSearches.find(item => item.id === searchId);
  assert.equal(savedSearch.state.search.q, 'Naples');
  assert.equal(savedSearch.state.search.beds, 3);
  assert.equal((await request('/api/consumer/favorites?site=a', authenticated(returning.consumerSession, 'DELETE'))).status, 200);
  assert.deepEqual((await (await list()).json()).favorites, []);

  const preferencePath = `${searches}/${searchId}/alert?site=a`;
  const enableAlerts = async frequency => {
   const result = await request(preferencePath, authenticated(returning.consumerSession, 'PUT', {
    site: 'a', frequency, timezone: 'UTC',
   }));
   assert.equal(result.status, 200);
   assert.equal((await result.json()).alert.frequency, frequency);
  };
  const addMatchingListing = key => sql.prepare(`
   INSERT INTO sneak_listings
   (ListingKey, ListingId, City, PropertyType, BedroomsTotal,
    StandardStatus, InternetEntireListingDisplayYN, ModificationTimestamp)
   VALUES (?, ?, 'Naples', 'Residential', 3, 'Active', 1, ?)
  `).run(key, key, new Date(Date.now() + 5000).toISOString());
  const alertMessages = [];
  const alertOrigin = 'https://alerts.example';
  const alertEnv = {
   DB: db, SNEAK_ENV: 'staging', EMAIL_ALERTS_ENABLED: 'true',
   ALERTS_WORKER_URL: alertOrigin, SNEAK_SERVING_URL: portalOrigin,
   SNEAK_ALERT_UNSUBSCRIBE_SECRET: 'fixture-alert-signing-secret',
   ALERT_MAILER: {send: async message => {
    alertMessages.push(message);
    return {success: true, status: 'sent', provider: 'test', providerMessageId: 'captured-alert'};
   }},
  };
  const afternoon = new Date();
  afternoon.setUTCHours(15, 0, 0, 0);
  if (afternoon < new Date()) afternoon.setUTCDate(afternoon.getUTCDate() + 1);
  const deliverAlerts = () => processAlerts({db, env: alertEnv, now: afternoon});
  for (const frequency of ['asap', 'daily']) {
   await enableAlerts(frequency);
   addMatchingListing('qa-match-' + frequency);
   assert.equal((await deliverAlerts()).emailsSent, 1);
   assert.equal((await deliverAlerts()).emailsSent, 0);
   assert.equal(alertMessages.at(-1).to, initial.user.email);
   assert.match(alertMessages.at(-1).text, /1 new matching properties/);
  }
  assert.equal(alertMessages.length, 2);
  const unsubscribe = new URL(alertMessages.at(-1).text.match(/https:\/\/alerts\.example\/\S+/)[0]);
  assert.equal((await alertWorker.fetch(new Request(unsubscribe), alertEnv)).status, 200);
  assert.equal((await (await request(preferencePath, authenticated(returning.consumerSession))).json()).alert.enabled, true);
  const unsubscribeResponse = await alertWorker.fetch(new Request(unsubscribe, {
   method: 'POST', headers: {Origin: alertOrigin},
   body: new URLSearchParams({token: unsubscribe.searchParams.get('token')}),
  }), alertEnv);
  assert.equal(unsubscribeResponse.status, 200);
  assert.equal((await (await request(preferencePath, authenticated(returning.consumerSession))).json()).alert.enabled, false);

  const portal = await hosted('/portal/a');
  const frameSrc = (await portal.text()).match(/<iframe src="([^"]+)/)[1].replaceAll('&amp;', '&');
  const embedSession = new URL(frameSrc).searchParams.get('session');
  const consent = 'Contact consent: I agree to be contacted about this request.';
  const lead = await hosted('/idx/v1/lead?site=a', authenticated(embedSession, 'POST', {
   name: 'Staging Buyer', email: initial.user.email, message: consent + '\nI would like a tour.',
   listingKey: 'qa-match-asap', leadType: 'schedule_tour',
  }));
  assert.equal(lead.status, 201);
  const {leadId} = await lead.json();
  const storedLead = sql.prepare('SELECT message, listing_key FROM sneak_leads WHERE id=?').get(leadId);
  assert.equal(storedLead.listing_key, 'qa-match-asap');
  assert.ok(storedLead.message.startsWith(consent));
  assert.equal(emails.at(-1).to, 'a@example.com');
  assert.match(emails.at(-1).text, /I would like a tour/);
  const delivery = sql.prepare('SELECT status FROM sneak_owner_email_deliveries WHERE notification_id=?').get('inquiry_' + leadId);
  assert.equal(delivery.status, 'sent');
  assert.equal(sql.prepare("SELECT count(*) n FROM sneak_owner_notifications WHERE kind='signup'").get().n, 1);
  assert.equal(sql.prepare('SELECT count(*) n FROM sneak_contacts').get().n, 1);
 } finally { sql.close(); }
});

test('consumer health recognizes the configured mailer service without exposing secrets',async()=>{
 const {default:worker}=await import('../sneak-consumer/worker.js');
 const response=await worker.fetch(new Request('https://consumer.example/api/consumer/version'),{MAILER:{},SNEAK_MAILER_SECRET:'private-secret',CONSUMER_AUTH_ENABLED:'true'});
 const body=await response.json();assert.equal(body.emailProviderConfigured,true);assert.equal(body.authEnabled,true);assert.doesNotMatch(JSON.stringify(body),/private-secret/);
});

test('platform BCC applies to direct and relayed mail without changing primary recipients',async t=>{
 const {sendTransactionalEmail}=await import('../sneak-shared/email-provider.js');const messages=[];
 t.mock.method(globalThis,'fetch',async(url,options)=>{messages.push(JSON.parse(options.body).Messages[0]);return Response.json({Messages:[{Status:'success',To:[{MessageID:'123'}]}]});});
 const sendingEnv={MAILJET_API_KEY:'test',MAILJET_SECRET_KEY:'test',EMAIL_BCC:'tech@berealtors.org',SNEAK_MAILER_SECRET:'test-relay'};
 const message={to:'buyer@example.com',subject:'Sign-in link',html:'<p>Sign in</p>'};
 assert.equal((await sendTransactionalEmail(sendingEnv,message)).success,true);
 const relayEnv={SNEAK_MAILER_SECRET:'test-relay',MAILER:{fetch:(url,options)=>handleInternalMail(new Request(url,options),sendingEnv)}};
 assert.equal((await sendTransactionalEmail(relayEnv,message)).success,true);
 for(const payload of messages){assert.deepEqual(payload.To,[{Email:'buyer@example.com'}]);assert.deepEqual(payload.Bcc,[{Email:'tech@berealtors.org'}]);assert.equal(payload.Cc,undefined);}
 await sendTransactionalEmail(sendingEnv,{...message,to:'TECH@berealtors.org'});assert.equal(messages.at(-1).Bcc,undefined);
 await sendTransactionalEmail({...sendingEnv,EMAIL_BCC:''},message);assert.equal(messages.at(-1).Bcc,undefined);
});

test('staging mail reaches only the configured test inbox and omits copies', async t => {
 const {sendTransactionalEmail} = await import('../sneak-shared/email-provider.js');
 const requests = [];
 t.mock.method(globalThis, 'fetch', async (_url, options) => {
  requests.push(JSON.parse(options.body).Messages[0]);
  return Response.json({Messages:[{Status:'success',To:[{MessageID:'123'}]}]});
 });
 const stage = {
  SNEAK_ENV:'staging', SNEAK_STAGING_MAILBOX:'qa@example.com',
  MAILJET_API_KEY:'test', MAILJET_SECRET_KEY:'test', EMAIL_BCC:'monitor@example.com',
 };
 const message = {subject:'QA',html:'<p>QA</p>',cc:'copy@example.com'};
 assert.equal((await sendTransactionalEmail(stage,{...message,to:'other@example.com'})).errorCode,'StagingRecipientRestricted');
 assert.equal(requests.length,0);
 assert.equal((await sendTransactionalEmail(stage,{...message,to:'qa@example.com'})).success,true);
 assert.deepEqual(requests[0].To,[{Email:'qa@example.com'}]);
 assert.equal(requests[0].Cc,undefined);
 assert.equal(requests[0].Bcc,undefined);
});

test('property inquiries resolve listing details and links, including MLS-ID references',async()=>{
 const {sql,db}=fixture();try{
 inquiry(sql);sql.exec("INSERT INTO sneak_listings(ListingKey,ListingId,UnparsedAddress,City,StateOrProvince,PostalCode,ListPrice,BedroomsTotal,BathroomsTotalInteger,LivingArea,StandardStatus) VALUES('internal-key','226028872','15054 Cuberra LN','BONITA SPRINGS','FL','34135',949900,3,3,2486,'Active')");
 for(const key of ['internal-key','226028872']){
 sql.prepare("UPDATE sneak_leads SET listing_key=?,lead_type='contact_agent',message='<script>test</script>' WHERE id='l1'").run(key);
 const mail=await renderOwnerNotification(db,{kind:'inquiry',reference_id:'l1'},{id:'a',site_name:'Ursula'});
 assert.match(mail.text,/15054 Cuberra LN, BONITA SPRINGS, FL 34135/);assert.match(mail.text,/MLS #: 226028872/);assert.match(mail.text,/Price: \$949,900/);assert.match(mail.text,/3 beds · 3 baths · 2,486 sqft/);assert.match(mail.text,/Request: Speak with an agent/);
 assert.match(mail.html,/href="https:\/\/sneak-idx-worker[^\"]+site=a&amp;ccor_listing=internal-key"/);assert.doesNotMatch(mail.html,/<script>/);
 }
 sql.exec("UPDATE sneak_listings SET InternetAddressDisplayYN=0");let mail=await renderOwnerNotification(db,{kind:'inquiry',reference_id:'l1'},{id:'a'});assert.doesNotMatch(mail.text,/Cuberra/);assert.match(mail.text,/Address Undisclosed/);
 sql.exec("UPDATE sneak_listings SET InternetEntireListingDisplayYN=0");mail=await renderOwnerNotification(db,{kind:'inquiry',reference_id:'l1'},{id:'a'});assert.match(mail.text,/no longer available/);assert.doesNotMatch(mail.text,/949,900|Cuberra|View property:/);
 sql.exec("UPDATE sneak_listings SET InternetEntireListingDisplayYN=1; UPDATE sneak_sites SET scope_type='agent',scope_value='another-agent' WHERE id='a'");mail=await renderOwnerNotification(db,{kind:'inquiry',reference_id:'l1'},{id:'a'});assert.doesNotMatch(mail.text,/949,900|View property:/);
 sql.exec('DELETE FROM sneak_listings');mail=await renderOwnerNotification(db,{kind:'inquiry',reference_id:'l1'},{id:'a'});assert.match(mail.text,/Listing reference: 226028872/);
 }finally{sql.close();}
});
test('hosted property email links carry the requested listing into the search frame',async()=>{
 const {sql,db}=fixture();try{const res=await handleHostedPortal(new Request('https://idx.example/portal?site=a&ccor_listing=internal-key'),{DB:db,SNEAK_SIGNING_SECRET:'a-long-enough-test-signing-secret'});assert.equal(res.status,200);assert.match(await res.text(),/ccor_listing=internal-key/);}finally{sql.close();}
});

test('member email previews do not consume tokens; confirmed sign-in redirects and prevents replay',async()=>{
 const {default:worker}=await import('../sneak-member/worker.js');const auth=await import('../sneak-member/auth.js');const {sql,db}=fixture();
 try{
 const first=await auth.createMagicLinkRecord(db,'a','login',900);const second=await auth.createMagicLinkRecord(db,'a','login',900);
 assert.equal(sql.prepare('SELECT count(*) n FROM sneak_member_magic_links WHERE used_at IS NULL').get().n,2);
 for(let i=0;i<2;i++){const preview=await worker.fetch(new Request('https://member.example/api/member/auth/verify?token='+first),{DB:db});assert.equal(preview.status,200);assert.equal(preview.headers.get('Set-Cookie'),null);assert.match(await preview.text(),/method="post"/);}
 assert.equal(sql.prepare('SELECT count(*) n FROM sneak_member_magic_links WHERE used_at IS NOT NULL').get().n,0);
 const request=(token,origin='https://member.example')=>new Request('https://member.example/api/member/auth/verify',{method:'POST',headers:{Host:'member.example',Origin:origin,'Content-Type':'application/x-www-form-urlencoded'},body:new URLSearchParams({token})});
 assert.equal((await worker.fetch(request(first,'https://attacker.example'),{DB:db})).status,403);
 const signed=await worker.fetch(request(first),{DB:db});assert.equal(signed.status,303);assert.equal(signed.headers.get('Location'),'/');assert.match(signed.headers.get('Set-Cookie'),/__Host-sneak_member_session=.*HttpOnly; Secure/);
 const replay=await worker.fetch(request(first),{DB:db});assert.equal(replay.status,401);assert.match(await replay.text(),/request another email/);
 sql.prepare('UPDATE sneak_member_magic_links SET expires_at=? WHERE token_hash=?').run('2000-01-01T00:00:00Z',await auth.sha256Hex(second));
 assert.equal((await worker.fetch(request(second),{DB:db})).status,401);
 }finally{sql.close();}
});
test('member rate limits count only recent attempts, and email failures are not reported as sent',async()=>{
 const auth=await import('../sneak-member/auth.js');const {sql,db}=fixture();try{
 const hash=await auth.sha256Hex('a@example.com');const old=new Date(Date.now()-3600000).toISOString();
 for(let i=0;i<12;i++)sql.prepare('INSERT INTO sneak_member_login_attempts(id,ip_hash,email_hash,attempted_at) VALUES(?,?,?,?)').run('old'+i,'ip',hash,old);
 const cfg={SNEAK_MAILER_SECRET:'test',MAILER:{fetch:async()=>Response.json({success:true,providerMessageId:'123'})}};
 assert.equal((await auth.requestPublicMagicLink(db,'a@example.com','ip',cfg)).success,true);
 const failed=await auth.requestPublicMagicLink(db,'a@example.com','ip',{});assert.equal(failed.success,false);assert.match(failed.message,/temporarily unavailable/);
 for(let i=0;i<10;i++)sql.prepare('INSERT INTO sneak_member_login_attempts(id,ip_hash,email_hash,attempted_at) VALUES(?,?,?,?)').run('new'+i,'ip',hash,new Date().toISOString());
 const limited=await auth.requestPublicMagicLink(db,'a@example.com','ip',cfg);assert.equal(limited.rateLimited,true);
 }finally{sql.close();}
});
test('authentication mail keeps direct links while retaining the monitoring BCC',async t=>{
 const {sendTransactionalEmail}=await import('../sneak-shared/email-provider.js');let message;
 t.mock.method(globalThis,'fetch',async(url,options)=>{message=JSON.parse(options.body).Messages[0];return Response.json({Messages:[{Status:'success',To:[{MessageID:'123'}]}]});});
 await sendTransactionalEmail({MAILJET_API_KEY:'test',MAILJET_SECRET_KEY:'test',EMAIL_BCC:'tech@berealtors.org'},{to:'buyer@example.com',subject:'Sign in',html:'<a>Sign in</a>',customId:'SNEAK-IDX-MEMBER'});
 assert.equal(message.TrackClicks,'disabled');assert.equal(message.TrackOpens,'disabled');assert.deepEqual(message.Bcc,[{Email:'tech@berealtors.org'}]);
});

test('staging forwards one QA inquiry to IXACT and keeps normal owner notifications', async () => {
 const {sql,db}=fixture();
 const messages=[];
 const sender={
  ...env, SNEAK_ENV:'staging', SNEAK_STAGING_MAILBOX:'a@example.com',
  SNEAK_STAGING_QA_SITE:'a', SNEAK_IXACT_TEST_EMAIL:'qa@example.com',
  SNEAK_IXACT_CAPTURE:'i123@ixactcontact.com',
  MAILER:{fetch:async(url,options)=>{
   messages.push(JSON.parse(options.body));
   return Response.json({success:true,providerMessageId:'test'});
  }}
 };
 try {
  for(const [id,site,email] of [['first','a','qa@example.com'],['again','a','qa@example.com'],
   ['unrelated','a','visitor@example.com'],['other','b','qa@example.com']]){
   inquiry(sql,id,site,email);
   await processOwnerNotifications({db,env:sender,notificationId:'inquiry_'+id});
  }
  const copies=messages.filter(m=>m.to===sender.SNEAK_IXACT_CAPTURE);
  assert.equal(copies.length,1);
  assert.match(copies[0].text,/Email: qa@example.com/);
  assert.equal(messages.filter(m=>m.to==='a@example.com').length,3);
  assert.equal(sql.prepare("SELECT count(*) n FROM sneak_owner_email_deliveries WHERE recipient=?").get(sender.SNEAK_IXACT_CAPTURE).n,1);
 } finally { sql.close(); }
});

test('immediate dispatch sends only its durable event, then cron avoids resending it',async()=>{
 const {sql,db}=fixture();try{
 inquiry(sql,'now');inquiry(sql,'other','b');login(sql);
 const sent=[];const sender={...env,MAILER:{fetch:async(url,opts)=>{sent.push(JSON.parse(opts.body));return Response.json({success:true,providerMessageId:'456'});}}};
 assert.equal((await processOwnerNotifications({db,env:sender,notificationId:'inquiry_now'})).sent,1);
 assert.deepEqual(sent.map(x=>x.to),['a@example.com']);
 assert.equal(sql.prepare("SELECT count(*) n FROM sneak_owner_notifications WHERE kind='weekly'").get().n,0);
 assert.equal(sql.prepare("SELECT processed_at FROM sneak_owner_notifications WHERE id='inquiry_other'").get().processed_at,null);
 assert.equal((await processOwnerNotifications({db,env:sender,notificationId:'signup_u1'})).sent,1);
 assert.equal((await processOwnerNotifications({db,env:sender,notificationId:'inquiry_now'})).sent,0);
 sql.exec('UPDATE sneak_contact_settings SET weekly_digest=0');
 assert.equal((await processOwnerNotifications({db,env:sender})).sent,1);
 assert.equal(sent.length,3);
 }finally{sql.close();}
});
test('notification dispatch survives response completion and leaves failures for cron',async t=>{
 const {notifyOwner}=await import('../sneak-shared/notify-owner.js');let pending;let release;const calls=[];
 const done=new Promise(resolve=>release=resolve);
 await notifyOwner({OWNER_NOTIFIER:{dispatch:async id=>{calls.push(id);await done;}}},{waitUntil:p=>pending=p},'inquiry_abc');
 assert.deepEqual(calls,['inquiry_abc']);assert.ok(pending);release();await pending;
 const logs=[];t.mock.method(console,'error',x=>logs.push(x));
 await notifyOwner({OWNER_NOTIFIER:{dispatch:async()=>{throw Error('Provider unavailable');}}},null,'signup_abc');
 assert.equal(logs.length,1);assert.match(logs[0],/owner_notification_deferred/);
});

test('alert matching runs against the real MLS schema and restores the saved criteria', async () => {
 const {sql,db}=fixture();
 try {
  const insert=sql.prepare(`INSERT INTO sneak_listings
   (ListingKey, ListingId, City, StandardStatus, PropertyType, ListingContractDate, ModificationTimestamp, InternetEntireListingDisplayYN)
   VALUES (?, ?, 'BONITA SPRINGS', 'Active', 'Residential', ?, ?, 1)`);
  insert.run('match', '123456', '2026-12-04', '2026-12-04T13:00:00Z');
  insert.run('other', '654321', '2026-12-04', '2026-12-04T13:00:00Z');
  insert.run('unknown-date', '123456', null, null);
  const result=await matchNewListingsForAlert(db,{
   alert_id:'qa',site_id:'a',site_key:'a',scope_type:'market',
   enabled_at:'2026-12-04T12:00:00Z',
   state_json:JSON.stringify({version:1,search:{propertyType:'sale',q:'123456'}})
  });
  assert.equal(result.valid,true,result.error);
  assert.deepEqual(result.listings.map(row=>row.ListingKey),['match']);
 } finally {sql.close();}
});
