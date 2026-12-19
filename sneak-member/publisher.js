export function publisherPage(isProduction) {
const publishButton = isProduction ? 'Publish to website' : 'Publish to staging';
const publishMessage = isProduction ? 'Published to the website.' : 'Published to staging.';
const publishIntro = isProduction ? 'Publish to the Focus website.' : 'Publish to the preview website.';
return `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Focus Group | Publishing</title>
<style>
* { box-sizing:border-box }
body { margin:0; background:#f7f4ed; color:#302a23; font:16px/1.55 system-ui }
header { background:#302a23; color:white; padding:18px 5%; display:flex; align-items:center; gap:16px }
header strong { font:24px Georgia; margin-right:auto }
main { max-width:1120px; margin:4vh auto; padding:0 4% }
h1,h2 { font-family:Georgia; font-weight:400; line-height:1.15; overflow-wrap:anywhere }
h1 { font-size:clamp(32px,5vw,48px); margin:0 0 12px }
section,aside,form { background:white; padding:clamp(16px,3vw,32px); border:1px solid #ded3bf; border-radius:10px }
#login { max-width:460px; margin:6vh auto }
#workspace { display:grid; grid-template-columns:minmax(220px,1fr) minmax(0,2.6fr); gap:22px; align-items:start }
[hidden] { display:none!important }
label { display:block; font-weight:600; margin-bottom:16px }
select,input,textarea,button { color:inherit; background:white; font:inherit; border:1px solid #beaf99; border-radius:6px; padding:10px 13px }
input,textarea,select { width:100%; margin-top:5px; font-weight:400 }
textarea { resize:vertical; min-height:260px; line-height:1.7 }
button { cursor:pointer; font-weight:600 }
button:hover { border-color:#483622; box-shadow:0 1px 4px #302a2320 }
.primary { background:#72512c; color:white; border-color:#72512c }
#logout { background:transparent }
.row { display:flex; flex-wrap:wrap; gap:12px }
.row label { flex:1 1 180px }
#posts button { width:100%; text-align:left; border:0; border-top:1px solid #ded3bf; border-radius:0; margin-top:10px; overflow-wrap:anywhere }
#posts button[aria-current=true] { background:#f5efe3 }
small { display:block; color:#70573b; font-weight:400 }
dialog { padding:30px; width:min(680px,94vw); border:0; border-radius:10px; color:inherit; overflow-wrap:anywhere }
dialog::backdrop { background:#20170e99 }
#notice { color:#67421f; font-weight:600 }
@media(max-width:720px){ #workspace { grid-template-columns:1fr } aside { max-height:230px; overflow:auto } }
</style></head><body>
<header><strong>Focus Group</strong>${isProduction ? '' : 'Staging'}<button id="logout" hidden>Sign out</button></header>
<main><h1>Blog &amp; monthly newsletter</h1>
<p>${publishIntro} Newsletter posts appear online without sending an email campaign.</p>
<p id="notice" role="status"></p>
<form id="login" hidden><h2>Publisher sign-in</h2>
<label>Email address<input id="email" required type="email" autocomplete="email"></label>
<button class="primary">Email me a sign-in link</button></form>
<div id="workspace" hidden><aside><button id="newPost">+ New post</button><div id="posts"></div></aside>
<form id="editor">
<div class="row"><label>Post type<select id="kind"><option value="blog">Blog post</option><option value="newsletter">Monthly newsletter</option></select></label>
<label>Display date<input id="date" type="date" required></label></div>
<label>Title<input id="title" required maxlength="160"></label>
<label>Article text<textarea id="body" maxlength="30000" placeholder="Write or paste your article here."></textarea></label>
<div class="row"><button value="draft">Save draft</button><button type="button" id="preview">Preview</button>
<button class="primary" value="publish">${publishButton}</button><button value="unpublish" id="withdraw" hidden>Unpublish</button></div>
</form></div>
<dialog id="proof"><button id="closePreview">Back to editor</button><h2 id="headline"></h2><small id="byline"></small><p id="copy" style="white-space:pre-wrap"></p></dialog>
</main>
<script>
const el = id => document.getElementById(id);
const fields = ['kind','date','title','body'];
const endpoint = '/api/member/posts';
let current, dirty = false, busy = false;
function message(text) { el('notice').textContent = text; }
async function api(url, options) {
  const response = await fetch(url, options);
  if (response.status === 401) {
    el('login').hidden = false;
    throw new Error('Sign in to continue.');
  }
  const data = await response.json();
  if (!response.ok) throw new Error(data.message || data.error || 'Please try again.');
  return data;
}
function write(url, method, data) {
  return api(url, {method, headers:{'Content-Type':'application/json'},body:JSON.stringify(data)});
}
function choose(post) {
  if (busy || (dirty && !confirm('Discard unsaved changes?'))) return;
  current = post || {id:crypto.randomUUID(), revision:0, kind:'blog',
    date:new Date().toLocaleDateString('sv-SE'), title:'', body:'', status:'Draft'};
  fields.forEach(key => el(key).value = current[key]);
  el('withdraw').hidden = current.status === 'Draft';
  for(const button of el('posts').children) button.setAttribute('aria-current',String(button.dataset.id===current.id));
  dirty = false;
  message('');
}
async function load(id) {
  const posts = await api(endpoint);
  el('workspace').hidden = false;
  el('logout').hidden = false;
  el('login').hidden = true;
  el('posts').replaceChildren();
  for(const post of posts) {
    const button = document.createElement('button');
    button.textContent = post.title;
    button.dataset.id = post.id;
    const status = document.createElement('small');
    status.textContent = post.status + ' · ' + post.date;
    button.append(status);
    button.onclick = () => choose(post);
    el('posts').append(button);
  }
  choose(posts.find(post => post.id === id));
}
el('newPost').onclick = () => choose();
el('editor').oninput = () => {dirty=true; message('Unsaved changes');};
window.onbeforeunload = event => {if(dirty) {event.preventDefault(); event.returnValue='';}};
el('preview').onclick = () => {
  el('headline').textContent = el('title').value;
  el('byline').textContent = el('kind').selectedOptions[0].text + ' · ' + el('date').value;
  el('copy').textContent = el('body').value;
  el('proof').showModal();
};
el('closePreview').onclick = () => el('proof').close();
el('editor').onsubmit = async event => {
  event.preventDefault();
  if (busy) return;
  const action = event.submitter?.value || 'draft';
  const data = {id:current.id,revision:current.revision,action};
  fields.forEach(key => data[key]=el(key).value);
  busy=true;
  el('workspace').inert=true;
  try {
    const saved = await write(endpoint,'PUT',data);
    current.revision=saved.revision;
    dirty=false;
    busy=false;
    await load(data.id);
    message({draft:'Draft saved.',publish:'${publishMessage}',unpublish:'Unpublished. Saved as a draft.'}[action]);
  } catch(error) {message(error.message);}
  finally {busy=false; el('workspace').inert=false;}
};
el('login').onsubmit = async event => {
  event.preventDefault();
  try {
    await write('/api/member/auth/magic-link','POST',{email:el('email').value});
    message('Check your inbox and open the sign-in link.');
  } catch(error) {message(error.message);}
};
el('logout').onclick = async () => {
  if (dirty && !confirm('Discard unsaved changes and sign out?')) return;
  await write('/api/member/auth/logout','POST',{});
  dirty=false;
  location.reload();
};
load().catch(error=>message(error.message));
</script></body></html>`;
}
