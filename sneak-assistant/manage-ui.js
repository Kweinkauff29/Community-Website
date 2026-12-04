export const assistantManagementScript = `
window.loadWebsiteAssistant = async function (endpoint) {
 const root = document.getElementById('idxAssistantSettings');
 if (!root) return;
 const make = (tag, text) => {
  const node = document.createElement(tag);
  if (text) node.textContent = text;
  return node;
 };
 root.replaceChildren(make('p','Loading website assistant…'));
 try {
  const response = await fetch(endpoint);
  const result = await response.json();
  if (!response.ok) throw Error(result.error || 'Unable to load website assistant.');
  root.replaceChildren();
  if (!result.sites.length) root.append(make('p','There are no active IDX websites on this account.'));
  for (const site of result.sites) {
   const section = make('section');
   section.append(make('h4',site.name));
   const status = site.inProgress ? 'Indexing in progress' : site.errors ? 'Some pages could not be indexed' :
       site.stale ? 'Refresh overdue' : site.indexedAt ? 'Index up to date' : site.source ? 'Index queued' : 'Waiting for a verified domain';
   section.append(make('p',status + ' · ' + site.pages + ' pages indexed'));
   if (site.indexedAt) section.append(make('p','Last indexed ' + new Date(site.indexedAt).toLocaleString()));
   if (site.nextRun && site.indexedAt && !site.inProgress) section.append(make('p','Next refresh ' + new Date(site.nextRun).toLocaleDateString()));
   if (site.limited) section.append(make('p','The website reached the 600-page indexing limit.'));
   if (site.url) {
    const preview = make('a','Open website assistant');
    preview.href = site.url;
    preview.target = '_blank';
    preview.rel = 'noopener noreferrer';
    const code = make('textarea');
    code.readOnly = true;
    code.rows = 2;
    code.style.width = '100%';
    code.setAttribute('aria-label','Website assistant embed code');
    code.value = site.snippet;
    const copy = make('button','Copy widget code');
    copy.type = 'button';
    copy.className = 'btn btn-secondary';
    copy.onclick = async () => {
     try { await navigator.clipboard.writeText(code.value); copy.textContent = 'Copied'; }
     catch { code.select(); }
    };
    section.append(preview,code,copy);
   }
   if (result.canEdit && site.domains.length) {
    const form = make('form');
    const label = make('label','Website address ');
    const input = make('input');
    input.type = 'url';
    input.className = 'form-control';
    input.required = true;
    input.value = site.source || 'https://' + site.domains[0];
    label.append(input);
    const button = make('button',site.source ? 'Reindex website' : 'Index website');
    button.className = 'btn btn-secondary';
    button.disabled = site.inProgress;
    const message = make('p');
    message.setAttribute('role','status');
    form.onsubmit = async event => {
     event.preventDefault();
     button.disabled = true;
     try {
      const res = await fetch(endpoint, {method:'POST',headers:{'Content-Type':'application/json'},
       body:JSON.stringify({siteId:site.id,source:input.value})});
      const body = await res.json();
      if (!res.ok) throw Error(body.error);
      await window.loadWebsiteAssistant(endpoint);
     } catch (error) { message.textContent=error.message; button.disabled=false; }
    };
    form.append(label,button,message);
    section.append(form);
   }
   root.append(section);
  }
 } catch (error) {
  root.replaceChildren(make('p',error.message || 'Unable to load website assistant.'));
 }
};
`;
