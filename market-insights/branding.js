/**
 * market-insights/branding.js
 *
 * "My branding": the member's saved name, contact details, headshot, logo, colors and export settings.
 * Flyers, printed reports and website charts all read from here. Images are resized in the browser
 * (headshot 600 px square, logo up to 800 px wide) before upload, so they stay small.
 */

import { esc, scriptJson, icon } from './client.js';
import { renderShell } from './shell.js';

const FIELDS = [
    ['display_name', 'Name on materials', 'text', 'Jane Smith'],
    ['title', 'Title', 'text', 'REALTOR®'],
    ['brokerage', 'Brokerage', 'text', 'Sunshine Realty'],
    ['phone', 'Phone', 'tel', '(239) 555-0100'],
    ['email', 'Email', 'email', 'jane@example.com'],
    ['website', 'Website', 'url', 'janesmith.com'],
    ['license', 'License number', 'text', 'SL3456789'],
    ['tagline', 'Tagline', 'text', 'Your Bonita Springs neighbor'],
];

const TOGGLES = [
    ['showPhoto', 'Headshot'], ['showLogo', 'Brokerage logo'], ['showPhone', 'Phone'], ['showEmail', 'Email'],
    ['showWebsite', 'Website'], ['showLicense', 'License number'], ['cobrand', 'Coconut Coast REALTORS® credit line'],
    ['embedBranding', 'My branding on website charts'],
];

const SWATCHES = ['#0b63e5', '#0f2a4a', '#0e7c66', '#1f6f8b', '#7a1f3d', '#b4532a', '#6b4fbb', '#1f1f1f'];

export function renderBranding({ member, me, hubUrl }) {
    const b = me.brand;
    const body = `
<main class="wrap br">
  <section class="ph">
    <div>
      <p class="eyebrow">Saved to your account</p>
      <h1>My branding</h1>
      <p class="hero-sub">Set it once. Your flyers, printed reports and website charts use it automatically.</p>
    </div>
    <div class="ph-r"><span class="saved" id="saved" hidden>${icon('check')}Saved</span><button class="btn" id="save" type="button">Save changes</button></div>
  </section>

  <div class="br-grid">
    <div class="br-main">
      <section class="card">
        <h2>Photos</h2>
        <p class="muted">PNG, JPEG or WebP. We resize them for you.</p>
        <div class="up-row">
          <div class="up" id="up-photo">
            <div class="up-img round" id="photo-prev">${b.photo ? `<img src="${esc(b.photo)}" alt="Your headshot">` : icon('user')}</div>
            <div class="up-t"><b>Headshot</b><span>Square works best</span>
              <div class="up-a">
                <label class="btn ghost sm">${icon('upload')}Upload<input type="file" accept="image/png,image/jpeg,image/webp" id="photo-file" hidden></label>
                ${me.member.hubPhoto ? `<button class="btn ghost sm" type="button" id="photo-hub">${icon('hub')}Use Member Hub photo</button>` : ''}
                <button class="btn ghost sm icon-only" type="button" id="photo-del" aria-label="Remove headshot"${b.photo ? '' : ' hidden'}>${icon('trash')}</button>
              </div>
            </div>
          </div>
          <div class="up" id="up-logo">
            <div class="up-img" id="logo-prev">${b.logo ? `<img src="${esc(b.logo)}" alt="Your logo">` : icon('image')}</div>
            <div class="up-t"><b>Brokerage logo</b><span>Transparent PNG looks best</span>
              <div class="up-a">
                <label class="btn ghost sm">${icon('upload')}Upload<input type="file" accept="image/png,image/jpeg,image/webp" id="logo-file" hidden></label>
                <button class="btn ghost sm icon-only" type="button" id="logo-del" aria-label="Remove logo"${b.logo ? '' : ' hidden'}>${icon('trash')}</button>
              </div>
            </div>
          </div>
        </div>
      </section>

      <section class="card">
        <h2>Details</h2>
        <p class="muted">Shown on your materials. Leave anything blank to hide it.</p>
        <div class="fields">
          ${FIELDS.map(([k, label, type, ph]) => `<label class="fld"><span>${label}</span><input type="${type === 'url' ? 'text' : type}" id="b-${k}" value="${esc(b[k] || '')}" placeholder="${esc(ph)}" maxlength="${k === 'tagline' ? 140 : k === 'website' ? 200 : 120}"${type === 'url' ? ' inputmode="url"' : ''}></label>`).join('')}
        </div>
      </section>

      <section class="card">
        <h2>Colors</h2>
        <p class="muted">Your main color leads flyers and reports; the accent highlights numbers.</p>
        <div class="colors">
          ${['primary_color', 'accent_color'].map((k, i) => `
          <div class="clr">
            <span class="clr-l">${i ? 'Accent color' : 'Main color'}</span>
            <div class="clr-row">
              <input type="color" id="b-${k}" value="${esc(b[k] || (i ? '#f08a24' : '#0b63e5'))}" aria-label="${i ? 'Accent color' : 'Main color'}">
              <input type="text" id="b-${k}-hex" value="${esc(b[k] || (i ? '#f08a24' : '#0b63e5'))}" maxlength="7" class="hex" aria-label="${i ? 'Accent' : 'Main'} color code">
            </div>
            <div class="sw-row">${SWATCHES.map(c => `<button type="button" class="sw" data-for="${k}" data-c="${c}" style="background:${c}" aria-label="Use ${c}"></button>`).join('')}</div>
          </div>`).join('')}
        </div>
      </section>

      <section class="card">
        <h2>Export settings</h2>
        <p class="muted">What appears on flyers, printed reports and website charts.</p>
        <div class="tgl-grid">
          ${TOGGLES.map(([k, label]) => `<label class="tgl"><input type="checkbox" id="x-${k}"${me.export[k] ? ' checked' : ''}><span class="sw-t"></span>${label}</label>`).join('')}
        </div>
        <div class="fields one">
          <label class="fld"><span>Default flyer design</span>
            <select id="x-template"><option value="editorial">Editorial</option><option value="bold">Bold</option><option value="grid">Snapshot grid</option></select></label>
          <label class="fld"><span>Default flyer size</span>
            <select id="x-size"><option value="letter">Letter (print & PDF)</option><option value="square">Instagram post</option><option value="story">Instagram & Facebook story</option><option value="landscape">Facebook & LinkedIn post</option></select></label>
          <label class="fld wide"><span>Disclaimer or brokerage notice <em id="disc-n"></em></span>
            <textarea id="x-disclaimer" rows="3" maxlength="400" placeholder="e.g. Each office independently owned and operated.">${esc(me.export.disclaimer)}</textarea></label>
        </div>
      </section>
    </div>

    <aside class="br-side">
      <div class="card sticky">
        <h2>Preview</h2>
        <p class="muted">How your contact strip looks on a flyer.</p>
        <div class="strip" id="strip"></div>
        <a class="btn ghost full" href="/flyers">${icon('image')}Open the flyer studio</a>
      </div>
    </aside>
  </div>
</main>`;
    const script = `const ME = ${scriptJson(me)};\n${BRANDING_JS}`;
    return renderShell({ title: 'My branding · Market Insights', active: 'branding', member, hubUrl, body, script, css: BRANDING_CSS });
}

const BRANDING_CSS = `
.br { padding-bottom: 48px; }
.ph { display: flex; justify-content: space-between; align-items: flex-end; gap: 20px; flex-wrap: wrap; padding: 28px 0 18px; }
.ph-r { display: flex; gap: 12px; align-items: center; }
.eyebrow { margin: 0; font-size: 13px; font-weight: 600; color: var(--mi-accent); }
h1 { margin: 6px 0 8px; font-size: clamp(26px, 3.2vw, 34px); font-weight: 800; letter-spacing: -.025em; }
.hero-sub { margin: 0; color: var(--mi-muted); font-size: 15.5px; }
.saved { display: inline-flex; align-items: center; gap: 6px; color: var(--mi-good); background: var(--mi-good-weak); border-radius: 999px; padding: 6px 12px; font-size: 13px; font-weight: 600; }
.saved .ico { width: 16px; height: 16px; stroke-width: 2.4; }
.br-grid { display: grid; grid-template-columns: minmax(0, 1fr) 360px; gap: 18px; align-items: start; }
.br-main { display: grid; gap: 18px; }
.card > .muted { margin-bottom: 16px; }
.up-row { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.up { display: flex; gap: 14px; align-items: center; border: 1px solid var(--mi-line); border-radius: 14px; padding: 14px; }
.up-img { width: 76px; height: 76px; border-radius: 14px; background: var(--mi-surface-2); border: 1px dashed var(--mi-line); display: grid; place-items: center; color: var(--mi-muted); overflow: hidden; flex: none; }
.up-img.round { border-radius: 50%; }
.up-img img { width: 100%; height: 100%; object-fit: cover; }
#logo-prev img { object-fit: contain; padding: 6px; }
.up-t { display: grid; gap: 2px; font-size: 13px; min-width: 0; }
.up-t > span { color: var(--mi-muted); }
.up-a { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 8px; }
.btn.sm { padding: 6px 10px; font-size: 13px; border-radius: 9px; }
.btn.sm .ico { width: 16px; height: 16px; }
.btn.icon-only { padding: 6px 8px; }
.btn.full { width: 100%; justify-content: center; margin-top: 14px; }
.fields { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.fields.one { margin-top: 18px; }
.fld { display: grid; gap: 6px; font-size: 13px; font-weight: 600; color: var(--mi-text); }
.fld.wide { grid-column: 1 / -1; }
.fld em { font-style: normal; color: var(--mi-muted); font-weight: 500; }
.fld input, .fld select, .fld textarea { width: 100%; }
.colors { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.clr { border: 1px solid var(--mi-line); border-radius: 14px; padding: 14px; display: grid; gap: 10px; }
.clr-l { font-size: 13px; font-weight: 600; }
.clr-row { display: flex; gap: 10px; align-items: center; }
.clr input[type=color] { width: 44px; height: 40px; border: 1px solid var(--mi-line); border-radius: 10px; padding: 3px; background: var(--mi-surface); cursor: pointer; }
.hex { width: 110px; font-family: ui-monospace, Menlo, monospace; text-transform: lowercase; }
.sw-row { display: flex; gap: 6px; flex-wrap: wrap; }
.sw { width: 24px; height: 24px; border-radius: 50%; border: 2px solid var(--mi-surface); box-shadow: 0 0 0 1px var(--mi-line); cursor: pointer; }
.sw:hover { box-shadow: 0 0 0 2px var(--mi-accent); }
.tgl-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px 18px; }
.tgl { display: flex; align-items: center; gap: 10px; font-size: 14px; cursor: pointer; padding: 6px 0; }
.tgl input { position: absolute; opacity: 0; }
.sw-t { width: 36px; height: 20px; border-radius: 999px; background: var(--mi-line); position: relative; flex: none; transition: .15s; }
.sw-t::after { content: ''; position: absolute; width: 16px; height: 16px; border-radius: 50%; background: #fff; top: 2px; left: 2px; transition: .15s; box-shadow: 0 1px 2px rgba(0,0,0,.2); }
.tgl input:checked + .sw-t { background: var(--mi-accent); }
.tgl input:checked + .sw-t::after { left: 18px; }
.tgl input:focus-visible + .sw-t { outline: 2px solid var(--mi-accent); outline-offset: 2px; }
.sticky { position: sticky; top: 84px; }
.strip { margin-top: 14px; border-radius: 14px; overflow: hidden; border: 1px solid var(--mi-line); background: #fff; color: #0f172a; }
.strip { border-top: 6px solid var(--p) !important; }
.strip-top { display: flex; justify-content: flex-end; padding: 12px 14px 0; }
.strip-in { display: flex; gap: 12px; align-items: center; padding: 12px 14px 14px; }
.strip-ph { width: 56px; height: 56px; border-radius: 50%; object-fit: cover; flex: none; background: #eef0f3; }
.strip-t { display: grid; gap: 2px; font-size: 12px; color: #475569; min-width: 0; }
.strip-t b { font-size: 15px; color: var(--p); }
.strip-t i { font-style: normal; color: var(--a); font-weight: 600; }
.strip-logo { max-width: 120px; max-height: 34px; object-fit: contain; }
.strip-foot { font-size: 10.5px; color: #64748b; padding: 8px 14px 10px; border-top: 1px solid #eef0f3; }
@media (max-width: 1020px) { .br-grid { grid-template-columns: 1fr; } .sticky { position: static; } }
@media (max-width: 640px) { .up-row, .fields, .colors, .tgl-grid { grid-template-columns: 1fr; } }
`;

const BRANDING_JS = String.raw`
const $ = id => document.getElementById(id);
const FIELDS = ['display_name', 'title', 'brokerage', 'phone', 'email', 'website', 'license', 'tagline'];
const TOGGLES = ['showPhoto', 'showLogo', 'showPhone', 'showEmail', 'showWebsite', 'showLicense', 'cobrand', 'embedBranding'];
let photo = ME.brand.photo, logo = ME.brand.logo, dirty = false;
$('x-template').value = ME.export.template; $('x-size').value = ME.export.size;

function collect() {
  const out = {};
  FIELDS.forEach(k => { out[k] = $('b-' + k).value.trim(); });
  out.primary_color = $('b-primary_color').value; out.accent_color = $('b-accent_color').value;
  out.theme = document.documentElement.getAttribute('data-theme') === 'dark' ? 'dark' : 'light';
  out.export = { template: $('x-template').value, size: $('x-size').value, disclaimer: $('x-disclaimer').value.trim() };
  TOGGLES.forEach(k => { out.export[k] = $('x-' + k).checked; });
  return out;
}

function strip() {
  const v = collect(), x = v.export, host = $('strip');
  host.textContent = '';
  host.style.setProperty('--p', v.primary_color); host.style.setProperty('--a', v.accent_color);
  const inn = document.createElement('div'); inn.className = 'strip-in';
  if (x.showPhoto && photo) { const im = document.createElement('img'); im.className = 'strip-ph'; im.src = photo; im.alt = ''; inn.appendChild(im); }
  const t = document.createElement('div'); t.className = 'strip-t';
  const b = document.createElement('b'); b.textContent = v.display_name || ME.member.name || 'Your name'; t.appendChild(b);
  const sub = [v.title, v.brokerage].filter(Boolean).join(' · '); if (sub) { const s = document.createElement('span'); s.textContent = sub; t.appendChild(s); }
  const c = [x.showPhone && v.phone, x.showEmail && v.email, x.showWebsite && v.website && v.website.replace(/^https?:\/\//, '').replace(/\/$/, '')].filter(Boolean).join('  ·  ');
  if (c) { const s = document.createElement('i'); s.textContent = c; t.appendChild(s); }
  if (x.showLicense && v.license) { const s = document.createElement('span'); s.textContent = 'Lic. ' + v.license; t.appendChild(s); }
  inn.appendChild(t);
  if (x.showLogo && logo) { const top = document.createElement('div'); top.className = 'strip-top'; const im = document.createElement('img'); im.className = 'strip-logo'; im.src = logo; im.alt = ''; top.appendChild(im); host.appendChild(top); }
  host.appendChild(inn);
  const foot = [x.cobrand ? 'Data: Southwest Florida MLS via Coconut Coast REALTORS®' : '', x.disclaimer].filter(Boolean).join(' · ');
  if (foot) { const f = document.createElement('div'); f.className = 'strip-foot'; f.textContent = foot; host.appendChild(f); }
  $('disc-n').textContent = $('x-disclaimer').value.length + '/400';
}

function changed() { dirty = true; $('saved').hidden = true; strip(); }
document.querySelectorAll('input, select, textarea').forEach(n => n.addEventListener('input', changed));
['primary_color', 'accent_color'].forEach(k => {
  $('b-' + k).addEventListener('input', e => { $('b-' + k + '-hex').value = e.target.value; });
  $('b-' + k + '-hex').addEventListener('input', e => { if (/^#[0-9a-fA-F]{6}$/.test(e.target.value)) { $('b-' + k).value = e.target.value.toLowerCase(); changed(); } });
});
document.querySelectorAll('.sw').forEach(b => b.onclick = () => { const k = b.dataset.for; $('b-' + k).value = b.dataset.c; $('b-' + k + '-hex').value = b.dataset.c; changed(); });

$('save').onclick = async () => {
  const btn = $('save'); btn.disabled = true;
  try { await apiSend('PUT', '/api/me', collect()); dirty = false; $('saved').hidden = false; toast('Branding saved'); }
  catch (e) { toast(e.message); }
  finally { btn.disabled = false; }
};
window.addEventListener('beforeunload', e => { if (dirty) { e.preventDefault(); e.returnValue = ''; } });

/** Resize in the browser: headshot to a 600 px square (center crop), logo to at most 800 px wide. Keeps PNG transparency for logos. */
function resize(file, kind) {
  return new Promise((resolve, reject) => {
    const img = new Image();
    img.onload = () => {
      let sx = 0, sy = 0, sw = img.naturalWidth, sh = img.naturalHeight, w, h;
      if (kind === 'photo') { const s = Math.min(sw, sh); sx = (sw - s) / 2; sy = (sh - s) / 2; sw = sh = s; w = h = Math.min(600, s); }
      else { const k = Math.min(1, 800 / sw, 400 / sh); w = Math.round(sw * k); h = Math.round(sh * k); }
      const c = document.createElement('canvas'); c.width = w; c.height = h;
      c.getContext('2d').drawImage(img, sx, sy, sw, sh, 0, 0, w, h);
      URL.revokeObjectURL(img.src);
      let data = kind === 'logo' ? c.toDataURL('image/png') : c.toDataURL('image/jpeg', 0.88);
      if (data.length > 520000) data = c.toDataURL('image/jpeg', 0.8);
      resolve(data);
    };
    img.onerror = () => reject(new Error('That file is not an image we can read'));
    img.src = URL.createObjectURL(file);
  });
}

function setPreview(kind, url) {
  const host = $(kind + '-prev'); host.textContent = '';
  if (url) { const im = document.createElement('img'); im.src = url; im.alt = ''; host.appendChild(im); }
  else host.textContent = '—';
  $(kind + '-del').hidden = !url;
  if (kind === 'photo') photo = url; else logo = url;
  strip();
}

['photo', 'logo'].forEach(kind => {
  $(kind + '-file').onchange = async e => {
    const f = e.target.files[0]; e.target.value = '';
    if (!f) return;
    try { const data = await resize(f, kind); const r = await apiSend('POST', '/api/me/asset', { kind, data }); setPreview(kind, r.url); toast(kind === 'photo' ? 'Headshot saved' : 'Logo saved'); }
    catch (err) { toast(err.message); }
  };
  $(kind + '-del').onclick = async () => {
    try { await apiSend('DELETE', '/api/me/asset/' + kind); setPreview(kind, null); toast('Removed'); } catch (err) { toast(err.message); }
  };
});
if ($('photo-hub')) $('photo-hub').onclick = async () => {
  try { const r = await apiSend('POST', '/api/me/asset/hub-photo'); setPreview('photo', r.url); toast('Using your Member Hub photo'); } catch (err) { toast(err.message); }
};
strip();
`;
