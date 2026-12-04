/**
 * market-insights/shell.js
 *
 * The app frame every member page shares (top bar, tabs, theme toggle, account menu) and the sign-in page.
 * White by default; the moon/sun button switches to dark and remembers the choice in this browser.
 */

import { BASE_CSS, THEME_BOOT, esc, icon } from './client.js';

const FONT = '<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin><link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">';

const TABS = [
    { key: 'dashboard', href: '/', label: 'Dashboard', icon: 'chart' },
    { key: 'explore', href: '/explore', label: 'Explorer', icon: 'grid' },
    { key: 'review', href: '/review', label: 'Review', icon: 'calendar' },
    { key: 'infographic', href: '/infographic', label: 'Infographic', icon: 'sparkle' },
    { key: 'flyers', href: '/flyers', label: 'Flyer studio', icon: 'image' },
    { key: 'branding', href: '/branding', label: 'My branding', icon: 'palette' },
];

const TYPE_LABEL = { realtor: 'REALTOR®', broker: 'Broker', staff: 'Staff' };

function initials(name) {
    return String(name || '?').split(/\s+/).filter(Boolean).slice(0, 2).map(w => w[0].toUpperCase()).join('') || '?';
}

export function head(title, css) {
    return `<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex">
<title>${esc(title)}</title>
<script>${THEME_BOOT}</script>
${FONT}
<style>${BASE_CSS}${SHELL_CSS}${css || ''}</style>`;
}

/**
 * Full member page. body and script are trusted strings built by our own modules; member values are escaped here.
 */
export function renderShell({ title, active, member, hubUrl, body, script, css }) {
    const name = member?.display_name || member?.hub_name || 'Member';
    return `<!doctype html>
<html lang="en" data-theme="light">
<head>
${head(title, css)}
</head>
<body>
<header class="bar">
  <div class="bar-in">
    <a class="logo" href="/" aria-label="Market Insights home">
      <span class="logo-mark">${icon('chart')}</span>
      <span class="logo-t"><b>Market Insights</b><small>Coconut Coast REALTORS®</small></span>
    </a>
    <nav class="tabs" aria-label="Sections">
      ${TABS.map(t => `<a href="${t.href}" class="tab${t.key === active ? ' on' : ''}"${t.key === active ? ' aria-current="page"' : ''}>${icon(t.icon)}<span>${t.label}</span></a>`).join('')}
    </nav>
    <div class="bar-r">
      <button class="icon-btn" id="theme-btn" type="button" aria-label="Switch light or dark mode" title="Light / dark">${icon('moon', 'ico i-moon')}${icon('sun', 'ico i-sun')}</button>
      <div class="acct">
        <button class="avatar" id="acct-btn" type="button" aria-haspopup="true" aria-expanded="false" aria-label="Account">${esc(initials(name))}</button>
        <div class="menu" id="acct-menu" hidden>
          <div class="menu-who"><b>${esc(name)}</b><span>${esc(member?.hub_email || '')}</span>
            <span class="badge ok">${icon('check')}${esc(TYPE_LABEL[member?.member_type] || 'Member')} · Verified</span></div>
          <a href="/branding">${icon('palette')}My branding</a>
          ${hubUrl ? `<a href="${esc(hubUrl)}">${icon('hub')}Member Hub</a>` : ''}
          <form method="post" action="/auth/logout"><button type="submit">${icon('logout')}Sign out</button></form>
        </div>
      </div>
    </div>
  </div>
</header>
${body}
<div class="toast" id="toast" role="status" aria-live="polite"></div>
<script>
${SHELL_JS}
${script || ''}
</script>
</body>
</html>`;
}

const SHELL_CSS = `
[hidden] { display: none !important; }
a { color: var(--mi-accent); }
.bar { background: var(--mi-surface); border-bottom: 1px solid var(--mi-line); position: sticky; top: 0; z-index: 30; }
.bar-in { max-width: 1240px; margin: 0 auto; padding: 0 20px; height: 64px; display: flex; align-items: center; gap: 24px; }
.logo { display: flex; align-items: center; gap: 10px; text-decoration: none; color: var(--mi-text); flex: none; }
.logo-mark { width: 36px; height: 36px; border-radius: 10px; background: var(--mi-accent); color: #fff; display: grid; place-items: center; }
.logo-mark .ico { width: 20px; height: 20px; stroke-width: 2.2; }
.logo-t b { display: block; font-size: 15px; font-weight: 800; letter-spacing: -.01em; }
.logo-t small { display: block; font-size: 11.5px; color: var(--mi-muted); font-weight: 500; }
.tabs { display: flex; gap: 4px; height: 100%; }
.tab { display: flex; align-items: center; gap: 8px; padding: 0 12px; white-space: nowrap; flex: none; color: var(--mi-muted); text-decoration: none; font-weight: 600; font-size: 14px; border-bottom: 2px solid transparent; margin-bottom: -1px; }
.tab .ico { width: 18px; height: 18px; }
.tab:hover { color: var(--mi-text); }
.tab.on { color: var(--mi-accent); border-bottom-color: var(--mi-accent); }
.bar-r { margin-left: auto; display: flex; align-items: center; gap: 10px; }
.icon-btn { width: 38px; height: 38px; border-radius: 10px; border: 1px solid var(--mi-line); background: var(--mi-surface); color: var(--mi-text); display: grid; place-items: center; cursor: pointer; }
.icon-btn:hover { border-color: var(--mi-accent); color: var(--mi-accent); }
.i-sun { display: none; } :root[data-theme="dark"] .i-sun { display: block; } :root[data-theme="dark"] .i-moon { display: none; }
.acct { position: relative; }
.avatar { width: 38px; height: 38px; border-radius: 50%; border: 0; background: var(--mi-accent-weak); color: var(--mi-accent); font: inherit; font-weight: 700; font-size: 13.5px; cursor: pointer; }
.menu { position: absolute; right: 0; top: 46px; background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: 14px; box-shadow: var(--mi-shadow-lg); min-width: 250px; padding: 8px; }
.menu-who { padding: 10px 10px 12px; border-bottom: 1px solid var(--mi-line); margin-bottom: 6px; display: grid; gap: 3px; font-size: 13px; }
.menu-who span { color: var(--mi-muted); }
.menu a, .menu button { display: flex; width: 100%; align-items: center; gap: 10px; padding: 9px 10px; border-radius: 8px; color: var(--mi-text); text-decoration: none; font: inherit; font-size: 14px; background: none; border: 0; cursor: pointer; }
.menu a:hover, .menu button:hover { background: var(--mi-surface-2); }
.menu .ico { width: 18px; height: 18px; color: var(--mi-muted); }
.menu form { margin: 0; }
.badge { display: inline-flex; align-items: center; gap: 5px; border-radius: 999px; padding: 3px 10px; font-size: 12px; font-weight: 600; width: fit-content; }
.badge .ico { width: 14px; height: 14px; stroke-width: 2.4; }
.badge.ok { background: var(--mi-good-weak); color: var(--mi-good) !important; margin-top: 4px; }
.wrap { max-width: 1240px; margin: 0 auto; padding: 0 20px; }
.btn { display: inline-flex; align-items: center; gap: 8px; font: inherit; font-size: 14px; font-weight: 600; border-radius: 10px; padding: 9px 16px; border: 1px solid var(--mi-accent); background: var(--mi-accent); color: #fff; cursor: pointer; text-decoration: none; white-space: nowrap; }
.btn:hover { background: var(--mi-accent-hover); border-color: var(--mi-accent-hover); }
.btn .ico { width: 18px; height: 18px; }
.btn.ghost { background: var(--mi-surface); color: var(--mi-text); border-color: var(--mi-line); }
.btn.ghost:hover { border-color: var(--mi-accent); color: var(--mi-accent); }
.btn.lg { padding: 13px 22px; font-size: 15px; border-radius: 12px; }
.btn:disabled { opacity: .55; cursor: default; }
.btn:focus-visible, .icon-btn:focus-visible, .tab:focus-visible, select:focus-visible, input:focus-visible, textarea:focus-visible, .chip:focus-visible { outline: 2px solid var(--mi-accent); outline-offset: 2px; }
.card { background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: var(--mi-radius); padding: 20px 22px; box-shadow: var(--mi-shadow); min-width: 0; }
.card h2 { margin: 0; font-size: 17px; font-weight: 700; letter-spacing: -.01em; }
.muted { color: var(--mi-muted); font-size: 13.5px; margin: 4px 0 0; }
select, input[type=text], input[type=email], input[type=tel], input[type=url], textarea { font: inherit; font-size: 14px; color: var(--mi-text); background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: 10px; padding: 9px 11px; }
select { padding-right: 30px; appearance: none; background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%2364748b' stroke-width='2.5'%3E%3Cpath d='m6 9 6 6 6-6'/%3E%3C/svg%3E"); background-repeat: no-repeat; background-position: right 10px center; }
.chip { font: inherit; font-size: 13px; font-weight: 600; border: 1px solid var(--mi-line); background: var(--mi-surface); color: var(--mi-text); border-radius: 999px; padding: 7px 13px; cursor: pointer; }
.chip:hover { border-color: var(--mi-accent); }
.chip[aria-checked="true"] { background: var(--mi-accent-weak); color: var(--mi-accent); border-color: var(--mi-accent); }
.toast { position: fixed; bottom: 24px; left: 50%; transform: translateX(-50%) translateY(20px); background: var(--mi-text); color: var(--mi-surface); padding: 11px 18px; border-radius: 12px; font-size: 14px; font-weight: 500; opacity: 0; transition: .2s; pointer-events: none; z-index: 60; }
.toast.on { opacity: 1; transform: translateX(-50%); }
@media (max-width: 860px) {
  .bar-in { height: auto; flex-wrap: wrap; gap: 0 12px; padding-top: 10px; }
  .tabs { order: 3; width: 100%; overflow-x: auto; height: 46px; }
  .logo-t small { display: none; }
}
@media print { .bar, .toast { display: none !important; } body { background: #fff; } }
`;

const SHELL_JS = String.raw`
(function () {
  const root = document.documentElement;
  document.getElementById('theme-btn').onclick = () => {
    const t = root.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
    root.setAttribute('data-theme', t);
    try { localStorage.setItem('mi-theme', t); } catch (e) {}
    window.dispatchEvent(new Event('mi-theme'));
  };
  const btn = document.getElementById('acct-btn'), menu = document.getElementById('acct-menu');
  btn.onclick = e => { e.stopPropagation(); menu.hidden = !menu.hidden; btn.setAttribute('aria-expanded', String(!menu.hidden)); };
  document.addEventListener('click', e => { if (!menu.hidden && !menu.contains(e.target)) { menu.hidden = true; btn.setAttribute('aria-expanded', 'false'); } });
  document.addEventListener('keydown', e => { if (e.key === 'Escape') menu.hidden = true; });
})();
function toast(t) { const n = document.getElementById('toast'); n.textContent = t; n.classList.add('on'); clearTimeout(n._t); n._t = setTimeout(() => n.classList.remove('on'), 2000); }
async function apiSend(method, path, body) {
  const r = await fetch(path, { method, credentials: 'same-origin', headers: { 'Content-Type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
  if (r.status === 401) { location.href = '/signin?next=' + encodeURIComponent(location.pathname + location.search); throw new Error('signed out'); }
  const out = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(out.error || 'Something went wrong');
  return out;
}
`;

const REASONS = {
    expired: 'That sign-in link expired. Open Market Insights from the Member Hub again.',
    invalid: "We couldn't verify that sign-in link. Open Market Insights from the Member Hub again.",
    'not-eligible': 'Market Insights is for active Coconut Coast REALTORS® members, brokers and staff. If you think this is a mistake, contact the association office.',
    'signed-out': 'You have signed out.',
};

/** Public sign-in page: members get here when they open a member page without a session. */
export function renderSignin({ hubLaunchUrl, reason, devLogin }) {
    const msg = REASONS[reason] || '';
    return `<!doctype html>
<html lang="en" data-theme="light">
<head>
${head('Sign in · Market Insights', SIGNIN_CSS)}
</head>
<body>
<main class="si">
  <div class="si-card">
    <span class="logo-mark big">${icon('chart')}</span>
    <h1>Market Insights</h1>
    <p class="si-sub">Southwest Florida market reports, flyers and website charts for Coconut Coast REALTORS® members.</p>
    ${msg ? `<p class="si-msg${reason === 'signed-out' ? '' : ' warn'}" role="status">${esc(msg)}</p>` : ''}
    <ul class="si-list">
      <li><span class="tile">${icon('lock')}</span><div><b>Members only</b><span>Active REALTOR® members, brokers and association staff.</span></div></li>
      <li><span class="tile">${icon('hub')}</span><div><b>One sign-in</b><span>Use your Member Hub account. Matrix sign-in works too.</span></div></li>
    </ul>
    <a class="btn lg si-go" href="${esc(hubLaunchUrl)}">Continue with the Member Hub ${icon('arrow')}</a>
    ${devLogin ? `<a class="btn ghost si-go" href="/auth/dev">Local preview: sign in as a test member</a>` : ''}
    <p class="si-foot">Charts on agent websites stay public. Only the dashboard and tools need a sign-in.</p>
  </div>
</main>
<div class="toast" id="toast"></div>
</body>
</html>`;
}

const SIGNIN_CSS = `
.si { min-height: 100vh; display: grid; place-items: center; padding: 24px; }
.si-card { width: min(460px, 100%); background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: 20px; padding: 36px 32px 28px; box-shadow: var(--mi-shadow-lg); }
.logo-mark.big { width: 52px; height: 52px; border-radius: 14px; background: var(--mi-accent); color: #fff; display: grid; place-items: center; }
.logo-mark.big .ico { width: 28px; height: 28px; stroke-width: 2.2; }
.si h1 { font-size: 28px; font-weight: 800; letter-spacing: -.02em; margin: 18px 0 6px; }
.si-sub { color: var(--mi-muted); margin: 0 0 20px; line-height: 1.5; }
.si-msg { background: var(--mi-accent-weak); color: var(--mi-text); border-radius: 12px; padding: 12px 14px; font-size: 14px; line-height: 1.45; }
.si-msg.warn { background: var(--mi-bad-weak); }
.si-list { list-style: none; padding: 0; margin: 0 0 24px; display: grid; gap: 10px; }
.si-list li { display: flex; gap: 14px; align-items: center; border: 1px solid var(--mi-line); border-radius: 14px; padding: 12px 14px; }
.si-list b { display: block; font-size: 14.5px; }
.si-list span:not(.tile) { color: var(--mi-muted); font-size: 13px; }
.tile { width: 40px; height: 40px; border-radius: 10px; background: var(--mi-accent-weak); color: var(--mi-accent); display: grid; place-items: center; flex: none; }
.si-go { width: 100%; justify-content: center; margin-bottom: 10px; }
.si-foot { color: var(--mi-muted); font-size: 12.5px; text-align: center; margin: 12px 0 0; }
`;
