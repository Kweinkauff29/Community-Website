/**
 * market-insights/embed.js
 *
 * Public chart card for agent and broker websites, in an iframe:
 *   /embed?area=city:BONITA SPRINGS&type=sf&band=500k-1m&metric=median_sold_price&months=24&agent=<id>&theme=dark
 * The numbers are read on the server and written into the page (the market API is members only).
 * Branding: ?agent=<public id> (a member's saved branding, if they allow it on embeds) or ?site=<SNEAK site_key>.
 * Tells the parent page its height (postMessage 'market-insights:height') so the iframe can fit it.
 */

import { CLIENT_LIB, BASE_CSS, esc, scriptJson } from './client.js';

export function renderEmbed({ brand, data, theme } = {}) {
    const accent = brand?.secondary || brand?.primary || null;
    const brandCss = accent ? `:root{--mi-accent:${accent};}` : '';
    const site = brand?.website ? brand.website.replace(/^https:\/\//, '').replace(/\/$/, '') : '';
    return `<!doctype html>
<html lang="en" data-theme="${theme === 'dark' ? 'dark' : 'light'}">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Market Insights</title>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;600;700;800&display=swap" rel="stylesheet">
<style>${BASE_CSS}${EMBED_CSS}${brandCss}</style>
</head>
<body>
<article class="e">
  <header class="e-h">
    <div>
      <div class="e-l" id="e-label">${esc(data?.meta.label || 'Market data unavailable')}</div>
      <div class="e-a" id="e-area"></div>
    </div>
    <div class="e-v">
      <div class="e-n" id="e-value">—</div>
      <div id="e-delta"></div>
    </div>
  </header>
  <div id="e-chart"></div>
  ${brand ? `<footer class="e-f">
    ${brand.photo ? `<img class="e-ph" src="${esc(brand.photo)}" alt="">` : ''}
    <div class="e-b"><b>${esc(brand.name || '')}</b><span>${esc([brand.brokerage, brand.phone].filter(Boolean).join(' · '))}</span></div>
    ${brand.logo ? `<img class="e-logo" src="${esc(brand.logo)}" alt="${esc(brand.brokerage || '')}">` : ''}
    ${!brand.logo && brand.website ? `<a class="e-more" href="${esc(brand.website)}" target="_blank" rel="noopener">${esc(site)}</a>` : ''}
  </footer>` : ''}
  <p class="e-src">${esc(data?.source || '')}</p>
</article>
<script>
${CLIENT_LIB}
const DATA = ${scriptJson(data)};
${EMBED_JS}
</script>
</body>
</html>`;
}

const EMBED_CSS = `
html, body { background: transparent; }
.e { background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: var(--mi-radius); padding: 18px 20px 12px; max-width: 100%; }
.e-h { display: flex; justify-content: space-between; gap: 12px; align-items: flex-start; margin-bottom: 8px; }
.e-l { font-weight: 700; font-size: 15.5px; }
.e-a { color: var(--mi-muted); font-size: 13px; margin-top: 3px; }
.e-v { text-align: right; }
.e-n { font-size: 28px; font-weight: 800; letter-spacing: -.025em; line-height: 1.1; margin-bottom: 6px; }
.e-f { display: flex; align-items: center; gap: 10px; margin-top: 10px; padding-top: 12px; border-top: 1px solid var(--mi-grid); }
.e-ph { width: 38px; height: 38px; border-radius: 50%; object-fit: cover; }
.e-b { font-size: 13px; display: grid; gap: 1px; min-width: 0; }
.e-b span { color: var(--mi-muted); }
.e-logo { margin-left: auto; max-height: 30px; max-width: 120px; object-fit: contain; }
.e-more { margin-left: auto; color: var(--mi-accent); font-size: 13px; font-weight: 600; text-decoration: none; white-space: nowrap; }
.e-src { color: var(--mi-muted); font-size: 10.5px; margin: 10px 0 0; line-height: 1.4; }
`;

const EMBED_JS = String.raw`
const fit = () => parent.postMessage({ type: 'market-insights:height', height: document.documentElement.scrollHeight }, '*');
if (DATA) {
  const m = DATA.meta;
  document.getElementById('e-area').textContent = DATA.label + ' · ' + MI.monthLabel(DATA.period);
  document.getElementById('e-value').textContent = MI.fmt(DATA.value, m.format);
  const d = MI.delta(DATA.value, DATA.yoy, m.format, m.good);
  const dd = MI.el('span', { class: 'pill-d d-' + (d ? d.tone : 'neutral') }, d ? (d.dir === 'up' ? '▲ ' : d.dir === 'down' ? '▼ ' : '') + d.text + ' ' : '— ');
  dd.appendChild(MI.el('small', {}, 'vs last year'));
  document.getElementById('e-delta').appendChild(dd);
  MI.lineChart(document.getElementById('e-chart'), { periods: DATA.periods, series: [{ name: DATA.label, values: DATA.values, color: 'var(--mi-accent)', area: true }], format: m.format, height: 200, zeroBase: false, label: m.label });
}
fit();
new ResizeObserver(fit).observe(document.body);
`;
