/**
 * market-insights/embed.js
 *
 * Chart card for agent and broker websites, in an iframe:
 *   /embed?area=city:BONITA SPRINGS&type=sf&band=500k-1m&metric=median_sold_price&months=24&site=<site_key>&theme=light|dark
 * Updates itself monthly. With ?site= it carries the agent's SNEAK branding (photo, name, brokerage, colors).
 * Tells the parent page its height (postMessage 'market-insights:height') so the iframe can fit it.
 */

import { CLIENT_LIB, BASE_CSS, esc, scriptJson } from './client.js';

export function renderEmbed({ brand } = {}) {
    const accent = brand?.secondary || brand?.primary || null;
    const brandCss = brand ? `:root{${brand.primary ? `--mi-brand:${brand.primary};` : ''}${accent ? `--mi-accent:${accent};` : ''}}` : '';
    return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Market Insights</title>
<link href="https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;600;700;800&display=swap" rel="stylesheet">
<style>${BASE_CSS}${EMBED_CSS}${brandCss}</style>
</head>
<body>
<article class="e">
  <header class="e-h">
    <div>
      <div class="e-l" id="e-label">Loading…</div>
      <div class="e-a" id="e-area"></div>
    </div>
    <div class="e-v">
      <div class="e-n" id="e-value">—</div>
      <div class="e-d" id="e-delta"></div>
    </div>
  </header>
  <div id="e-chart"></div>
  <footer class="e-f">
    ${brand ? `<div class="e-b">${brand.photo ? `<img src="${esc(brand.photo)}" alt="">` : ''}<div><b>${esc(brand.name || '')}</b><span>${esc([brand.brokerage, brand.phone].filter(Boolean).join(' · '))}</span></div></div>` : ''}
    <a class="e-more" id="e-more" target="_blank" rel="noopener">Full market report →</a>
  </footer>
  <p class="e-src" id="e-src"></p>
</article>
<script>
${CLIENT_LIB}
const BRAND = ${scriptJson(brand)};
${EMBED_JS}
</script>
</body>
</html>`;
}

const EMBED_CSS = `
html, body { background: transparent; }
.e { background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: var(--mi-radius); padding: 16px 18px 12px; max-width: 100%; }
.e-h { display: flex; justify-content: space-between; gap: 12px; align-items: flex-start; margin-bottom: 6px; }
.e-l { font-weight: 700; font-size: 15px; }
.e-a { color: var(--mi-muted); font-size: 12.5px; margin-top: 2px; }
.e-v { text-align: right; }
.e-n { font-size: 26px; font-weight: 800; letter-spacing: -.02em; line-height: 1.1; }
.e-d { font-size: 12px; font-weight: 600; margin-top: 2px; }
.e-d small { color: var(--mi-muted); font-weight: 500; }
.e-f { display: flex; justify-content: space-between; align-items: center; gap: 10px; margin-top: 8px; padding-top: 10px; border-top: 1px solid var(--mi-grid); }
.e-b { display: flex; gap: 8px; align-items: center; font-size: 12.5px; }
.e-b img { width: 32px; height: 32px; border-radius: 50%; object-fit: cover; }
.e-b b { display: block; }
.e-b span { color: var(--mi-muted); }
.e-more { color: var(--mi-accent); font-size: 12.5px; font-weight: 700; text-decoration: none; margin-left: auto; white-space: nowrap; }
.e-src { color: var(--mi-muted); font-size: 10.5px; margin: 8px 0 0; }
`;

const EMBED_JS = String.raw`
const q = new URLSearchParams(location.search);
if (q.get('theme') === 'light') document.documentElement.classList.add('mi-light');
const seg = (q.get('area') || 'all') + '|' + (q.get('type') || 'all') + '|' + (q.get('band') || 'all');
const metric = q.get('metric') || 'median_sold_price';
const months = Math.min(Math.max(parseInt(q.get('months') || '24', 10) || 24, 6), 120);
const fit = () => parent.postMessage({ type: 'market-insights:height', height: document.documentElement.scrollHeight }, '*');
(async () => {
  const opt = await MI.api('options');
  const m = opt.metrics[metric] || opt.metrics.median_sold_price;
  const key = opt.metrics[metric] ? metric : 'median_sold_price';
  const to = opt.latestComplete, from = MI.shiftMonth(to, -(months - 1));
  const [sum, ser] = await Promise.all([MI.api('summary', { seg, period: to }), MI.api('series', { seg, metrics: key, from, to })]);
  document.getElementById('e-label').textContent = m.label;
  document.getElementById('e-area').textContent = sum.label + ' · ' + MI.monthLabel(to);
  const v = sum.metrics[key];
  document.getElementById('e-value').textContent = MI.fmt(v.value, m.format);
  const d = MI.delta(v.value, v.yoy, m.format, m.good), dd = document.getElementById('e-delta');
  dd.className = 'e-d d-' + (d ? d.tone : 'neutral');
  dd.textContent = d ? (d.dir === 'up' ? '▲ ' : d.dir === 'down' ? '▼ ' : '') + d.text + ' ' : '';
  dd.appendChild(MI.el('small', {}, 'vs last year'));
  MI.lineChart(document.getElementById('e-chart'), { periods: ser.periods, series: [{ name: sum.label, values: ser.series[key], color: 'var(--mi-accent)', area: true }], format: m.format, height: 200, zeroBase: false, label: m.label });
  const p = new URLSearchParams({ metric: key });
  const [area, type, band] = seg.split('|');
  if (area !== 'all') p.set('area', area); if (type !== 'all') p.set('type', type); if (band !== 'all') p.set('band', band);
  if (BRAND && BRAND.site) p.set('site', BRAND.site);
  document.getElementById('e-more').href = location.origin + '/?' + p;
  document.getElementById('e-src').textContent = 'Southwest Florida MLS data via Coconut Coast REALTORS®. Residential sales; deemed reliable but not guaranteed.';
  fit();
})().catch(e => { document.getElementById('e-label').textContent = 'Market data unavailable'; fit(); });
new ResizeObserver(fit).observe(document.body);
`;
