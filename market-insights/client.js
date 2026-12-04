/**
 * market-insights/client.js
 *
 * Browser code shared by the dashboard and the embed, inlined as a string (no build step, no chart library).
 * Every value from the API is written with textContent or as SVG text nodes, never as HTML.
 */

export const CLIENT_LIB = String.raw`
const MI = (() => {
  const MONTHS = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
  const SVGNS = 'http://www.w3.org/2000/svg';

  function monthLabel(p, short) {
    if (!p) return '';
    if (p.length === 10) { const [y, m, d] = p.split('-'); return MONTHS[+m - 1] + ' ' + (+d) + (short ? '' : ', ' + y); }
    const [y, m] = p.split('-');
    return MONTHS[+m - 1] + (short ? " '" + y.slice(2) : ' ' + y);
  }

  function fmt(v, f) {
    if (v == null || Number.isNaN(v)) return '—';
    switch (f) {
      case 'usd': return v >= 1e9 ? '$' + (v / 1e9).toFixed(2) + 'B' : v >= 1e6 ? '$' + (v / 1e6).toFixed(v >= 1e8 ? 0 : 2) + 'M' : '$' + Math.round(v).toLocaleString('en-US');
      case 'usd2': return '$' + Math.round(v).toLocaleString('en-US');
      case 'int': return Math.round(v).toLocaleString('en-US');
      case 'pct1': return (v * 100).toFixed(1) + '%';
      case 'dec1': return v.toFixed(1);
      case 'days': return Math.round(v) + (Math.round(v) === 1 ? ' day' : ' days');
      case 'sqft': return Math.round(v).toLocaleString('en-US') + ' sq ft';
      default: return String(v);
    }
  }

  function axisFmt(v, f) {
    if (f === 'usd' || f === 'usd2') return v >= 1e9 ? '$' + (v / 1e9).toFixed(1) + 'B' : v >= 1e6 ? '$' + (v / 1e6).toFixed(1) + 'M' : v >= 1e3 ? '$' + Math.round(v / 1e3) + 'K' : '$' + Math.round(v);
    if (f === 'pct1') return Math.round(v * 1000) / 10 + '%';
    if (f === 'dec1') return v.toFixed(1);
    if (f === 'int' || f === 'days' || f === 'sqft') return v >= 1e3 ? (v / 1e3).toFixed(v >= 1e4 ? 0 : 1) + 'K' : String(Math.round(v));
    return String(v);
  }

  /** Change from ref to cur: percent for amounts, points for percentages. dir = up|down|flat, tone = good|bad|neutral. */
  function delta(cur, ref, f, good) {
    if (cur == null || ref == null || (f !== 'pct1' && !ref)) return null;
    const d = f === 'pct1' ? (cur - ref) * 100 : (cur - ref) / Math.abs(ref) * 100;
    const dir = Math.abs(d) < 0.05 ? 'flat' : d > 0 ? 'up' : 'down';
    const tone = !good || dir === 'flat' ? 'neutral' : (dir === good ? 'good' : 'bad');
    const text = (d > 0 ? '+' : d < 0 ? '−' : '') + Math.abs(d).toFixed(1) + (f === 'pct1' ? ' pts' : '%');
    return { text, dir, tone };
  }

  function el(tag, attrs, text) {
    const n = document.createElement(tag);
    for (const k in attrs || {}) n.setAttribute(k, attrs[k]);
    if (text != null) n.textContent = text;
    return n;
  }
  function s(tag, attrs, text) {
    const n = document.createElementNS(SVGNS, tag);
    for (const k in attrs || {}) n.setAttribute(k, attrs[k]);
    if (text != null) n.textContent = text;
    return n;
  }

  function niceTicks(lo, hi, n) {
    if (lo === hi) { hi = lo + 1; lo = lo - 1; }
    const step0 = (hi - lo) / n, mag = Math.pow(10, Math.floor(Math.log10(step0)));
    const step = [1, 2, 2.5, 5, 10].map(x => x * mag).find(x => x >= step0);
    const out = [], top = Math.ceil(hi / step - 1e-9) * step;
    for (let v = Math.floor(lo / step) * step; v <= top + step * 0.001; v += step) out.push(+v.toFixed(10));
    return out;
  }

  /**
   * Line chart. opts: { periods, series: [{ name, values, color, dash, width }], format, height, zeroBase, onHover }
   * Redraws on resize. Hover shows a crosshair and a tooltip with every series.
   */
  function lineChart(host, opts) {
    host.textContent = '';
    host.classList.add('mi-chart');
    const tip = el('div', { class: 'mi-tip', role: 'status' });
    host.appendChild(tip);
    const svg = s('svg', { role: 'img', 'aria-label': opts.label || 'Chart' });
    host.appendChild(svg);
    const draw = () => {
      const W = Math.max(host.clientWidth, 280), H = opts.height || 300;
      const padL = 56, padR = 30, padT = 12, padB = 30;
      svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
      svg.setAttribute('height', H); svg.style.width = '100%'; svg.style.height = H + 'px';
      svg.textContent = '';
      const all = opts.series.flatMap(x => x.values).filter(v => v != null);
      if (!all.length) { svg.appendChild(s('text', { x: W / 2, y: H / 2, 'text-anchor': 'middle', class: 'mi-empty' }, 'No data for this selection')); return; }
      let lo = Math.min(...all), hi = Math.max(...all);
      if (opts.zeroBase === true && lo > 0) lo = 0;
      const pad = (hi - lo) * 0.08 || Math.abs(hi) * 0.1 || 1;
      const ticks = niceTicks(lo - (lo === 0 ? 0 : pad), hi + pad, 4);
      const y0 = ticks[0], y1 = ticks[ticks.length - 1];
      const n = opts.periods.length;
      const X = i => padL + (n <= 1 ? (W - padL - padR) / 2 : i * (W - padL - padR) / (n - 1));
      const Y = v => padT + (1 - (v - y0) / (y1 - y0 || 1)) * (H - padT - padB);
      const g = s('g', { class: 'mi-grid' });
      ticks.forEach(t => {
        g.appendChild(s('line', { x1: padL, x2: W - padR, y1: Y(t), y2: Y(t) }));
        g.appendChild(s('text', { x: padL - 8, y: Y(t) + 4, 'text-anchor': 'end' }, axisFmt(t, opts.format)));
      });
      const every = Math.max(1, Math.ceil(n / Math.max(2, Math.floor((W - padL) / 70))));
      opts.periods.forEach((p, i) => {
        if (i % every && i !== n - 1) return;
        if (i !== n - 1 && n - 1 - i < every * 0.6) return;
        g.appendChild(s('text', { x: X(i), y: H - 8, 'text-anchor': 'middle' }, monthLabel(p, true)));
      });
      svg.appendChild(g);
      opts.series.forEach(ser => {
        let d = '', pen = false;
        ser.values.forEach((v, i) => {
          if (v == null) { pen = false; return; }
          d += (pen ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(v).toFixed(1);
          pen = true;
        });
        if (ser.area) {
          const first = ser.values.findIndex(v => v != null), last = ser.values.length - 1 - [...ser.values].reverse().findIndex(v => v != null);
          svg.appendChild(s('path', { d: d + 'L' + X(last) + ' ' + Y(y0) + 'L' + X(first) + ' ' + Y(y0) + 'Z', fill: ser.color, 'fill-opacity': '0.08', stroke: 'none' }));
        }
        svg.appendChild(s('path', { d, fill: 'none', stroke: ser.color, 'stroke-width': ser.width || 2.25, 'stroke-dasharray': ser.dash ? '5 5' : '', 'stroke-linejoin': 'round', 'stroke-linecap': 'round' }));
      });
      const cross = s('line', { class: 'mi-cross', y1: padT, y2: H - padB, x1: 0, x2: 0, visibility: 'hidden' });
      svg.appendChild(cross);
      const dots = opts.series.map(ser => { const c = s('circle', { r: 4, fill: ser.color, stroke: 'var(--mi-surface)', 'stroke-width': 2, cx: 0, cy: 0, visibility: 'hidden' }); svg.appendChild(c); return c; });
      const move = ev => {
        const r = svg.getBoundingClientRect();
        const x = (ev.touches ? ev.touches[0].clientX : ev.clientX) - r.left;
        const i = Math.max(0, Math.min(n - 1, Math.round((x - padL) / ((W - padL - padR) / Math.max(1, n - 1)))));
        cross.setAttribute('x1', X(i)); cross.setAttribute('x2', X(i)); cross.setAttribute('visibility', 'visible');
        tip.textContent = '';
        tip.appendChild(el('div', { class: 'mi-tip-h' }, monthLabel(opts.periods[i])));
        opts.series.forEach((ser, k) => {
          const v = ser.values[i];
          dots[k].setAttribute('visibility', v == null ? 'hidden' : 'visible');
          if (v != null) { dots[k].setAttribute('cx', X(i)); dots[k].setAttribute('cy', Y(v)); }
          const row = el('div', { class: 'mi-tip-r' });
          const sw = el('span', { class: 'mi-sw' }); sw.style.background = ser.color;
          row.appendChild(sw); row.appendChild(el('span', {}, ser.name + ' '));
          row.appendChild(el('b', {}, fmt(v, opts.format)));
          tip.appendChild(row);
        });
        tip.style.display = 'block';
        const tx = X(i) + 14 + tip.offsetWidth > W ? X(i) - tip.offsetWidth - 14 : X(i) + 14;
        tip.style.left = tx + 'px'; tip.style.top = padT + 'px';
        if (opts.onHover) opts.onHover(i);
      };
      const leave = () => { tip.style.display = 'none'; cross.setAttribute('visibility', 'hidden'); dots.forEach(d => d.setAttribute('visibility', 'hidden')); if (opts.onHover) opts.onHover(null); };
      svg.onmousemove = move; svg.ontouchstart = move; svg.ontouchmove = move; svg.onmouseleave = leave;
    };
    draw();
    if (host._ro) host._ro.disconnect();
    host._ro = new ResizeObserver(() => draw());
    host._ro.observe(host);
  }

  function sparkline(values, color) {
    const v = values.filter(x => x != null);
    const svg = s('svg', { viewBox: '0 0 100 28', preserveAspectRatio: 'none', class: 'mi-spark', 'aria-hidden': 'true' });
    if (v.length < 2) return svg;
    const lo = Math.min(...v), hi = Math.max(...v);
    let d = '', pen = false;
    values.forEach((x, i) => {
      if (x == null) { pen = false; return; }
      d += (pen ? 'L' : 'M') + (i * 100 / (values.length - 1)).toFixed(1) + ' ' + (26 - (x - lo) / (hi - lo || 1) * 24).toFixed(1);
      pen = true;
    });
    svg.appendChild(s('path', { d, fill: 'none', stroke: color, 'stroke-width': 1.75, 'vector-effect': 'non-scaling-stroke' }));
    return svg;
  }

  async function api(path, params) {
    const q = new URLSearchParams();
    for (const k in params || {}) if (params[k] != null && params[k] !== '') q.set(k, params[k]);
    const r = await fetch('/api/market/' + path + (q.toString() ? '?' + q : ''));
    const body = await r.json();
    if (!r.ok) throw new Error(body.error || 'request failed');
    return body;
  }

  function shiftMonth(p, n) {
    const [y, m] = p.split('-').map(Number);
    return new Date(Date.UTC(y, m - 1 + n, 1)).toISOString().slice(0, 7);
  }

  return { fmt, delta, monthLabel, lineChart, sparkline, api, el, shiftMonth };
})();
`;

export const BASE_CSS = `
:root {
  --mi-brand: #12324a; --mi-accent: #1f8fb8; --mi-accent-2: #e0782f;
  --mi-bg: #f5f7fa; --mi-surface: #ffffff; --mi-text: #0f1b2a; --mi-muted: #5b6b7d; --mi-line: #e3e8ef; --mi-grid: #eef1f5;
  --mi-good: #0f8a5f; --mi-bad: #c2412d; --mi-radius: 14px;
  --mi-font: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
}
@media (prefers-color-scheme: dark) {
  :root:not(.mi-light) { --mi-bg: #0c1420; --mi-surface: #131e2c; --mi-text: #e8eef5; --mi-muted: #93a3b5; --mi-line: #223144; --mi-grid: #1b2838; --mi-good: #3fc08f; --mi-bad: #f07d68; }
}
* { box-sizing: border-box; }
body { margin: 0; font-family: var(--mi-font); color: var(--mi-text); background: var(--mi-bg); -webkit-font-smoothing: antialiased; }
.mi-chart { position: relative; width: 100%; }
.mi-chart svg { display: block; overflow: hidden; max-width: 100%; }
.mi-grid line { stroke: var(--mi-grid); stroke-width: 1; }
.mi-grid text { fill: var(--mi-muted); font-size: 11.5px; font-family: var(--mi-font); }
.mi-empty { fill: var(--mi-muted); font-size: 14px; }
.mi-cross { stroke: var(--mi-muted); stroke-dasharray: 3 3; stroke-width: 1; }
.mi-tip { display: none; position: absolute; z-index: 5; pointer-events: none; background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: 10px; padding: 8px 10px; font-size: 12.5px; box-shadow: 0 6px 24px rgba(15, 27, 42, .12); min-width: 150px; }
.mi-tip-h { font-weight: 700; margin-bottom: 4px; }
.mi-tip-r { display: flex; align-items: center; gap: 6px; white-space: nowrap; color: var(--mi-muted); }
.mi-tip-r b { color: var(--mi-text); margin-left: auto; padding-left: 10px; }
.mi-sw { width: 10px; height: 10px; border-radius: 3px; display: inline-block; }
.mi-spark { width: 100%; height: 28px; display: block; }
.d-good { color: var(--mi-good); } .d-bad { color: var(--mi-bad); } .d-neutral { color: var(--mi-muted); }
`;

/** Escapes text for HTML element content and attribute values. */
export function esc(v) {
    return String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
}

/** JSON safe to place inside <script>. */
export function scriptJson(v) {
    return JSON.stringify(v ?? null).replace(/</g, '\\u003c').replace(/[\u2028\u2029]/g, c => '\\u' + c.charCodeAt(0).toString(16));
}
