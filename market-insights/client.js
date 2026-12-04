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
      case 'dec0': return Math.round(v).toLocaleString('en-US');
      case 'pct2raw': return v.toFixed(2) + '%';
      case 'days': return Math.round(v) + (Math.round(v) === 1 ? ' day' : ' days');
      case 'sqft': return Math.round(v).toLocaleString('en-US') + ' sq ft';
      default: return String(v);
    }
  }

  function axisFmt(v, f) {
    if (f === 'usd' || f === 'usd2') return v >= 1e9 ? '$' + (v / 1e9).toFixed(1) + 'B' : v >= 1e6 ? '$' + (v / 1e6).toFixed(1) + 'M' : v >= 1e3 ? '$' + Math.round(v / 1e3) + 'K' : '$' + Math.round(v);
    if (f === 'pct1') return Math.round(v * 1000) / 10 + '%';
    if (f === 'dec1') return v.toFixed(1);
    if (f === 'pct2raw') return v.toFixed(1) + '%';
    if (f === 'dec0') return String(Math.round(v));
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
    const lab = (i, short) => opts.labels ? opts.labels[i] : monthLabel(opts.periods[i], short);
    const ov = opts.overlay && opts.overlay.values.some(v => v != null) ? opts.overlay : null;
    const draw = () => {
      const W = Math.max(host.clientWidth, 280), H = opts.height || 300;
      const padL = 56, padR = ov ? 50 : 30, padT = 12, padB = 30;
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
        g.appendChild(s('text', { x: X(i), y: H - 8, 'text-anchor': 'middle' }, lab(i, true)));
      });
      svg.appendChild(g);
      let OY = null;
      if (ov) {
        const ovals = ov.values.filter(v => v != null);
        const ot = niceTicks(Math.min(...ovals) * 0.95, Math.max(...ovals) * 1.05, 4);
        const o0 = ot[0], o1 = ot[ot.length - 1];
        OY = v => padT + (1 - (v - o0) / (o1 - o0 || 1)) * (H - padT - padB);
        ot.forEach(t => g.appendChild(s('text', { x: W - padR + 8, y: OY(t) + 4, 'text-anchor': 'start', fill: ov.color }, axisFmt(t, ov.format))));
        let d = '', pen = false;
        ov.values.forEach((v, i) => { if (v == null) { pen = false; return; } d += (pen ? 'L' : 'M') + X(i).toFixed(1) + ' ' + OY(v).toFixed(1); pen = true; });
        svg.appendChild(s('path', { d, fill: 'none', stroke: ov.color, 'stroke-width': 1.75, 'stroke-dasharray': '2 4', 'stroke-linecap': 'round' }));
      }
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
        tip.appendChild(el('div', { class: 'mi-tip-h' }, lab(i, false)));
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
        if (ov) {
          const row = el('div', { class: 'mi-tip-r' });
          const sw = el('span', { class: 'mi-sw' }); sw.style.background = ov.color;
          row.appendChild(sw); row.appendChild(el('span', {}, ov.name + ' '));
          row.appendChild(el('b', {}, fmt(ov.values[i], ov.format)));
          tip.appendChild(row);
        }
        tip.style.display = 'block';
        const tx = X(i) + 14 + tip.offsetWidth > W ? X(i) - tip.offsetWidth - 14 : X(i) + 14;
        tip.style.left = tx + 'px'; tip.style.top = padT + 'px';
        if (opts.onHover) opts.onHover(i);
      };
      const leave = () => { tip.style.display = 'none'; cross.setAttribute('visibility', 'hidden'); dots.forEach(d => d.setAttribute('visibility', 'hidden')); if (opts.onHover) opts.onHover(null); };
      svg.onmousemove = move; svg.ontouchstart = move; svg.ontouchmove = move; svg.onmouseleave = leave;
      if (opts.onClick) {
        svg.style.cursor = 'pointer';
        svg.onclick = ev => {
          const r = svg.getBoundingClientRect();
          const x = ev.clientX - r.left, y = (ev.clientY - r.top) * (H / r.height);
          const i = Math.max(0, Math.min(n - 1, Math.round((x * (W / r.width) - padL) / ((W - padL - padR) / Math.max(1, n - 1)))));
          let best = 0, dist = Infinity;
          opts.series.forEach((ser, k) => { const v = ser.values[i]; if (v != null && Math.abs(Y(v) - y) < dist) { dist = Math.abs(Y(v) - y); best = k; } });
          opts.onClick(i, best);
        };
      }
    };
    draw();
    if (host._ro) host._ro.disconnect();
    host._ro = new ResizeObserver(() => draw());
    host._ro.observe(host);
  }

  /**
   * Grouped column chart. opts: { labels, series: [{ name, values, color }], format, height, label }
   * Hovering a column group shows every series' value.
   */
  function barChart(host, opts) {
    host.textContent = '';
    host.classList.add('mi-chart');
    const tip = el('div', { class: 'mi-tip', role: 'status' });
    host.appendChild(tip);
    const svg = s('svg', { role: 'img', 'aria-label': opts.label || 'Chart' });
    host.appendChild(svg);
    const draw = () => {
      const W = Math.max(host.clientWidth, 280), H = opts.height || 300;
      const n = opts.labels.length;
      const rot = n > 6 && (W - 60) / n < 90;
      const padL = 56, padR = 16, padT = 16, padB = rot ? 78 : 34;
      svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
      svg.setAttribute('height', H); svg.style.width = '100%'; svg.style.height = H + 'px';
      svg.textContent = '';
      const all = opts.series.flatMap(x => x.values).filter(v => v != null);
      if (!all.length) { svg.appendChild(s('text', { x: W / 2, y: H / 2, 'text-anchor': 'middle', class: 'mi-empty' }, 'No data for this selection')); return; }
      const lo = Math.min(0, ...all), hi = Math.max(0, ...all);
      const ticks = niceTicks(lo, hi, 4), y0 = ticks[0], y1 = ticks[ticks.length - 1];
      const Y = v => padT + (1 - (v - y0) / (y1 - y0 || 1)) * (H - padT - padB);
      const g = s('g', { class: 'mi-grid' });
      ticks.forEach(t => {
        g.appendChild(s('line', { x1: padL, x2: W - padR, y1: Y(t), y2: Y(t) }));
        g.appendChild(s('text', { x: padL - 8, y: Y(t) + 4, 'text-anchor': 'end' }, axisFmt(t, opts.format)));
      });
      svg.appendChild(g);
      const slot = (W - padL - padR) / n, k = opts.series.length;
      const bw = Math.min(46, slot * 0.72 / k);
      opts.labels.forEach((l, i) => {
        const cx = padL + slot * (i + 0.5);
        const t = s('text', rot ? { x: cx, y: H - padB + 14, 'text-anchor': 'end', transform: 'rotate(-35 ' + cx + ' ' + (H - padB + 14) + ')' } : { x: cx, y: H - 10, 'text-anchor': 'middle' }, l.length > 22 ? l.slice(0, 21) + '…' : l);
        g.appendChild(t);
        opts.series.forEach((ser, j) => {
          const v = ser.values[i];
          if (v == null) return;
          const x = cx - (bw * k) / 2 + j * bw;
          const top = Math.min(Y(v), Y(0)), h = Math.max(1, Math.abs(Y(v) - Y(0)));
          svg.appendChild(s('rect', { x: x + 1, y: top, width: Math.max(2, bw - 2), height: h, rx: 3, fill: ser.color }));
        });
        const hit = s('rect', { x: padL + slot * i, y: padT, width: slot, height: H - padT - padB, fill: 'transparent' });
        if (opts.onClick) {
          hit.style.cursor = 'pointer';
          hit.onclick = e => {  // which bar in the group was clicked
            const b = svg.getBoundingClientRect(), x = (e.clientX - b.left) * W / b.width;
            opts.onClick(i, Math.max(0, Math.min(k - 1, Math.floor((x - (cx - (bw * k) / 2)) / bw))));
          };
        }
        hit.onmouseenter = hit.ontouchstart = () => {
          tip.textContent = '';
          tip.appendChild(el('div', { class: 'mi-tip-h' }, l));
          opts.series.forEach(ser => {
            const row = el('div', { class: 'mi-tip-r' });
            const sw = el('span', { class: 'mi-sw' }); sw.style.background = ser.color;
            row.appendChild(sw); row.appendChild(el('span', {}, ser.name + ' '));
            row.appendChild(el('b', {}, fmt(ser.values[i], opts.format)));
            tip.appendChild(row);
          });
          tip.style.display = 'block';
          const tx = cx + 14 + tip.offsetWidth > W ? cx - tip.offsetWidth - 14 : cx + 14;
          tip.style.left = tx + 'px'; tip.style.top = padT + 'px';
        };
        svg.appendChild(hit);
      });
      svg.onmouseleave = () => { tip.style.display = 'none'; };
    };
    draw();
    if (host._ro) host._ro.disconnect();
    host._ro = new ResizeObserver(() => draw());
    host._ro.observe(host);
  }

  /** PNG of a chart's SVG with theme colors resolved (CSS variables don't survive serialization). */
  async function chartPng(svg, title, footer) {
    const cs = getComputedStyle(document.documentElement);
    const resolve = v => v && v.includes('var(') ? v.replace(/var\((--[\w-]+)\)/g, (_, n) => cs.getPropertyValue(n).trim()) : v;
    const clone = svg.cloneNode(true);
    const src = [svg, ...svg.querySelectorAll('*')], dst = [clone, ...clone.querySelectorAll('*')];
    src.forEach((n, i) => {
      const c = getComputedStyle(n), d = dst[i];
      for (const a of ['fill', 'stroke']) { const v = d.getAttribute(a); d.setAttribute(a, v ? resolve(v) : c[a]); }
      if (n.tagName === 'text') { d.setAttribute('font-family', 'Inter, Arial, sans-serif'); d.setAttribute('font-size', c.fontSize); d.setAttribute('font-weight', c.fontWeight); }
      if (c.visibility === 'hidden' || d.getAttribute('visibility') === 'hidden') d.remove();
    });
    const vb = svg.viewBox.baseVal, scale = 2, head = 56, foot = 34;
    clone.setAttribute('width', vb.width); clone.setAttribute('height', vb.height);
    clone.setAttribute('xmlns', SVGNS);
    const url = URL.createObjectURL(new Blob([new XMLSerializer().serializeToString(clone)], { type: 'image/svg+xml' }));
    const img = new Image();
    await new Promise((ok, bad) => { img.onload = ok; img.onerror = bad; img.src = url; });
    const cv = document.createElement('canvas');
    cv.width = (vb.width + 40) * scale; cv.height = (vb.height + head + foot) * scale;
    const x = cv.getContext('2d');
    x.scale(scale, scale);
    x.fillStyle = cs.getPropertyValue('--mi-surface').trim() || '#fff'; x.fillRect(0, 0, vb.width + 40, vb.height + head + foot);
    x.fillStyle = cs.getPropertyValue('--mi-text').trim() || '#000'; x.font = '700 17px Inter, Arial, sans-serif'; x.fillText(title.slice(0, 110), 20, 30);
    x.drawImage(img, 20, head, vb.width, vb.height);
    x.fillStyle = cs.getPropertyValue('--mi-muted').trim() || '#666'; x.font = '11px Inter, Arial, sans-serif'; x.fillText(footer.slice(0, 160), 20, vb.height + head + 22);
    URL.revokeObjectURL(url);
    return new Promise(ok => cv.toBlob(ok, 'image/png'));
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
    const r = await fetch('/api/market/' + path + (q.toString() ? '?' + q : ''), { credentials: 'same-origin' });
    if (r.status === 401) { location.href = '/signin?next=' + encodeURIComponent(location.pathname + location.search); throw new Error('signed out'); }
    const body = await r.json();
    if (!r.ok) throw new Error(body.error || 'request failed');
    return body;
  }

  function shiftMonth(p, n) {
    const [y, m] = p.split('-').map(Number);
    return new Date(Date.UTC(y, m - 1 + n, 1)).toISOString().slice(0, 7);
  }

  return { fmt, delta, monthLabel, lineChart, barChart, chartPng, sparkline, api, el, shiftMonth };
})();
`;

export const BASE_CSS = `
:root {
  --mi-bg: #f6f7f9; --mi-surface: #ffffff; --mi-surface-2: #f9fafb; --mi-text: #0f172a; --mi-muted: #64748b; --mi-line: #e4e7ec; --mi-grid: #eef0f3;
  --mi-accent: #0b63e5; --mi-accent-hover: #0954c4; --mi-accent-weak: #eaf2ff; --mi-accent-2: #f08a24; --mi-brand: #0b63e5;
  --mi-good: #157a45; --mi-good-weak: #e6f5ec; --mi-bad: #c0352b; --mi-bad-weak: #fdecea; --mi-neutral-weak: #f1f3f6;
  --mi-radius: 16px; --mi-radius-sm: 10px;
  --mi-shadow: 0 1px 2px rgba(16, 24, 40, .04), 0 1px 3px rgba(16, 24, 40, .06);
  --mi-shadow-lg: 0 12px 32px rgba(16, 24, 40, .12);
  --mi-font: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;
  color-scheme: light;
}
:root[data-theme="dark"] {
  --mi-bg: #0b0f15; --mi-surface: #141a22; --mi-surface-2: #10151c; --mi-text: #f1f5f9; --mi-muted: #94a3b8; --mi-line: #263040; --mi-grid: #1c2430;
  --mi-accent: #4d8dff; --mi-accent-hover: #6ea2ff; --mi-accent-weak: #15284a; --mi-brand: #4d8dff;
  --mi-good: #4cc38a; --mi-good-weak: #10301f; --mi-bad: #f2786d; --mi-bad-weak: #3a1715; --mi-neutral-weak: #1c2430;
  --mi-shadow: 0 1px 2px rgba(0, 0, 0, .3); --mi-shadow-lg: 0 12px 32px rgba(0, 0, 0, .45);
  color-scheme: dark;
}
* { box-sizing: border-box; }
body { margin: 0; font-family: var(--mi-font); color: var(--mi-text); background: var(--mi-bg); -webkit-font-smoothing: antialiased; font-feature-settings: 'cv11', 'ss01'; }
.mi-chart { position: relative; width: 100%; }
.mi-chart svg { display: block; overflow: hidden; max-width: 100%; }
.mi-grid line { stroke: var(--mi-grid); stroke-width: 1; }
.mi-grid text { fill: var(--mi-muted); font-size: 11.5px; font-family: var(--mi-font); }
.mi-empty { fill: var(--mi-muted); font-size: 14px; }
.mi-cross { stroke: var(--mi-muted); stroke-dasharray: 3 3; stroke-width: 1; }
.mi-tip { display: none; position: absolute; z-index: 5; pointer-events: none; background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: 12px; padding: 10px 12px; font-size: 12.5px; box-shadow: var(--mi-shadow-lg); min-width: 160px; }
.mi-tip-h { font-weight: 700; margin-bottom: 4px; }
.mi-tip-r { display: flex; align-items: center; gap: 6px; white-space: nowrap; color: var(--mi-muted); }
.mi-tip-r b { color: var(--mi-text); margin-left: auto; padding-left: 10px; }
.mi-sw { width: 10px; height: 10px; border-radius: 3px; display: inline-block; }
.mi-spark { width: 100%; height: 30px; display: block; }
.d-good { color: var(--mi-good); } .d-bad { color: var(--mi-bad); } .d-neutral { color: var(--mi-muted); }
.pill-d { display: inline-flex; align-items: center; gap: 4px; border-radius: 999px; padding: 3px 9px; font-size: 12px; font-weight: 600; white-space: nowrap; background: var(--mi-neutral-weak); color: var(--mi-muted); }
.pill-d.d-good { background: var(--mi-good-weak); color: var(--mi-good); }
.pill-d.d-bad { background: var(--mi-bad-weak); color: var(--mi-bad); }
.pill-d small { font-weight: 500; opacity: .8; font-size: 11.5px; }
.ico { width: 20px; height: 20px; fill: none; stroke: currentColor; stroke-width: 1.8; stroke-linecap: round; stroke-linejoin: round; flex: none; }
`;

/** Simple line icons (24x24, stroke = currentColor). Server and browser both use them. */
export const ICONS = {
  logo: '<path d="M4 20V10l8-6 8 6v10"/><path d="M9 20v-5h6v5"/><path d="M8.5 11.5h0"/>',
  tag: '<path d="M20.6 13.4 13.4 20.6a2 2 0 0 1-2.8 0L3 13V3h10l7.6 7.6a2 2 0 0 1 0 2.8Z"/><circle cx="7.5" cy="7.5" r="1.5"/>',
  key: '<circle cx="7.5" cy="15.5" r="4.5"/><path d="m10.7 12.3 9.3-9.3M16 7l3 3M14 9l2 2"/>',
  stack: '<path d="m12 3 9 5-9 5-9-5 9-5Z"/><path d="m3 13 9 5 9-5"/>',
  clock: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
  calendar: '<rect x="3" y="5" width="18" height="16" rx="2"/><path d="M3 10h18M8 3v4M16 3v4"/>',
  percent: '<path d="M19 5 5 19"/><circle cx="7" cy="7" r="2.5"/><circle cx="17" cy="17" r="2.5"/>',
  sparkle: '<path d="M12 3l1.9 5.1L19 10l-5.1 1.9L12 17l-1.9-5.1L5 10l5.1-1.9L12 3Z"/><path d="M19 17v4M17 19h4"/>',
  cash: '<rect x="2.5" y="6" width="19" height="12" rx="2"/><circle cx="12" cy="12" r="2.5"/><path d="M6 9.5v0M18 14.5v0"/>',
  chart: '<path d="M3 20h18"/><path d="m4 15 5-5 4 4 7-7"/><path d="M15 7h5v5"/>',
  grid: '<rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/>',
  share: '<path d="M4 12v7a1 1 0 0 0 1 1h14a1 1 0 0 0 1-1v-7"/><path d="M12 3v12M7 8l5-5 5 5"/>',
  code: '<path d="m8 8-5 4 5 4M16 8l5 4-5 4M13.5 5l-3 14"/>',
  download: '<path d="M12 3v12M7 10l5 5 5-5"/><path d="M4 20h16"/>',
  print: '<path d="M6 9V3h12v6"/><rect x="3" y="9" width="18" height="8" rx="2"/><path d="M6 14h12v7H6z"/>',
  image: '<rect x="3" y="3" width="18" height="18" rx="2"/><circle cx="9" cy="9" r="2"/><path d="m21 15-5-5L5 21"/>',
  palette: '<path d="M12 3a9 9 0 1 0 0 18c1.2 0 2-.8 2-1.8 0-.5-.2-.9-.5-1.2-.3-.3-.5-.7-.5-1.2 0-1 .8-1.8 1.8-1.8H17a4 4 0 0 0 4-4c0-4.4-4-8-9-8Z"/><circle cx="7.5" cy="11.5" r="1"/><circle cx="10.5" cy="7.5" r="1"/><circle cx="15.5" cy="8.5" r="1"/>',
  sun: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>',
  moon: '<path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8Z"/>',
  user: '<circle cx="12" cy="8" r="4"/><path d="M4 21a8 8 0 0 1 16 0"/>',
  logout: '<path d="M15 4h3a2 2 0 0 1 2 2v12a2 2 0 0 1-2 2h-3"/><path d="M10 17l-5-5 5-5M5 12h11"/>',
  lock: '<rect x="4" y="11" width="16" height="10" rx="2"/><path d="M8 11V7a4 4 0 0 1 8 0v4"/>',
  check: '<path d="m5 12 5 5L20 7"/>',
  link: '<path d="M10 14a4 4 0 0 0 5.7 0l3-3a4 4 0 0 0-5.7-5.7l-1 1"/><path d="M14 10a4 4 0 0 0-5.7 0l-3 3a4 4 0 0 0 5.7 5.7l1-1"/>',
  upload: '<path d="M12 21V9M7 14l5-5 5 5"/><path d="M4 4h16"/>',
  trash: '<path d="M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3"/>',
  arrow: '<path d="M5 12h14M13 6l6 6-6 6"/>',
  hub: '<path d="M3 21h18M5 21V9l7-5 7 5v12"/><path d="M10 21v-6h4v6"/>',
};

export function icon(name, cls = 'ico') {
    return `<svg class="${cls}" viewBox="0 0 24 24" aria-hidden="true">${ICONS[name] || ''}</svg>`;
}

/** Which icon each headline metric gets. */
export const METRIC_ICONS = {
    median_sold_price: 'tag', units_sold: 'key', active_inventory: 'stack', months_supply: 'calendar',
    median_days_to_contract: 'clock', avg_sale_to_list: 'percent', new_listings: 'sparkle', pct_cash: 'cash',
};

/** Sets data-theme before first paint: saved choice, else light. */
export const THEME_BOOT = "(function(){try{var t=localStorage.getItem('mi-theme');if(t==='dark'||t==='light')document.documentElement.setAttribute('data-theme',t);}catch(e){}})();";

/** Escapes text for HTML element content and attribute values. */
export function esc(v) {
    return String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
}

/** JSON safe to place inside <script>. */
export function scriptJson(v) {
    return JSON.stringify(v ?? null).replace(/</g, '\\u003c').replace(/[\u2028\u2029]/g, c => '\\u' + c.charCodeAt(0).toString(16));
}
