/**
 * market-insights/api.js
 *
 * Read-only market data from the mls-history D1 database (binding HISTORY). No Bridge calls.
 * A segment is `area|type|band`: area = all | county:Lee | city:NAPLES | zip:34135.
 * Every request value is checked against a fixed pattern or list before it reaches SQL.
 */

import { METRICS, METRIC_KEYS, TYPES, BANDS, SOURCE_NOTE } from './metrics-meta.js';

const SEG_RE = /^(all|county:[A-Za-z]+|city:[A-Z0-9 .'-]{2,40}|zip:\d{5})\|([a-z]+)\|([a-z0-9-]+)$/;
const PERIOD_RE = /^\d{4}-\d{2}$/;
const DAY_RE = /^\d{4}-\d{2}-\d{2}$/;

export class BadRequest extends Error {}

export function parseSeg(v) {
    const seg = v || 'all|all|all';
    const m = SEG_RE.exec(seg);
    if (!m || !(m[2] in TYPES) || !(m[3] in BANDS)) throw new BadRequest(`unknown segment: ${seg}`);
    return seg;
}

/** Builds a segment key from separate area/type/band parameters (used by the page and the embed). */
export function segFromParams(params) {
    if (params.get('seg')) return parseSeg(params.get('seg'));
    return parseSeg(`${params.get('area') || 'all'}|${params.get('type') || 'all'}|${params.get('band') || 'all'}`);
}

function parseMetric(v) {
    if (!METRICS[v]) throw new BadRequest(`unknown metric: ${v}`);
    return v;
}

function parsePeriod(v, name) {
    if (v == null || v === '') return null;
    if (!PERIOD_RE.test(v)) throw new BadRequest(`${name} must be YYYY-MM`);
    return v;
}

export function areaLabel(area) {
    if (area === 'all') return 'Lee, Collier & Hendry';
    const [kind, name] = area.split(':');
    if (kind === 'county') return `${name} County`;
    if (kind === 'zip') return `ZIP ${name}`;
    return name.toLowerCase().replace(/(^|[\s.-])([a-z])/g, (_, p, c) => p + c.toUpperCase());
}

export function segLabel(seg) {
    const [area, type, band] = seg.split('|');
    return [areaLabel(area), type === 'all' ? null : TYPES[type], band === 'all' ? null : BANDS[band]].filter(Boolean).join(' · ');
}

function shiftMonth(period, n) {
    const [y, m] = period.split('-').map(Number);
    const d = new Date(Date.UTC(y, m - 1 + n, 1));
    return d.toISOString().slice(0, 7);
}

/** Last month that is fully over (the current month is still filling in). */
export function latestCompleteMonth(now = new Date()) {
    return shiftMonth(now.toISOString().slice(0, 7), -1);
}

async function rangeOfMonths(db) {
    const r = await db.prepare("SELECT min(period) AS first, max(period) AS last FROM agg_period WHERE grain = 'month' AND seg = 'all|all|all'").first();
    return { first: r?.first || null, last: r?.last || null };
}

/** Filters, labels and the metric dictionary for building the page. */
export async function getOptions(db, now = new Date()) {
    const range = await rangeOfMonths(db);
    const latest = latestCompleteMonth(now);
    const from = shiftMonth(latest, -11);
    const { results } = await db.prepare(
        `SELECT seg, sum(units_sold) AS sales FROM agg_period
         WHERE grain = 'month' AND period BETWEEN ? AND ? AND seg LIKE '%|all|all' GROUP BY seg`
    ).bind(from, latest).all();
    const areas = (results || []).map(r => {
        const area = r.seg.split('|')[0];
        return { key: area, label: areaLabel(area), kind: area === 'all' ? 'all' : area.split(':')[0], sales12: r.sales || 0 };
    }).filter(a => a.kind === 'all' || a.sales12 >= 12)  // drop places with almost no sales
      .sort((a, b) => ['all', 'county', 'city', 'zip'].indexOf(a.kind) - ['all', 'county', 'city', 'zip'].indexOf(b.kind) || a.label.localeCompare(b.label));
    return {
        latestComplete: latest,
        currentPartial: now.toISOString().slice(0, 7),
        months: range,
        areas, types: TYPES, bands: BANDS,
        metrics: METRICS,
        source: SOURCE_NOTE,
    };
}

/** All metrics for one period, with the month before and the same month a year earlier. */
export async function getSummary(db, seg, period) {
    const prev = shiftMonth(period, -1), yoy = shiftMonth(period, -12);
    const { results } = await db.prepare(
        `SELECT * FROM agg_period WHERE grain = 'month' AND seg = ? AND period IN (?, ?, ?)`
    ).bind(seg, period, prev, yoy).all();
    const by = Object.fromEntries((results || []).map(r => [r.period, r]));
    const cur = by[period] || {}, p = by[prev] || {}, y = by[yoy] || {};
    const metrics = {};
    for (const k of METRIC_KEYS) metrics[k] = { value: cur[k] ?? null, prev: p[k] ?? null, yoy: y[k] ?? null };
    return { seg, label: segLabel(seg), period, prevPeriod: prev, yoyPeriod: yoy, found: Boolean(by[period]), metrics, computedAt: cur.computed_at || null };
}

/** Monthly (or weekly) series of several metrics for one segment. */
export async function getSeries(db, seg, metrics, from, to, grain = 'month') {
    if (!metrics.length || metrics.length > 6) throw new BadRequest('ask for 1 to 6 metrics');
    const cols = metrics.map(parseMetric);
    const g = grain === 'week' ? 'week' : 'month';
    const lo = g === 'week' ? (from && DAY_RE.test(from) ? from : '0000') : (from || '0000');
    const hi = g === 'week' ? (to && DAY_RE.test(to) ? to : '9999') : (to || '9999');
    const { results } = await db.prepare(
        `SELECT period, ${cols.join(', ')} FROM agg_period WHERE grain = ? AND seg = ? AND period BETWEEN ? AND ? ORDER BY period`
    ).bind(g, seg, lo, hi).all();
    const rows = results || [];
    return { seg, label: segLabel(seg), grain: g, periods: rows.map(r => r.period), series: Object.fromEntries(cols.map(c => [c, rows.map(r => r[c])])) };
}

/** One metric over time for up to 5 segments (compare areas, types or price bands). */
export async function getCompare(db, segs, metric, from, to) {
    if (!segs.length || segs.length > 5) throw new BadRequest('compare 1 to 5 segments');
    const col = parseMetric(metric);
    const out = [];
    for (const seg of segs.map(parseSeg)) {
        const { results } = await db.prepare(
            `SELECT period, ${col} AS v FROM agg_period WHERE grain = 'month' AND seg = ? AND period BETWEEN ? AND ? ORDER BY period`
        ).bind(seg, from || '0000', to || '9999').all();
        out.push({ seg, label: segLabel(seg), periods: (results || []).map(r => r.period), values: (results || []).map(r => r.v) });
    }
    return { metric: col, series: out };
}

/** One metric for every city or ZIP in a period, for ranking tables and maps. */
export async function getRanking(db, metric, period, kind, type = 'all', band = 'all') {
    const col = parseMetric(metric);
    if (!['city', 'zip', 'county'].includes(kind)) throw new BadRequest('kind must be city, zip or county');
    if (!(type in TYPES) || !(band in BANDS)) throw new BadRequest('unknown type or band');
    const { results } = await db.prepare(
        `SELECT seg, ${col} AS v, units_sold FROM agg_period WHERE grain = 'month' AND period = ? AND seg LIKE ? AND seg LIKE ?`
    ).bind(period, `${kind}:%`, `%|${type}|${band}`).all();
    const rows = (results || []).filter(r => r.seg.endsWith(`|${type}|${band}`) && r.v != null)
        .map(r => ({ area: r.seg.split('|')[0], label: areaLabel(r.seg.split('|')[0]), value: r.v, sales: r.units_sold }));
    rows.sort((a, b) => b.value - a.value);
    return { metric: col, period, kind, type, band, rows };
}

/** Daily inventory snapshots (recorded nightly from Dec 2026 on). */
export async function getInventory(db, seg, days = 90) {
    const { results } = await db.prepare(
        'SELECT snap_date, active, pending, median_list_price FROM inventory_daily WHERE seg = ? ORDER BY snap_date DESC LIMIT ?'
    ).bind(seg, Math.min(Math.max(Number(days) || 90, 1), 730)).all();
    return { seg, label: segLabel(seg), days: (results || []).reverse() };
}

/** Routes /api/market/*. Returns a plain object; the worker adds caching and headers. */
export async function handleApi(db, url, now = new Date()) {
    const q = url.searchParams;
    const path = url.pathname.replace(/^\/api\/market\/?/, '');
    switch (path) {
        case 'options': return getOptions(db, now);
        case 'summary': return getSummary(db, segFromParams(q), parsePeriod(q.get('period'), 'period') || latestCompleteMonth(now));
        case 'series': return getSeries(db, segFromParams(q), (q.get('metrics') || 'median_sold_price').split(','), parsePeriod(q.get('from'), 'from'), parsePeriod(q.get('to'), 'to'), q.get('grain'));
        case 'compare': return getCompare(db, (q.get('segs') || '').split(',').filter(Boolean), q.get('metric') || 'median_sold_price', parsePeriod(q.get('from'), 'from'), parsePeriod(q.get('to'), 'to'));
        case 'ranking': return getRanking(db, q.get('metric') || 'median_sold_price', parsePeriod(q.get('period'), 'period') || latestCompleteMonth(now), q.get('kind') || 'city', q.get('type') || 'all', q.get('band') || 'all');
        case 'inventory': return getInventory(db, segFromParams(q), q.get('days'));
        default: return null;
    }
}

/**
 * Everything one embed card needs, read on the server so the public embed never calls the members-only API.
 * Bad parameters fall back to defaults instead of failing a card on someone's website.
 */
export async function getEmbedData(db, params, now = new Date()) {
    let seg;
    try { seg = segFromParams(params); } catch { seg = 'all|all|all'; }
    const metric = METRICS[params.get('metric')] ? params.get('metric') : 'median_sold_price';
    const months = Math.min(Math.max(parseInt(params.get('months') || '24', 10) || 24, 6), 120);
    const to = latestCompleteMonth(now), from = shiftMonth(to, -(months - 1));
    const [sum, ser] = await Promise.all([getSummary(db, seg, to), getSeries(db, seg, [metric], from, to)]);
    const m = METRICS[metric];
    return {
        seg, metric, label: sum.label, period: to,
        meta: { label: m.label, format: m.format, good: m.good || null },
        value: sum.metrics[metric].value, yoy: sum.metrics[metric].yoy,
        periods: ser.periods, values: ser.series[metric],
        source: SOURCE_NOTE,
    };
}
