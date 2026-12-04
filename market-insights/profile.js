/**
 * market-insights/profile.js
 *
 * A member's saved branding (name, contact, headshot, logo, colors) and export settings (what flyers,
 * printed reports and embeds show). Stored in the APP database, one row per Member Hub user.
 *
 *   GET    /api/me                 member, branding, export settings
 *   PUT    /api/me                 save branding + export settings (JSON)
 *   POST   /api/me/asset           { kind: photo|logo, data: 'data:image/...;base64,...' }  (resized in the browser)
 *   POST   /api/me/asset/hub-photo use the Member Hub profile picture as the headshot
 *   DELETE /api/me/asset/<kind>
 *   GET    /asset/<id>             public image (ids are random; used by embeds)
 */

import { randomToken } from './auth.js';

export const COLOR_RE = /^#[0-9a-fA-F]{6}$/;
export const TEMPLATES = ['editorial', 'bold', 'grid'];
export const SIZES = ['letter', 'square', 'story', 'landscape'];
const MAX_ASSET_BYTES = 400 * 1024;
const MIME = new Set(['image/png', 'image/jpeg', 'image/webp']);

export const DEFAULT_EXPORT = {
    showPhoto: true, showLogo: true, showPhone: true, showEmail: true, showWebsite: true, showLicense: false,
    cobrand: true, embedBranding: true, disclaimer: '', template: 'editorial', size: 'letter',
};

export class Invalid extends Error {}

const TEXT_FIELDS = { display_name: 80, title: 60, brokerage: 80, phone: 30, email: 120, website: 200, license: 40, tagline: 140 };

function text(v, n, field) {
    if (v == null || v === '') return null;
    if (typeof v !== 'string') throw new Invalid(`${field} must be text`);
    const t = v.replace(/[\u0000-\u001f\u007f]/g, ' ').trim();
    if (t.length > n) throw new Invalid(`${field} is too long (max ${n})`);
    return t || null;
}

/** Validates a PUT /api/me body into column values. Unknown keys are ignored. */
export function validateProfile(body) {
    if (!body || typeof body !== 'object' || Array.isArray(body)) throw new Invalid('expected an object');
    const out = {};
    for (const [k, n] of Object.entries(TEXT_FIELDS)) out[k] = text(body[k], n, k);
    if (out.email && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(out.email)) throw new Invalid('email looks wrong');
    if (out.website) {
        const w = /^https?:\/\//i.test(out.website) ? out.website : 'https://' + out.website;
        let u;
        try { u = new URL(w); } catch { throw new Invalid('website looks wrong'); }
        if (u.protocol !== 'https:' || !u.hostname.includes('.')) throw new Invalid('website must be an https address');
        out.website = u.toString();
    }
    for (const c of ['primary_color', 'accent_color']) {
        const v = body[c];
        if (v == null || v === '') out[c] = null;
        else if (typeof v === 'string' && COLOR_RE.test(v)) out[c] = v.toLowerCase();
        else throw new Invalid(`${c} must be a #rrggbb color`);
    }
    out.theme = ['light', 'dark'].includes(body.theme) ? body.theme : 'light';
    out.export_json = JSON.stringify(validateExport(body.export));
    return out;
}

export function validateExport(x) {
    const src = x && typeof x === 'object' ? x : {};
    const out = { ...DEFAULT_EXPORT };
    for (const k of Object.keys(DEFAULT_EXPORT)) {
        if (typeof DEFAULT_EXPORT[k] === 'boolean' && typeof src[k] === 'boolean') out[k] = src[k];
    }
    if (typeof src.disclaimer === 'string') out.disclaimer = src.disclaimer.replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, 400);
    if (TEMPLATES.includes(src.template)) out.template = src.template;
    if (SIZES.includes(src.size)) out.size = src.size;
    return out;
}

function parseExport(s) {
    try { return validateExport(JSON.parse(s || '{}')); } catch { return { ...DEFAULT_EXPORT }; }
}

const assetUrl = id => (id ? '/asset/' + id : null);

/** What the member's own pages get: everything, plus export settings. */
export function profileView(row) {
    return {
        member: { name: row.hub_name, email: row.hub_email, org: row.hub_org, type: row.member_type, hubPhoto: row.hub_photo || null },
        brand: {
            display_name: row.display_name, title: row.title, brokerage: row.brokerage, phone: row.phone, email: row.email,
            website: row.website, license: row.license, tagline: row.tagline,
            photo: assetUrl(row.photo_asset), logo: assetUrl(row.logo_asset),
            primary_color: row.primary_color, accent_color: row.accent_color,
        },
        theme: row.theme === 'dark' ? 'dark' : 'light',
        export: parseExport(row.export_json),
        publicId: row.public_id,
    };
}

/**
 * Branding as shown to the public (embeds, printed pieces), with the export settings applied.
 * Same shape as SNEAK branding in worker.js so the embed handles both.
 */
export function publicBrand(row) {
    const x = parseExport(row.export_json);
    if (!x.embedBranding) return null;
    return {
        agent: row.public_id,
        name: row.display_name || row.hub_name || null,
        title: row.title || null,
        brokerage: row.brokerage || null,
        photo: x.showPhoto ? assetUrl(row.photo_asset) : null,
        logo: x.showLogo ? assetUrl(row.logo_asset) : null,
        primary: row.primary_color || null,
        secondary: row.accent_color || null,
        phone: x.showPhone ? row.phone || null : null,
        email: x.showEmail ? row.email || null : null,
        website: x.showWebsite ? row.website || null : null,
        license: x.showLicense ? row.license || null : null,
    };
}

export async function loadAgentBrand(db, publicId) {
    if (!db || !publicId || !/^[A-Za-z0-9_-]{8,32}$/.test(publicId)) return null;
    const row = await db.prepare(
        `SELECT p.* FROM mi_profiles p WHERE p.public_id = ? AND p.member_type IN ('realtor', 'broker', 'staff')`
    ).bind(publicId).first().catch(() => null);
    return row ? publicBrand(row) : null;
}

/** 'data:image/png;base64,....' -> { mime, b64, bytes } after checking the type and the real file signature. */
export function parseDataUrl(data) {
    if (typeof data !== 'string' || data.length > MAX_ASSET_BYTES * 1.4 + 100) throw new Invalid('image is too large (max 400 KB)');
    const m = /^data:(image\/(?:png|jpeg|webp));base64,([A-Za-z0-9+/]+={0,2})$/.exec(data);
    if (!m || !MIME.has(m[1])) throw new Invalid('image must be PNG, JPEG or WebP');
    const bin = atob(m[2]);
    if (bin.length > MAX_ASSET_BYTES) throw new Invalid('image is too large (max 400 KB)');
    const head = [...bin.slice(0, 12)].map(c => c.charCodeAt(0));
    const ok = m[1] === 'image/png' ? head[0] === 0x89 && head[1] === 0x50 && head[2] === 0x4e && head[3] === 0x47
        : m[1] === 'image/jpeg' ? head[0] === 0xff && head[1] === 0xd8
            : bin.slice(0, 4) === 'RIFF' && bin.slice(8, 12) === 'WEBP';
    if (!ok) throw new Invalid('file is not a valid image');
    return { mime: m[1], b64: m[2], bytes: bin.length };
}

function iso(ms = Date.now()) { return new Date(ms).toISOString().replace('T', ' ').slice(0, 19); }

async function saveAsset(db, userId, kind, { mime, b64, bytes }) {
    const col = kind === 'photo' ? 'photo_asset' : 'logo_asset';
    const id = randomToken(16);
    await db.batch([
        db.prepare('DELETE FROM mi_assets WHERE hub_user_id = ? AND kind = ?').bind(userId, kind),
        db.prepare('INSERT INTO mi_assets (id, hub_user_id, kind, mime, data_b64, bytes, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)').bind(id, userId, kind, mime, b64, bytes, iso()),
        db.prepare(`UPDATE mi_profiles SET ${col} = ?, updated_at = ? WHERE hub_user_id = ?`).bind(id, iso(), userId),
    ]);
    return id;
}

async function fetchHubPhoto(url) {
    let u;
    try { u = new URL(url); } catch { throw new Invalid('no Member Hub photo'); }
    if (u.protocol !== 'https:') throw new Invalid('no Member Hub photo');
    const res = await fetch(u.toString(), { redirect: 'follow', cf: { cacheTtl: 0 } });
    const mime = (res.headers.get('Content-Type') || '').split(';')[0].trim();
    if (!res.ok || !MIME.has(mime)) throw new Invalid('could not load the Member Hub photo');
    const buf = new Uint8Array(await res.arrayBuffer());
    if (buf.length > MAX_ASSET_BYTES) throw new Invalid('Member Hub photo is too large; upload a smaller one');
    let s = '';
    for (const b of buf) s += String.fromCharCode(b);
    return parseDataUrl(`data:${mime};base64,${btoa(s)}`);
}

/** Routes under /api/me. member is the session row from auth.currentMember. Returns { status, body }. */
export async function handleMe(req, db, member, path) {
    const method = req.method;
    if (path === '/api/me' && method === 'GET') return { status: 200, body: profileView(member) };
    if (path === '/api/me' && method === 'PUT') {
        const v = validateProfile(await readJson(req));
        const cols = Object.keys(v);
        await db.prepare(`UPDATE mi_profiles SET ${cols.map(c => c + ' = ?').join(', ')}, updated_at = ? WHERE hub_user_id = ?`)
            .bind(...cols.map(c => v[c]), iso(), member.hub_user_id).run();
        const row = await db.prepare('SELECT * FROM mi_profiles WHERE hub_user_id = ?').bind(member.hub_user_id).first();
        return { status: 200, body: profileView(row) };
    }
    if (path === '/api/me/asset' && method === 'POST') {
        const body = await readJson(req);
        if (!['photo', 'logo'].includes(body?.kind)) throw new Invalid('kind must be photo or logo');
        const id = await saveAsset(db, member.hub_user_id, body.kind, parseDataUrl(body.data));
        return { status: 200, body: { url: assetUrl(id) } };
    }
    if (path === '/api/me/asset/hub-photo' && method === 'POST') {
        if (!member.hub_photo) throw new Invalid('no Member Hub photo');
        const id = await saveAsset(db, member.hub_user_id, 'photo', await fetchHubPhoto(member.hub_photo));
        return { status: 200, body: { url: assetUrl(id) } };
    }
    const del = /^\/api\/me\/asset\/(photo|logo)$/.exec(path);
    if (del && method === 'DELETE') {
        const col = del[1] === 'photo' ? 'photo_asset' : 'logo_asset';
        await db.batch([
            db.prepare('DELETE FROM mi_assets WHERE hub_user_id = ? AND kind = ?').bind(member.hub_user_id, del[1]),
            db.prepare(`UPDATE mi_profiles SET ${col} = NULL, updated_at = ? WHERE hub_user_id = ?`).bind(iso(), member.hub_user_id),
        ]);
        return { status: 200, body: { ok: true } };
    }
    return null;
}

async function readJson(req) {
    if (!/^application\/json\b/i.test(req.headers.get('Content-Type') || '')) throw new Invalid('send JSON');
    const len = Number(req.headers.get('Content-Length') || 0);
    if (len > MAX_ASSET_BYTES * 1.5) throw new Invalid('request is too large');
    const t = await req.text();
    if (t.length > MAX_ASSET_BYTES * 1.5) throw new Invalid('request is too large');
    try { return JSON.parse(t); } catch { throw new Invalid('send JSON'); }
}

export async function serveAsset(db, id) {
    if (!db || !/^[A-Za-z0-9_-]{16,32}$/.test(id)) return null;
    const r = await db.prepare('SELECT mime, data_b64 FROM mi_assets WHERE id = ?').bind(id).first().catch(() => null);
    if (!r || !MIME.has(r.mime)) return null;
    const bin = atob(r.data_b64);
    return new Response(Uint8Array.from(bin, c => c.charCodeAt(0)), {
        headers: {
            'Content-Type': r.mime,
            'Cache-Control': 'public, max-age=31536000, immutable',
            'X-Content-Type-Options': 'nosniff',
            'Content-Security-Policy': "default-src 'none'; sandbox",
            'Cross-Origin-Resource-Policy': 'cross-origin',
        },
    });
}
