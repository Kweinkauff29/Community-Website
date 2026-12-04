/**
 * market-insights/auth.js
 *
 * Members only. Members open Market Insights from the CCOR Member Hub, which already verified them
 * (Matrix SSO or email + GrowthZone). The hub redirects to /auth/launch?t=<token> with a short-lived token:
 *
 *   token   = base64url(payload JSON) "." base64url(HMAC-SHA256(HUB_LAUNCH_SECRET, base64url(payload JSON)))
 *   payload = { v: 1, aud: 'market-insights', sub, name, email, org, type, status, photo, iat, exp, nonce }
 *
 * We check the signature, audience, a lifetime of at most 2 minutes, the member type (realtor, broker or
 * staff), an active membership, and use each nonce once. Then we keep our own session: a random cookie
 * whose SHA-256 is stored in mi_sessions. Nothing from the hub session itself crosses over.
 */

export const SESSION_COOKIE = 'mi_session';
const SESSION_DAYS = 7;
const MAX_TOKEN_LIFETIME = 120;               // seconds between iat and exp
const CLOCK_SKEW = 30;                        // seconds
export const ALLOWED_TYPES = new Set(['realtor', 'broker', 'staff']);
const ACTIVE_STATUSES = new Set(['active', 'current']);

const enc = new TextEncoder();

export function b64url(bytes) {
    let s = '';
    for (const b of bytes) s += String.fromCharCode(b);
    return btoa(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}
export function fromB64url(str) {
    const s = atob(str.replace(/-/g, '+').replace(/_/g, '/') + '==='.slice((str.length + 3) % 4));
    return Uint8Array.from(s, c => c.charCodeAt(0));
}

async function hmacKey(secret) {
    return crypto.subtle.importKey('raw', enc.encode(secret), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign', 'verify']);
}

export async function sha256Hex(text) {
    const d = await crypto.subtle.digest('SHA-256', enc.encode(text));
    return [...new Uint8Array(d)].map(b => b.toString(16).padStart(2, '0')).join('');
}

export function randomToken(bytes = 32) {
    return b64url(crypto.getRandomValues(new Uint8Array(bytes)));
}

/** Signs a launch payload. The Member Hub does the same (see market-insights/hub-launch/). Used here by tests. */
export async function signLaunch(payload, secret) {
    const body = b64url(enc.encode(JSON.stringify(payload)));
    const sig = new Uint8Array(await crypto.subtle.sign('HMAC', await hmacKey(secret), enc.encode(body)));
    return body + '.' + b64url(sig);
}

const clean = (v, n) => (typeof v === 'string' || typeof v === 'number') && String(v).trim() ? String(v).trim().slice(0, n) : null;

/**
 * Verifies a launch token. Returns { ok: true, member } or { ok: false, reason }.
 * reason is safe to show: 'invalid' | 'expired' | 'not-eligible'.
 */
export async function verifyLaunch(token, secret, now = Date.now()) {
    if (!secret || secret.length < 32) return { ok: false, reason: 'invalid' };
    if (typeof token !== 'string' || token.length > 4096) return { ok: false, reason: 'invalid' };
    const [body, sig, extra] = token.split('.');
    if (!body || !sig || extra !== undefined) return { ok: false, reason: 'invalid' };
    let payload;
    try {
        const good = await crypto.subtle.verify('HMAC', await hmacKey(secret), fromB64url(sig), enc.encode(body));
        if (!good) return { ok: false, reason: 'invalid' };
        payload = JSON.parse(new TextDecoder().decode(fromB64url(body)));
    } catch { return { ok: false, reason: 'invalid' }; }
    const t = Math.floor(now / 1000);
    if (payload?.v !== 1 || payload.aud !== 'market-insights') return { ok: false, reason: 'invalid' };
    if (!Number.isInteger(payload.iat) || !Number.isInteger(payload.exp)) return { ok: false, reason: 'invalid' };
    if (payload.exp - payload.iat > MAX_TOKEN_LIFETIME || payload.iat > t + CLOCK_SKEW) return { ok: false, reason: 'invalid' };
    if (payload.exp < t - CLOCK_SKEW) return { ok: false, reason: 'expired' };
    const sub = clean(payload.sub, 64), nonce = clean(payload.nonce, 64);
    if (!sub || !nonce || !/^[A-Za-z0-9_-]{16,64}$/.test(nonce)) return { ok: false, reason: 'invalid' };
    const type = String(payload.type || '').toLowerCase();
    const status = String(payload.status || '').toLowerCase();
    if (!ALLOWED_TYPES.has(type) || !ACTIVE_STATUSES.has(status)) return { ok: false, reason: 'not-eligible' };
    let photo = clean(payload.photo, 500);
    try { if (photo && new URL(photo).protocol !== 'https:') photo = null; } catch { photo = null; }
    return {
        ok: true,
        nonce,
        exp: payload.exp,
        member: { id: sub, type, name: clean(payload.name, 100), email: clean(payload.email, 200), org: clean(payload.org, 120), photo },
    };
}

/** Only same-site paths, so a launch link can't bounce members to another site. */
export function safeNext(next) {
    if (typeof next !== 'string' || !next.startsWith('/') || next.startsWith('//') || next.includes('\\')) return '/';
    try {
        const u = new URL(next, 'https://x.invalid');
        return u.origin === 'https://x.invalid' ? u.pathname + u.search : '/';
    } catch { return '/'; }
}

function iso(ms) { return new Date(ms).toISOString().replace('T', ' ').slice(0, 19); }

export function readCookie(req, name) {
    const raw = req.headers.get('Cookie') || '';
    for (const part of raw.split(';')) {
        const i = part.indexOf('=');
        if (i > 0 && part.slice(0, i).trim() === name) return part.slice(i + 1).trim();
    }
    return null;
}

export function sessionCookie(token, maxAge = SESSION_DAYS * 86400) {
    return `${SESSION_COOKIE}=${token}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=${maxAge}`;
}

/** Records the member and opens a session. Returns the cookie token. Branding the member saved is left alone. */
export async function startSession(db, member, nonce, nonceExp, now = Date.now()) {
    // Single use: the primary key rejects a second insert of the same nonce.
    await db.prepare('INSERT INTO mi_launch_nonces (nonce, used_at, expires_at) VALUES (?, ?, ?)')
        .bind(nonce, iso(now), iso((nonceExp + CLOCK_SKEW) * 1000)).run();
    const stamp = iso(now);
    await db.prepare(
        `INSERT INTO mi_profiles (hub_user_id, public_id, member_type, hub_name, hub_email, hub_org, hub_photo, display_name, brokerage, email, created_at, updated_at, last_login_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT (hub_user_id) DO UPDATE SET member_type = excluded.member_type, hub_name = excluded.hub_name,
           hub_email = excluded.hub_email, hub_org = excluded.hub_org, hub_photo = excluded.hub_photo, last_login_at = excluded.last_login_at`
    ).bind(member.id, randomToken(12), member.type, member.name, member.email, member.org, member.photo,
        member.name, member.org, member.email, stamp, stamp, stamp).run();
    const token = randomToken();
    await db.prepare('INSERT INTO mi_sessions (token_hash, hub_user_id, created_at, expires_at, last_seen_at) VALUES (?, ?, ?, ?, ?)')
        .bind(await sha256Hex(token), member.id, stamp, iso(now + SESSION_DAYS * 86400e3), stamp).run();
    // Housekeeping, cheap and bounded by the indexes.
    await db.prepare('DELETE FROM mi_sessions WHERE expires_at < ?').bind(stamp).run();
    await db.prepare('DELETE FROM mi_launch_nonces WHERE expires_at < ?').bind(stamp).run();
    return token;
}

/** The signed-in member (session row joined to profile), or null. */
export async function currentMember(req, db, now = Date.now()) {
    const token = readCookie(req, SESSION_COOKIE);
    if (!token || !/^[A-Za-z0-9_-]{20,100}$/.test(token) || !db) return null;
    const row = await db.prepare(
        `SELECT p.*, s.token_hash AS session_hash FROM mi_sessions s JOIN mi_profiles p ON p.hub_user_id = s.hub_user_id
         WHERE s.token_hash = ? AND s.expires_at > ?`
    ).bind(await sha256Hex(token), iso(now)).first().catch(() => null);
    if (!row || !ALLOWED_TYPES.has(row.member_type)) return null;
    return row;
}

export async function endSession(req, db) {
    const token = readCookie(req, SESSION_COOKIE);
    if (token && db) await db.prepare('DELETE FROM mi_sessions WHERE token_hash = ?').bind(await sha256Hex(token)).run().catch(() => {});
}

/** Local development only: a fake member so the app can be tried without the hub. */
export function devLoginAllowed(env, url) {
    return env.DEV_LOGIN === '1' && ['localhost', '127.0.0.1'].includes(url.hostname);
}
