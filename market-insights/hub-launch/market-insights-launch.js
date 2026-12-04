/**
 * Member Hub side of the Market Insights sign-in. Copy into ccor-member-hub/member-hub/src/ and wire it in
 * src/index.js (see README.md in this folder). Nothing here runs inside the market-insights worker.
 *
 *   GET /api/tools/market-insights/launch?next=/flyers
 *     signed-in, active REALTOR® / broker / staff -> 302 to Market Insights /auth/launch?t=<60-second token>
 *     not signed in                               -> 302 to the hub home page (sign in, then click the tool again)
 *     signed in but not eligible                  -> 302 to Market Insights /signin?reason=not-eligible
 *
 * Token = base64url(payload) "." base64url(HMAC-SHA256(MARKET_INSIGHTS_LAUNCH_SECRET, base64url(payload))).
 * The same secret is set on the market-insights worker as HUB_LAUNCH_SECRET.
 */

const ELIGIBLE_TYPES = new Set(['realtor', 'broker', 'staff']);
const ACTIVE = new Set(['active', 'current']);
const enc = new TextEncoder();

function b64url(bytes) {
  let s = '';
  for (const b of bytes) s += String.fromCharCode(b);
  return btoa(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

export async function signMarketInsightsLaunch(payload, secret) {
  const body = b64url(enc.encode(JSON.stringify(payload)));
  const key = await crypto.subtle.importKey('raw', enc.encode(secret), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  const sig = new Uint8Array(await crypto.subtle.sign('HMAC', key, enc.encode(body)));
  return body + '.' + b64url(sig);
}

function safeNext(next) {
  return typeof next === 'string' && next.startsWith('/') && !next.startsWith('//') && !next.includes('\\') ? next.slice(0, 300) : '/';
}

function redirect(location) {
  return new Response(null, { status: 302, headers: { Location: location, 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer' } });
}

/**
 * @param {Request} request
 * @param {object} env  needs MARKET_INSIGHTS_URL (https://…) and MARKET_INSIGHTS_LAUNCH_SECRET (32+ chars)
 * @param {URL} url
 * @param {(request, env) => Promise<object|null>} getSessionUser  the hub's own session lookup (hub_users row)
 */
export async function handleMarketInsightsLaunch(request, env, url, getSessionUser) {
  const base = String(env.MARKET_INSIGHTS_URL || '').replace(/\/$/, '');
  const secret = env.MARKET_INSIGHTS_LAUNCH_SECRET;
  if (!/^https:\/\//.test(base) || !secret || secret.length < 32) {
    return new Response('Market Insights is not configured', { status: 503, headers: { 'Cache-Control': 'no-store' } });
  }
  const next = safeNext(url.searchParams.get('next') || '/');
  const user = await getSessionUser(request, env);
  if (!user) return redirect(new URL('/', url.origin).toString());

  const type = String(user.member_type || '').toLowerCase();
  const status = String(user.membership_status || '').toLowerCase();
  if (!ELIGIBLE_TYPES.has(type) || !ACTIVE.has(status) || Number(user.is_active) !== 1) {
    return redirect(`${base}/signin?reason=not-eligible`);
  }

  const now = Math.floor(Date.now() / 1000);
  const name = user.display_name || [user.first_name, user.last_name].filter(Boolean).join(' ') || null;
  const photo = typeof user.profile_image_url === 'string' && user.profile_image_url.startsWith('https://') ? user.profile_image_url : null;
  const token = await signMarketInsightsLaunch({
    v: 1, aud: 'market-insights',
    sub: String(user.id), name, email: user.email || null, org: user.organization || null,
    type, status, photo,
    iat: now, exp: now + 60,
    nonce: b64url(crypto.getRandomValues(new Uint8Array(18))),
  }, secret);
  return redirect(`${base}/auth/launch?t=${encodeURIComponent(token)}&next=${encodeURIComponent(next)}`);
}
