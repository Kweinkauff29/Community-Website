function escapeHtml(value) {
    return String(value).replaceAll('&', '&amp;').replaceAll('"', '&quot;').replaceAll('<', '&lt;');
}

export function renderConsumerSignIn(token, { retryUrl = '', siteName = '', action = '/api/consumer/auth/verify' } = {}) {
    const valid = typeof token === 'string' && /^[a-f0-9]{64}$/.test(token);
    const retry = escapeHtml(retryUrl);
    const brand = escapeHtml(siteName);
    const content = !valid
        ? `<h1>This sign-in link is no longer valid</h1><p>It may have expired, been used, or been replaced by a newer email.</p>${retry ? `<a href="${retry}">Request another sign-in link</a>` : '<p>Return to the property search to request another sign-in link.</p>'}`
        : `<h1>Finish signing in</h1><p>Continue to your property search and saved homes.</p><form method="post" action="${escapeHtml(action)}"><input type="hidden" name="token" value="${token}"><button type="submit">Continue to property search</button></form>`;
    return new Response(`<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Property search sign-in${brand ? ` | ${brand}` : ''}</title><style>body{margin:0;min-height:100vh;display:grid;place-items:center;background:#0b1329;color:#e2e8f0;font:16px/1.6 system-ui}main{max-width:440px;margin:24px;padding:32px;background:#152139;border-radius:16px}h1{margin-top:0;font-size:26px;line-height:1.25}button{background:#38bdf8;color:#082f49;border:0;border-radius:8px;padding:12px 20px;font:inherit;font-weight:700;cursor:pointer}a{color:#7dd3fc}</style></head><body><main>${brand ? `<p><strong>${brand}</strong></p>` : ''}${content}</main></body></html>`, {
        status: valid ? 200 : 401,
        headers: {
            'Content-Type': 'text/html;charset=utf-8',
            'Cache-Control': 'no-store',
            'Referrer-Policy': 'origin',
            'X-Robots-Tag': 'noindex',
            'X-Frame-Options': 'DENY',
            'Content-Security-Policy': "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'",
        },
    });
}
