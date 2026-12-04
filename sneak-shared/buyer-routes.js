export function buyerPortalPath(siteKey) {
    return '/portal/' + encodeURIComponent(siteKey);
}

export function buyerSignInPath(siteKey) {
    return buyerPortalPath(siteKey) + '/sign-in';
}

export function matchBuyerPortal(pathname) {
    const match = pathname.match(/^\/portal\/([a-zA-Z0-9_-]+)(\/sign-in)?\/?$/);
    return match ? { siteKey: match[1], signIn: Boolean(match[2]) } : null;
}
