export function getListingMediaUrls(listing) {
    const candidates = [];
    if (listing?.MediaJSON) {
        try {
            const parsed = JSON.parse(listing.MediaJSON);
            if (Array.isArray(parsed)) {
                for (const item of parsed) {
                    candidates.push(typeof item === 'string' ? item : item?.MediaURL);
                }
            }
        } catch {}
    }
    if (!candidates.length && listing?.PrimaryPhoto) candidates.push(listing.PrimaryPhoto);

    const seen = new Set();
    return candidates.filter(url => {
        if (typeof url !== 'string') return false;
        const clean = url.trim();
        if (!clean || seen.has(clean) || !/^(https?:\/\/|\/)/i.test(clean)) return false;
        seen.add(clean);
        return true;
    }).map(url => url.trim());
}
