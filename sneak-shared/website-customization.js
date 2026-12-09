export const websiteSections = {
    listings: 'Featured listings',
    communities: 'Communities',
    openHouses: 'Open houses',
    about: 'About',
    team: 'Team',
    media: 'Photos and videos',
    highlights: 'Custom sections'
};

export function readWebsiteCustomization(value) {
    try {
        const parsed = JSON.parse(value || '{}');
        return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : {};
    } catch {
        return {};
    }
}

export function websiteSectionsFor(template) {
    if (template === 'coastal') return ['communities', 'listings', 'openHouses', 'about', 'team', 'media', 'highlights'];
    if (template === 'brokerage') return ['communities', 'listings', 'openHouses', 'about', 'team', 'media', 'highlights'];
    return Object.keys(websiteSections);
}

export function videoSource(raw) {
    try {
        const url = new URL(raw);
        if (url.protocol !== 'https:' || url.username || url.password || url.port) return null;
        const path = url.pathname.split('/').filter(Boolean);
        if (['youtube.com', 'www.youtube.com', 'm.youtube.com', 'youtu.be', 'www.youtube-nocookie.com'].includes(url.hostname)) {
            const id = url.hostname === 'youtu.be' ? path[0] : (path[0] === 'watch' ? url.searchParams.get('v') : path[1]);
            if (/^[\w-]{11}$/.test(id || '')) return { embed: 'https://www.youtube-nocookie.com/embed/' + id };
        }
        if (['vimeo.com', 'www.vimeo.com', 'player.vimeo.com'].includes(url.hostname)) {
            const id = path[0] === 'video' ? path[1] : path[0];
            if (/^\d{1,14}$/.test(id || '')) return { embed: 'https://player.vimeo.com/video/' + id };
        }
        if (/\.(mp4|webm)$/i.test(url.pathname)) return { file: url.href };
    } catch {}
    return null;
}
