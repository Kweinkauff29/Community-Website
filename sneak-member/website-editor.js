import { createPreviewToken } from '../sneak-sites/preview.js';
import { getFeaturedListings } from '../sneak-sites/data.js';
import { readWebsiteCustomization, videoSource, websiteSections } from '../sneak-shared/website-customization.js';

const json = (data, status = 200) => Response.json(data, {status, headers:{'Cache-Control':'no-store'}});
const fail = (message, status = 400) => json({message}, status);
const templates = new Set(['essential', 'coastal', 'brokerage']);
const imageTypes = new Set(['image/jpeg', 'image/png', 'image/webp']);
const maxImageBytes = 5 * 1024 * 1024;
const websiteFields = {
    site_title: 120, tagline: 200, hero_heading: 140, hero_subheading: 600,
    hero_image_url: 'url', about_heading: 140, about_body: 8000, about_image_url: 'url',
    seo_title: 160, seo_description: 300, footer_text: 300, contact_cta_text: 800
};
const brandFields = { display_name: 120, brokerage: 120, logo_url: 'url', agent_photo_url: 'url' };

export function websitesOrigin(env) {
    return (env.SNEAK_SITES_URL || (env.SNEAK_ENV === 'production'
        ? 'https://sneak-idx-sites.bonitaspringsrealtors.workers.dev'
        : 'https://sneak-idx-sites-staging.bonitaspringsrealtors.workers.dev')).replace(/\/$/, '');
}

function text(value, max, label) {
    if (value === undefined || value === null) return '';
    if (typeof value !== 'string' || value.length > max) throw new TypeError(label + ' must be at most ' + max + ' characters.');
    return value.trim();
}

function publicUrl(value, label) {
    const raw = text(value, 2000, label);
    if (!raw) return '';
    try {
        const url = new URL(raw);
        if (url.protocol === 'https:' && !url.username && !url.password) return url.href;
    } catch {}
    throw new TypeError(label + ' must be a valid HTTPS URL.');
}

function fields(input, definitions) {
    const result = {};
    for (const [name, constraint] of Object.entries(definitions)) {
        if (!Object.hasOwn(input, name)) continue;
        const label = name.replaceAll('_',' ');
        result[name] = constraint === 'url' ? publicUrl(input[name], label) : text(input[name], constraint, label);
    }
    return result;
}

function collection(value, limit, label, convert) {
    if (!Array.isArray(value) || value.length > limit) throw new TypeError(label + ' supports up to ' + limit + ' entries.');
    return value.map(convert);
}

function required(value, label) {
    if (!value) throw new TypeError(label + ' is required.');
    return value;
}

export function normalizeCustomization(input) {
    if (!input || typeof input !== 'object' || Array.isArray(input)) throw new TypeError('Invalid customization.');
    const result = {};
    if (Object.hasOwn(input,'sections')) {
        result.sections = collection(input.sections, Object.keys(websiteSections).length, 'Homepage sections', section => {
            if (!section || !Object.hasOwn(websiteSections, section.id) || typeof section.visible !== 'boolean') throw new TypeError('Invalid homepage section.');
            return { id:section.id, visible:section.visible };
        });
        if (new Set(result.sections.map(row=>row.id)).size !== result.sections.length) throw new TypeError('Homepage sections must be unique.');
    }
    if (Object.hasOwn(input,'team')) {
        result.team = collection(input.team, 16, 'Team', row => ({
            name:required(text(row?.name,100,'Team member name'),'Team member name'),
            role:text(row?.role,100,'Role'), bio:text(row?.bio,1400,'Bio'), photo:publicUrl(row?.photo,'Headshot')
        }));
    }
    if (Object.hasOwn(input,'media')) {
        result.media = collection(input.media, 16, 'Media', row => {
            if (!['photo','video'].includes(row?.type)) throw new TypeError('Choose Photo or Video.');
            const url = required(publicUrl(row.url,'Media URL'),'Media URL');
            if (row.type === 'video' && !videoSource(url)) throw new TypeError('Use a YouTube, Vimeo, MP4, or WebM video URL.');
            return {type:row.type, url, caption:text(row.caption,300,'Caption'), alt:text(row.alt,200,'Photo description')};
        });
    }
    if (Object.hasOwn(input,'highlights')) {
        result.highlights = collection(input.highlights, 8, 'Custom sections', row => {
            const linkLabel = text(row?.linkLabel,80,'Link label');
            const url = publicUrl(row?.url,'Button URL');
            if (Boolean(linkLabel) !== Boolean(url)) throw new TypeError('Enter both a button label and a URL, or leave both blank.');
            return {
                title:required(text(row?.title,120,'Section title'),'Section title'), body:text(row?.body,2400,'Section text'),
                image:publicUrl(row?.image,'Section image'), linkLabel, url
            };
        });
    }
    if (Object.hasOwn(input,'featuredListings')) {
        result.featuredListings = [...new Set(collection(input.featuredListings,6,'Featured listings', key => {
            if (typeof key !== 'string' || !/^[\w-]{1,80}$/.test(key)) throw new TypeError('Invalid listing key.');
            return key;
        }))];
    }
    return result;
}

function upsert(db, table, siteId, values) {
    const columns = Object.keys(values);
    const names = ['site_id', ...columns];
    return db.prepare(`INSERT INTO ${table} (${names.join(',')}) VALUES (${names.map(()=>'?').join(',')})
        ON CONFLICT(site_id) DO UPDATE SET ${columns.map(column=>column+'=excluded.'+column).join(',')}`)
        .bind(siteId, ...Object.values(values));
}

async function previewUrl(env, site) {
    if (!env.SNEAK_WEBSITE_PREVIEW_SECRET) return null;
    const token = await createPreviewToken(site.site_key, site.id, env.SNEAK_WEBSITE_PREVIEW_SECRET, 1800);
    return websitesOrigin(env) + '/preview/' + encodeURIComponent(site.site_key) + '?token=' + encodeURIComponent(token);
}

function imageMime(bytes) {
    const ascii = (start,length) => String.fromCharCode(...bytes.subarray(start,start+length));
    if (bytes.length >= 12 && ascii(0,4) === 'RIFF' && ascii(8,4) === 'WEBP') return 'image/webp';
    if (bytes.length >= 8 && [137,80,78,71,13,10,26,10].every((byte,i)=>bytes[i]===byte)) return 'image/png';
    if (bytes.length >= 4 && bytes[0]===255 && bytes[1]===216 && bytes[2]===255) return 'image/jpeg';
    return '';
}

async function readImage(request) {
    if (!request.body || Number(request.headers.get('Content-Length')) > maxImageBytes) return null;
    const reader = request.body.getReader();
    const chunks = [];
    let size = 0;
    while (true) {
        const {done, value} = await reader.read();
        if (done) break;
        size += value.byteLength;
        if (size > maxImageBytes) {
            await reader.cancel();
            return null;
        }
        chunks.push(value);
    }
    const bytes = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) {
        bytes.set(chunk, offset);
        offset += chunk.byteLength;
    }
    return bytes;
}

async function uploadImage(request, env, site) {
    if (!env.WEBSITE_MEDIA) return fail('Image uploads are temporarily unavailable.',503);
    const type = request.headers.get('Content-Type');
    if (!imageTypes.has(type)) return fail('Choose a JPEG, PNG, or WebP image.',415);
    const bytes = await readImage(request);
    if (!bytes) return fail('Images must be 5 MB or smaller.',413);
    if (imageMime(bytes) !== type) return fail('The file does not match the selected image format.',415);

    const key = crypto.randomUUID();
    const reserve = await env.DB.prepare(`INSERT INTO sneak_website_media (object_key,site_id)
        SELECT ?,? WHERE (SELECT count(*) FROM sneak_website_media WHERE site_id=?) < 150`)
        .bind(key,site.id,site.id).run();
    if (!reserve.meta.changes) return fail('This website has reached its upload limit. You can still use an existing or externally hosted image URL.',409);
    try {
        await env.WEBSITE_MEDIA.put(key, bytes, {httpMetadata:{contentType:type}});
    } catch {
        await env.DB.prepare('DELETE FROM sneak_website_media WHERE object_key=? AND site_id=?').bind(key,site.id).run();
        return fail('Image upload failed. Please try again.',503);
    }
    return json({url:websitesOrigin(env)+'/website-media/'+key},201);
}

export async function websiteEditor(request, env, member) {
    const url = new URL(request.url);
    const db = env.DB;
    const {results:sites} = await db.prepare(`SELECT id, site_key, site_name, scope_type, scope_value FROM sneak_sites
        WHERE account_id=? ORDER BY site_name,id`).bind(member.account_id).all();
    const requestedSite = url.searchParams.get('site');
    const site = requestedSite ? sites.find(row=>row.id===requestedSite) : sites[0];
    const writable = ['owner','admin'].includes(member.member_role);
    if (!site) return request.method==='GET' && !requestedSite ? json({sites:[],writable}) : fail('Website not found.',404);

    if (request.method !== 'GET' && !writable) return fail('Only website owners and administrators can make changes.',403);
    if (url.pathname.endsWith('/media')) return uploadImage(request,env,site);

    if (url.pathname.endsWith('/listings')) {
        const q = (url.searchParams.get('q') || '').trim().slice(0,100);
        return json({listings:await getFeaturedListings(db,site,20,{query:q})});
    }

    const [website, branding] = await Promise.all([
        db.prepare('SELECT * FROM sneak_website_configs WHERE site_id=?').bind(site.id).first(),
        db.prepare('SELECT * FROM sneak_branding WHERE site_id=?').bind(site.id).first()
    ]);
    const prior = readWebsiteCustomization(website?.customization_json);
    if (url.pathname.endsWith('/preview')) return json({previewUrl:await previewUrl(env,site)});

    if (request.method === 'GET') {
        const selected = prior.featuredListings?.length ? await getFeaturedListings(db,site,6,{keys:prior.featuredListings}) : [];
        return json({sites,siteId:site.id,writable,website,branding,customization:prior,featured:selected,uploads: Boolean(env.WEBSITE_MEDIA)});
    }

    let body;
    let websiteUpdate;
    let brandingUpdate;
    let customization;
    try {
        body = await request.json();
        if (!body || typeof body !== 'object' || Array.isArray(body)) throw new TypeError('Invalid edit.');
        websiteUpdate = fields(body.website || {},websiteFields);
        if (body.website?.template_key !== undefined) {
            if (!templates.has(body.website.template_key)) throw new TypeError('Choose a supported website template.');
            websiteUpdate.template_key = body.website.template_key;
        }
        brandingUpdate = fields(body.branding || {},brandFields);
        customization = { ...prior, ...normalizeCustomization(body.customization || {}) };
    } catch (error) {
        return fail(error instanceof TypeError ? error.message : 'Invalid website settings.');
    }

    const newKeys = (customization.featuredListings || []).filter(key=>!(prior.featuredListings || []).includes(key));
    if (newKeys.length) {
        const eligible = await getFeaturedListings(db,site,6,{keys:newKeys});
        if (eligible.length !== newKeys.length) return fail('Choose active listings this website is authorized to display.');
    }
    websiteUpdate.customization_json = JSON.stringify(customization);
    websiteUpdate.updated_at = new Date().toISOString();
    const changes = [upsert(db,'sneak_website_configs',site.id,websiteUpdate)];
    if (Object.keys(brandingUpdate).length) changes.push(upsert(db,'sneak_branding',site.id,brandingUpdate));
    await db.batch(changes);
    return json({success:true});
}
