// ---------------------------------------------------------------------------
// OData pass-through policy for /api/v2/OData/bsaor/*.
// The proxy attaches the association's Bridge token, so it only forwards what our own
// sites and tools need: three resources, a fixed list of public fields, filters and sorts
// on known fields only, capped page sizes, and browser calls only from our own sites.
// Server-side callers (ccor-listings-public via service binding, the member hub, staff
// tools) send no Origin header and get the same field limits.
// ---------------------------------------------------------------------------
const ALLOWED_ORIGINS = [
    /^https:\/\/(www\.)?coconutcoastopenhouses\.com$/,
    /^https:\/\/(www\.)?coconutcoastrealtors\.org$/,
    /^https:\/\/([a-z0-9-]+\.)?coconut-coast-openhouses\.pages\.dev$/,
    /^https:\/\/[a-z0-9-]+\.bonitaspringsrealtors\.workers\.dev$/,
    /^http:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/,
];

const PROXY_RESOURCES = {
    Property: {
        fields: [
            'ListingKey', 'ListingId', 'StandardStatus', 'MlsStatus', 'ListPrice', 'OriginalListPrice', 'ClosePrice', 'CloseDate',
            'ListingContractDate', 'PurchaseContractDate', 'StatusChangeTimestamp', 'DaysOnMarket', 'ModificationTimestamp',
            'UnparsedAddress', 'StreetNumber', 'StreetName', 'StreetSuffix', 'City', 'StateOrProvince', 'PostalCode', 'CountyOrParish',
            'SubdivisionName', 'MLSAreaMajor', 'Coordinates',
            'BedroomsTotal', 'BathroomsTotalInteger', 'BathroomsFull', 'BathroomsHalf', 'LivingArea', 'LotSizeAcres', 'YearBuilt',
            'GarageSpaces', 'PoolPrivateYN', 'WaterfrontYN', 'PropertyType', 'PropertySubType', 'PublicRemarks',
            'ListAgentKey', 'ListAgentMlsId', 'ListAgentFullName', 'ListAgentEmail', 'ListOfficeKey', 'ListOfficeName', 'ListOfficePhone',
            'CoListAgentKey', 'CoListAgentFullName', 'BuyerAgentKey', 'BuyerAgentFullName', 'BuyerOfficeName',
            'InternetEntireListingDisplayYN', 'InternetAddressDisplayYN', 'PhotosCount', 'Media',
        ],
        // may appear in $filter, never returned
        filterOnly: ['OriginatingSystemKey', 'OriginatingSystemName'],
        requireFilter: true,
    },
    Member: {
        fields: ['MemberKey', 'MemberMlsId', 'MemberFirstName', 'MemberLastName', 'MemberFullName', 'MemberStateLicense', 'MemberStatus',
            'MemberDesignation', 'OfficeKey', 'OfficeMlsId', 'ModificationTimestamp'],
        filterOnly: ['MemberEmail'],
        requireFilter: true,
    },
    Office: {
        fields: ['OfficeKey', 'OfficeMlsId', 'OfficeName', 'BSAOR_OfficeLongName', 'OfficeCity', 'OfficeStateOrProvince', 'OfficePhone',
            'OfficeStatus', 'MainOfficeKey', 'ModificationTimestamp'],
        filterOnly: [],
        requireFilter: false,
    },
};
const MEDIA_FIELDS = ['MediaURL', 'Order', 'ShortDescription'];
const ADDRESS_FIELDS = ['UnparsedAddress', 'StreetNumber', 'StreetName', 'StreetSuffix', 'Coordinates'];
const FILTER_WORDS = new Set(['eq', 'ne', 'gt', 'ge', 'lt', 'le', 'and', 'or', 'not', 'true', 'false', 'null',
    'contains', 'startswith', 'endswith', 'tolower', 'toupper']);
const MAX_TOP = 200;
const MAX_SKIP = 10000;
const MAX_FILTER_LENGTH = 6000;

function corsHeaders(origin) {
    return origin && ALLOWED_ORIGINS.some(re => re.test(origin))
        ? { 'Access-Control-Allow-Origin': origin, 'Vary': 'Origin' }
        : { 'Vary': 'Origin' };
}

function jsonResponse(body, status, origin, extra = {}) {
    return new Response(typeof body === 'string' ? body : JSON.stringify(body), {
        status,
        headers: { 'Content-Type': 'application/json; charset=utf-8', 'X-Content-Type-Options': 'nosniff', ...corsHeaders(origin), ...extra },
    });
}

// Strip quoted strings; every remaining word must be an allowed field, operator/function, number or date piece.
export function checkFilter(filter, allowed) {
    if (filter.length > MAX_FILTER_LENGTH) return 'filter too long';
    const bare = filter.replace(/'(?:[^']|'')*'/g, ' ');
    if (bare.includes("'")) return 'unbalanced quote in filter';
    if (/[^A-Za-z0-9_\s().:,+-]/.test(bare)) return 'unsupported characters in filter';
    for (const tok of bare.match(/[A-Za-z_][A-Za-z0-9_]*/g) || []) {
        if (FILTER_WORDS.has(tok.toLowerCase()) || allowed.has(tok)) continue;
        if (/^T\d/.test(tok) || tok === 'Z') continue; // ISO date-time pieces
        return `field not allowed in filter: ${tok}`;
    }
    return '';
}

export function cleanRecord(resource, rec) {
    const out = {};
    for (const f of PROXY_RESOURCES[resource].fields) if (rec[f] !== undefined) out[f] = rec[f];
    if (resource === 'Property') {
        if (rec.InternetAddressDisplayYN === false) for (const f of ADDRESS_FIELDS) if (f in out) out[f] = null;
        if (Array.isArray(out.Media)) {
            out.Media = out.Media.map(m => Object.fromEntries(MEDIA_FIELDS.filter(k => m && m[k] !== undefined).map(k => [k, m[k]])));
        }
    }
    return out;
}

// Turns the caller's query into the only query we will send to Bridge, or returns { error }.
export function buildUpstreamQuery(resource, params) {
    const spec = PROXY_RESOURCES[resource];
    const q = new URLSearchParams();

    const filter = params.get('$filter') || '';
    if (filter) {
        const bad = checkFilter(filter, new Set([...spec.fields, ...spec.filterOnly]));
        if (bad) return { error: bad };
        q.set('$filter', filter);
    } else if (spec.requireFilter) {
        return { error: '$filter is required' };
    }

    const asked = (params.get('$select') || '').split(',').map(s => s.trim()).filter(f => spec.fields.includes(f));
    const select = asked.length ? asked : [...spec.fields];
    if (resource === 'Property') {
        for (const f of ['InternetEntireListingDisplayYN', 'InternetAddressDisplayYN']) if (!select.includes(f)) select.push(f);
    }
    q.set('$select', select.join(','));

    const orderby = params.get('$orderby');
    if (orderby) {
        const ok = orderby.split(',').every(part => {
            const [f, dir, extra] = part.trim().split(/\s+/);
            return spec.fields.includes(f) && (!dir || /^(asc|desc)$/i.test(dir)) && !extra;
        });
        if (!ok) return { error: 'orderby field not allowed' };
        q.set('$orderby', orderby);
    }

    const topRaw = params.get('$top');
    const top = topRaw === null || topRaw === '' || isNaN(Number(topRaw)) ? 25 : Math.floor(Number(topRaw));
    q.set('$top', String(Math.min(MAX_TOP, Math.max(0, top))));

    const skip = Math.floor(Number(params.get('$skip')));
    if (skip > 0) q.set('$skip', String(Math.min(skip, MAX_SKIP)));

    if (params.get('$count') === 'true') q.set('$count', 'true');
    return { query: q };
}

async function safeEqual(a, b) {
    const enc = new TextEncoder();
    const [ha, hb] = await Promise.all([crypto.subtle.digest('SHA-256', enc.encode(a)), crypto.subtle.digest('SHA-256', enc.encode(b))]);
    const x = new Uint8Array(ha), y = new Uint8Array(hb);
    let diff = 0;
    for (let i = 0; i < x.length; i++) diff |= x[i] ^ y[i];
    return diff === 0;
}

// Sync endpoints run the full Bridge sync, so they need `Authorization: Bearer <SYNC_KEY>`.
// With no SYNC_KEY secret set they are switched off.
async function isSyncAuthorized(req, env) {
    if (!env.SYNC_KEY) return false;
    const m = (req.headers.get('Authorization') || '').match(/^Bearer\s+(.+)$/);
    return !!m && await safeEqual(m[1].trim(), env.SYNC_KEY);
}

async function proxyOData(req, env, ctx, url) {
    const origin = req.headers.get('Origin');
    if (origin && !ALLOWED_ORIGINS.some(re => re.test(origin))) return jsonResponse({ error: 'origin not allowed' }, 403, null);
    if (req.method === 'OPTIONS') {
        return new Response(null, { status: 204, headers: { ...corsHeaders(origin), 'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS', 'Access-Control-Max-Age': '86400' } });
    }
    if (req.method !== 'GET' && req.method !== 'HEAD') return jsonResponse({ error: 'read-only' }, 405, origin);

    const m = url.pathname.match(/^\/api\/v2\/OData\/bsaor\/(Property|Member|Office)$/);
    if (!m) return jsonResponse({ error: 'not found' }, 404, origin);
    const resource = m[1];

    const built = buildUpstreamQuery(resource, url.searchParams);
    if (built.error) return jsonResponse({ error: built.error }, 400, origin);
    const q = built.query;
    const limitMedia = url.searchParams.get('_limitMedia') === '1';

    const cache = caches.default;
    const cacheKey = new Request(`${url.origin}${url.pathname}?${q}${limitMedia ? '&_limitMedia=1' : ''}`, { method: 'GET' });
    const hit = await cache.match(cacheKey);
    if (hit) return jsonResponse(await hit.text(), 200, origin, { 'Cache-Control': 'public, max-age=300', 'CF-Cache-Status': 'HIT' });

    const upstream = new URL(`https://api.bridgedataoutput.com/api/v2/OData/bsaor/${resource}?${q}`);
    upstream.searchParams.set('access_token', env.BRIDGE_TOKEN);

    let res;
    try { res = await fetch(upstream, { headers: { Accept: 'application/json' } }); }
    catch { return jsonResponse({ error: 'listings service unavailable' }, 502, origin); }
    if (!res.ok) {
        const status = res.status === 400 ? 400 : res.status === 429 ? 429 : 502;
        return jsonResponse({ error: `listings service ${res.status}` }, status, origin);
    }

    let data;
    try { data = await res.json(); } catch { return jsonResponse({ error: 'bad response from listings service' }, 502, origin); }
    let value = Array.isArray(data.value) ? data.value : [];
    if (resource === 'Property') value = value.filter(l => l.InternetEntireListingDisplayYN !== false);
    value = value.map(r => cleanRecord(resource, r));
    if (limitMedia) {
        value.forEach(p => {
            if (Array.isArray(p.Media) && p.Media.length > 1) {
                p.Media.sort((a, b) => (a.Order || 0) - (b.Order || 0));
                p.Media = [p.Media[0]];
            }
        });
    }
    const out = { value };
    if (data['@odata.count'] !== undefined) out['@odata.count'] = data['@odata.count'];
    const body = JSON.stringify(out);

    ctx.waitUntil(cache.put(cacheKey, new Response(body, { headers: { 'Content-Type': 'application/json', 'Cache-Control': 'public, s-maxage=300' } })));
    return jsonResponse(body, 200, origin, { 'Cache-Control': 'public, max-age=300' });
}

export default {
    async fetch(req, env, ctx) {
        const url = new URL(req.url);

        // New cached endpoint
        if (url.pathname === '/api/cached-listings') {
            const results = await env.DB.prepare("SELECT * FROM listings").all();
            const headers = new Headers();
            headers.set('Access-Control-Allow-Origin', '*');
            headers.set('Content-Type', 'application/json');
            // Cache for 1 min on client, 3 min on edge so 15-min cron updates propagate promptly
            headers.set('Cache-Control', 'public, max-age=60, s-maxage=180');
            return new Response(JSON.stringify(results.results || []), { headers });
        }

        if (url.pathname === '/api/cached-openhouses') {
            const results = await env.DB.prepare("SELECT * FROM open_houses").all();
            const headers = new Headers();
            headers.set('Access-Control-Allow-Origin', '*');
            headers.set('Content-Type', 'application/json');
            headers.set('Cache-Control', 'public, max-age=60, s-maxage=60'); // Fresh cache
            
            const CCOR_CITIES = ['BONITA SPRINGS', 'ESTERO'];

            // Format to match what frontend expects and filter to Bonita/Estero (BER/CCOR)
            const data = (results.results || []).map(row => {
                let property = null;
                try { property = JSON.parse(row.PropertyData); } catch(e) {}
                return {
                    oh: {
                        OpenHouseKey: row.OpenHouseKey,
                        ListingKey: row.ListingKey,
                        OpenHouseStartTime: row.OpenHouseStartTime,
                        OpenHouseEndTime: row.OpenHouseEndTime,
                        OpenHouseDate: row.OpenHouseDate,
                        OpenHouseRemarks: row.OpenHouseRemarks
                    },
                    property
                };
            }).filter(x => {
                if (!x.property || !x.property.City) return false;
                const city = x.property.City.toUpperCase().trim();
                const orig = (x.property.OriginatingSystemName || '').toLowerCase();
                const agentId = (x.property.ListAgentMlsId || '').toUpperCase();
                const officeId = (x.property.ListOfficeMlsId || '').toUpperCase();
                return CCOR_CITIES.includes(city) || orig.includes('bonita') || agentId.startsWith('B') || officeId.startsWith('B');
            });

            return new Response(JSON.stringify(data), { headers });
        }

        // Manual sync triggers: need `Authorization: Bearer <SYNC_KEY>` (secret); off when SYNC_KEY is unset.
        if (url.pathname === '/api/manual-sync' || url.pathname === '/api/sync-listings' || url.pathname === '/api/sync-openhouses') {
            if (!(await isSyncAuthorized(req, env))) return new Response('Not found', { status: 404 });
            if (url.pathname !== '/api/sync-openhouses') await this.syncListings(env);
            if (url.pathname !== '/api/sync-listings') await this.syncOpenHouses(env);
            return new Response('Sync complete', { status: 200 });
        }

        // Restricted OData pass-through (see PROXY_RESOURCES above)
        if (url.pathname.startsWith('/api/v2/')) {
            return proxyOData(req, env, ctx, url);
        }

        return new Response('Not allowed', { status: 403 });
    },

    async scheduled(event, env, ctx) {
        // Determine current hour in Eastern Time (America/New_York)
        const estFormatter = new Intl.DateTimeFormat('en-US', {
            timeZone: 'America/New_York',
            hour: 'numeric',
            hourCycle: 'h23'
        });
        const currentHour = parseInt(estFormatter.format(new Date(event?.scheduledTime || Date.now())), 10);
        console.log(`[Scheduled Sync] Triggered at ${new Date().toISOString()} (Eastern Hour: ${currentHour}:00 EST)`);

        // Time window: 9 AM to 9 PM EST (9 to 21 inclusive). No sync at night.
        if (currentHour < 9 || currentHour > 21) {
            console.log(`[Scheduled Sync] Hour ${currentHour}:00 EST is outside 9 AM - 9 PM window. Skipping night sync (0 writes).`);
            return;
        }

        // Open houses: Every 2 hours within 9am-9pm EST (9, 11, 13, 15, 17, 19, 21 -> 7 runs/day)
        const OPEN_HOUSE_HOURS = [9, 11, 13, 15, 17, 19, 21];

        // Listings: 3 times during 9am-9pm EST (9:00 AM, 3:00 PM, 9:00 PM EST -> 9, 15, 21 -> 3 runs/day)
        const LISTING_HOURS = [9, 15, 21];

        const shouldSyncListings = LISTING_HOURS.includes(currentHour);
        const shouldSyncOpenHouses = OPEN_HOUSE_HOURS.includes(currentHour);

        if (shouldSyncListings) {
            console.log(`[Scheduled Sync] Starting listings sync for ${currentHour}:00 EST...`);
            await this.syncListings(env);
        }

        if (shouldSyncOpenHouses) {
            console.log(`[Scheduled Sync] Starting open houses sync for ${currentHour}:00 EST...`);
            await this.syncOpenHouses(env);
        }
    },

    async syncListings(env) {
        console.log("Starting Listing Sync...");
        const SEL = "ListingKey,ListingId,ListPrice,UnparsedAddress,City,CountyOrParish,BedroomsTotal,BathroomsTotalInteger,LivingArea,StandardStatus,PropertyType,PropertySubType,Media,ListingContractDate,Coordinates,ModificationTimestamp,YearBuilt,LotSizeAcres,ListAgentFullName,ListOfficeName,ListOfficePhone,ListAgentMlsId";
        const baseF = "OriginatingSystemKey eq 'bsaor' and StateOrProvince eq 'FL' and (StandardStatus eq 'Active' or StandardStatus eq 'Active Under Contract' or StandardStatus eq 'Pending') and (CountyOrParish eq 'Lee' or CountyOrParish eq 'Collier') and (toupper(City) eq 'BONITA SPRINGS' or toupper(City) eq 'ESTERO' or toupper(City) eq 'NAPLES' or toupper(City) eq 'FORT MYERS' or toupper(City) eq 'FT MYERS' or toupper(City) eq 'FT. MYERS')";

        // 1. Fetch existing listing keys and modification timestamps from D1 for smart diffing
        const existingMap = new Map();
        try {
            const existingRecords = await env.DB.prepare("SELECT ListingKey, ModificationTimestamp FROM listings").all();
            for (const row of (existingRecords.results || [])) {
                existingMap.set(row.ListingKey, row.ModificationTimestamp || '');
            }
            console.log(`Loaded ${existingMap.size} existing listings from D1 for diffing.`);
        } catch (e) {
            console.error("Failed to load existing listings for diffing, falling back to full insert:", e);
        }

        const BATCH = 200;
        const allFetchedKeys = new Set();
        let updatedCount = 0;
        let skippedCount = 0;
        
        const p = new URLSearchParams({
            '$filter': baseF,
            '$select': SEL,
            '$top': BATCH
        });
        
        let next = `https://api.bridgedataoutput.com/api/v2/OData/bsaor/Property?${p}&access_token=${env.BRIDGE_TOKEN}`;

        while (next) {
            const res = await fetch(next);
            if (!res.ok) {
                console.error("Bridge API error during sync:", res.status);
                break;
            }
            const data = await res.json();
            const items = data.value || [];
            if (!items.length) break;

            const statements = [];
            for (const i of items) {
                allFetchedKeys.add(i.ListingKey);

                // Diff check: if listing already exists with identical ModificationTimestamp, skip D1 write
                if (existingMap.has(i.ListingKey) && existingMap.get(i.ListingKey) === (i.ModificationTimestamp || '')) {
                    skippedCount++;
                    continue;
                }

                let photo = "";
                if (i.Media && i.Media.length) {
                    const sorted = i.Media.sort((a, b) => (a.Order || 0) - (b.Order || 0));
                    photo = sorted[0].MediaURL || sorted[0].MediaUrl || sorted[0].MediaURLLarge || "";
                }
                statements.push(env.DB.prepare(`
                    INSERT OR REPLACE INTO listings (
                        ListingKey, ListingId, ListPrice, UnparsedAddress, City, CountyOrParish, 
                        BedroomsTotal, BathroomsTotalInteger, LivingArea, StandardStatus, 
                        PropertyType, PropertySubType, PrimaryPhoto, ListingContractDate, 
                        Latitude, Longitude, ModificationTimestamp, YearBuilt, LotSizeAcres,
                        ListAgentFullName, ListOfficeName, ListOfficePhone, ListAgentMlsId
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                `).bind(
                    i.ListingKey, i.ListingId, i.ListPrice, i.UnparsedAddress, i.City, i.CountyOrParish,
                    i.BedroomsTotal, i.BathroomsTotalInteger, i.LivingArea, i.StandardStatus,
                    i.PropertyType, i.PropertySubType, photo, i.ListingContractDate,
                    i.Coordinates?.[1] || null, i.Coordinates?.[0] || null, i.ModificationTimestamp,
                    i.YearBuilt || null, i.LotSizeAcres || null,
                    i.ListAgentFullName || null, i.ListOfficeName || null, i.ListOfficePhone || null,
                    i.ListAgentMlsId || null
                ));
                updatedCount++;
            }

            if (statements.length > 0) {
                await env.DB.batch(statements);
            }
            
            next = data['@odata.nextLink'] || null;
            if (next && !next.includes('access_token')) {
                next += (next.includes('?') ? '&' : '?') + 'access_token=' + env.BRIDGE_TOKEN;
            }
        }

        // Cleanup: Remove listings in D1 that are no longer in the active OData set
        if (allFetchedKeys.size > 0 && existingMap.size > 0) {
            const staleKeys = [];
            for (const key of existingMap.keys()) {
                if (!allFetchedKeys.has(key)) {
                    staleKeys.push(key);
                }
            }
            if (staleKeys.length > 0) {
                for (let i = 0; i < staleKeys.length; i += 50) {
                    const chunk = staleKeys.slice(i, i + 50);
                    const placeholders = chunk.map(() => "?").join(",");
                    await env.DB.prepare(`DELETE FROM listings WHERE ListingKey IN (${placeholders})`).bind(...chunk).run();
                }
                console.log(`Removed ${staleKeys.length} stale listings from D1.`);
            }
        }

        console.log(`Sync Complete. Fetched: ${allFetchedKeys.size} | Updated: ${updatedCount} | Skipped unchanged: ${skippedCount}`);
    },

    async syncOpenHouses(env) {
        const EVENT_START = '2026-10-30';
        const EVENT_END = '2026-11-01';
        const ohFilter = `(OpenHouseStatus eq 'Active' or OpenHouseStatus eq null) and OriginatingSystemName eq 'Bonita Springs' and OpenHouseDate ge ${EVENT_START} and OpenHouseDate le ${EVENT_END}`;
        const ohURL = `https://api.bridgedataoutput.com/api/v2/OData/bsaor/OpenHouse?$filter=${encodeURIComponent(ohFilter)}&$top=200&$orderby=OpenHouseStartTime asc&access_token=${env.BRIDGE_TOKEN}`;
        
        let ohRec = [];
        let next = ohURL;
        while (next) {
            const res = await fetch(next);
            if (!res.ok) break;
            const d = await res.json();
            ohRec.push(...(d.value || []));
            next = d['@odata.nextLink'] || null;
            if (next && !next.includes('access_token')) {
                next += (next.includes('?') ? '&' : '?') + 'access_token=' + env.BRIDGE_TOKEN;
            }
        }
        
        const listingKeys = [...new Set(ohRec.map(r => r.ListingKey))];
        let properties = [];
        const PROP_SEL = 'ListingKey,ListingId,UnparsedAddress,City,PostalCode,ListPrice,PropertyType,PropertySubType,BedroomsTotal,BathroomsTotalInteger,LivingArea,LotSizeAcres,YearBuilt,StandardStatus,SubdivisionName,ListAgentFullName,ListAgentEmail,ListAgentDirectPhone,ListAgentKey,ListAgentMlsId,ListOfficeName,ListOfficePhone,ListOfficeMlsId,OriginatingSystemName,PublicRemarks,Coordinates,Media';
        
        for (let i = 0; i < listingKeys.length; i += 25) {
            const chunk = listingKeys.slice(i, i + 25);
            const batchFilter = chunk.map(k => `ListingKey eq '${k}'`).join(' or ');
            const pURL = `https://api.bridgedataoutput.com/api/v2/OData/bsaor/Property?$filter=${encodeURIComponent(`(${batchFilter})`)}&$top=100&$select=${PROP_SEL}&access_token=${env.BRIDGE_TOKEN}`;
            const pres = await fetch(pURL);
            if (pres.ok) {
                const pd = await pres.json();
                properties.push(...(pd.value || []));
            }
        }

        const propMap = new Map(properties.map(p => [p.ListingKey, p]));
        const CCOR_CITIES = ['BONITA SPRINGS', 'ESTERO'];

        // Filter Open House records to only Bonita / Estero / Bonita agents
        const filteredOhRec = ohRec.filter(oh => {
            const p = propMap.get(oh.ListingKey);
            if (!p || !p.City) return false;
            const city = p.City.toUpperCase().trim();
            const orig = (p.OriginatingSystemName || '').toLowerCase();
            const agentId = (p.ListAgentMlsId || '').toUpperCase();
            const officeId = (p.ListOfficeMlsId || '').toUpperCase();
            return CCOR_CITIES.includes(city) || orig.includes('bonita') || agentId.startsWith('B') || officeId.startsWith('B');
        });

        // 1. Fetch existing open houses for diffing
        const existingMap = new Map();
        try {
            const existing = await env.DB.prepare("SELECT OpenHouseKey, OpenHouseStartTime, OpenHouseEndTime, OpenHouseDate, OpenHouseRemarks, length(PropertyData) as len FROM open_houses").all();
            for (const row of (existing.results || [])) {
                existingMap.set(row.OpenHouseKey, `${row.OpenHouseStartTime}|${row.OpenHouseEndTime}|${row.OpenHouseDate}|${row.OpenHouseRemarks}|${row.len}`);
            }
        } catch (e) {
            console.error("Failed to load existing open houses for diffing:", e);
        }

        const statements = [];
        let ohSkipped = 0;
        let ohUpdated = 0;
        for (const oh of filteredOhRec) {
            const key = oh.OpenHouseKey || oh.ListingKey;
            const p = propMap.get(oh.ListingKey) || null;
            const pStr = JSON.stringify(p);
            const sig = `${oh.OpenHouseStartTime}|${oh.OpenHouseEndTime}|${oh.OpenHouseDate}|${oh.OpenHouseRemarks}|${pStr.length}`;
            if (existingMap.has(key) && existingMap.get(key) === sig) {
                ohSkipped++;
                continue;
            }
            statements.push(env.DB.prepare(`
                INSERT OR REPLACE INTO open_houses (
                    OpenHouseKey, ListingKey, OpenHouseStartTime, OpenHouseEndTime, OpenHouseDate, OpenHouseRemarks, PropertyData
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
            `).bind(
                key, oh.ListingKey, oh.OpenHouseStartTime, oh.OpenHouseEndTime, oh.OpenHouseDate, oh.OpenHouseRemarks, pStr
            ));
            ohUpdated++;
        }

        // Batch execution in chunks of 50
        for (let i = 0; i < statements.length; i += 50) {
            await env.DB.batch(statements.slice(i, i + 50));
        }

        // Cleanup: remove all open houses in DB that are not in filteredOhRec
        const validOhKeys = new Set(filteredOhRec.map(oh => oh.OpenHouseKey || oh.ListingKey));
        const staleKeys = [];
        for (const key of existingMap.keys()) {
            if (!validOhKeys.has(key)) {
                staleKeys.push(key);
            }
        }
        for (let i = 0; i < staleKeys.length; i += 50) {
            const chunk = staleKeys.slice(i, i + 50);
            const placeholders = chunk.map(() => "?").join(",");
            await env.DB.prepare(`DELETE FROM open_houses WHERE OpenHouseKey IN (${placeholders})`).bind(...chunk).run();
        }
        console.log(`Synced Open Houses. Total: ${filteredOhRec.length} | Updated: ${ohUpdated} | Skipped unchanged: ${ohSkipped} | Stale removed: ${staleKeys.length}`);
    }
};
