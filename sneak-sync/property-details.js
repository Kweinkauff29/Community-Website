import { BRIDGE_PROPERTY_ENDPOINT, fetchBridgeOData } from './bridge.js';
import { marketingValue, propertyFields, publicHttps } from '../sneak-shared/property-fields.js';

const fields = Object.values(propertyFields).flatMap(section=>Object.keys(section));

export async function refreshPublishedPropertyDetails(env) {
    if (!env.BRIDGE_TOKEN) return;
    const db = env.DB;
    const {results} = await db.prepare(`SELECT DISTINCT l.ListingKey FROM sneak_listing_pages p
        JOIN sneak_listings l ON l.ListingKey=p.listing_key
        LEFT JOIN sneak_listing_public_details d ON d.listing_key=l.ListingKey
        WHERE p.published=1 AND l.InternetEntireListingDisplayYN=1
          AND (d.refreshed_at IS NULL OR d.refreshed_at < datetime('now','-6 hours'))
        ORDER BY d.refreshed_at, l.ListingKey LIMIT 12`).all();
    if (!results.length) return;
    const filter = results.map(({ListingKey})=>"ListingKey eq '" + ListingKey.replaceAll("'","''") + "'").join(' or ');
    // A small, separate query avoids making the inventory sync depend on optional fields.
    const {value=[]} = await fetchBridgeOData(BRIDGE_PROPERTY_ENDPOINT, {'$filter':filter,'$top':results.length}, env);
    const byKey = new Map(value.map(row=>[row.ListingKey,row]));
    for (const {ListingKey} of results) {
        const row = byKey.get(ListingKey);
        const details = {};
        if (row?.InternetEntireListingDisplayYN === true || row?.InternetEntireListingDisplayYN === 1) {
            for (const field of fields) {
                const clean = marketingValue(row[field]);
                if (clean !== null && clean !== '') details[field] = clean;
            }
            details.tour = publicHttps(row.VirtualTourURLUnbranded);
        }
        await db.prepare(`INSERT INTO sneak_listing_public_details(listing_key,details_json,refreshed_at)
            SELECT ListingKey,?,datetime('now') FROM sneak_listings WHERE ListingKey=?
            ON CONFLICT(listing_key) DO UPDATE SET details_json=excluded.details_json,refreshed_at=excluded.refreshed_at`)
            .bind(JSON.stringify(details),ListingKey).run();
    }
    console.log(JSON.stringify({event:'published_property_details_refreshed',listings:results.length,matched:byKey.size}));
}
