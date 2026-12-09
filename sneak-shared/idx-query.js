/**
 * sneak-shared/idx-query.js
 * 
 * Shared SNEAK IDX Query & Filter Engine
 * Centralized repository for SQL query compilation, tenant scope enforcement,
 * spatial filters (radius, polygon, bounding box), display compliance, and
 * saved-search matching parity across Serving Worker and Alert Worker.
 */

/**
 * Builds parameterized SQL WHERE clause and bindings for tenant listing scope.
 * Fails closed on missing or invalid scope configuration.
 */
export function buildTenantListingScope(site, tableAlias = '') {
    const prefix = tableAlias ? `${tableAlias}.` : '';

    if (site.scope_type === 'market') {
        return {
            valid: true,
            clause: '1=1',
            binds: []
        };
    }

    if (site.scope_type === 'agent') {
        if (site.scope_value && typeof site.scope_value === 'string' && site.scope_value.trim()) {
            return {
                valid: true,
                clause: `${prefix}ListAgentMlsId = ?`,
                binds: [site.scope_value.trim()]
            };
        }
        // Missing agent scope value -> Fail closed
        return {
            valid: false,
            clause: '1=0',
            binds: [],
            error: 'MissingAgentScopeValue'
        };
    }

    if (site.scope_type === 'office') {
        if (site.scope_value && typeof site.scope_value === 'string' && site.scope_value.trim()) {
            const val = site.scope_value.trim();
            return {
                valid: true,
                clause: `(${prefix}ListOfficeMlsId = ? OR ${prefix}ListOfficeKey = ?)`,
                binds: [val, val]
            };
        }
        // Missing office scope value -> Fail closed
        return {
            valid: false,
            clause: '1=0',
            binds: [],
            error: 'MissingOfficeScopeValue'
        };
    }

    // Unknown or unconfigured scope_type -> Fail closed
    return {
        valid: false,
        clause: '1=0',
        binds: [],
        error: 'InvalidScopeType'
    };
}

/**
 * Validates whether a listing is eligible for IDX / Internet display.
 * Strictly fail-closed: requires InternetEntireListingDisplayYN = 1.
 */
export function isListingIdxEligible(listing) {
    if (!listing) return false;
    if (listing.InternetEntireListingDisplayYN !== 1) {
        return false;
    }
    const eligibleStatuses = ['Active', 'Active Under Contract', 'Pending'];
    if (listing.StandardStatus && !eligibleStatuses.includes(listing.StandardStatus)) {
        return false;
    }
    return true;
}

/**
 * Suppresses address fields if InternetAddressDisplayYN is not 1.
 * Strictly fail-closed: suppresses address on false or null/unknown.
 */
export function applyListingDisplayControls(item) {
    if (!item) return item;
    const transformed = { ...item };
    if (transformed.InternetAddressDisplayYN !== 1) {
        transformed.UnparsedAddress = "Address Undisclosed";
        transformed.StreetNumber = "";
        transformed.StreetName = "";
        transformed.UnitNumber = "";
    }
    return transformed;
}

function streetAddressSearch(value) {
    const firstLine = value.replace(/,\s*(?=(?:unit|apt|apartment|suite|ste)\b)/i, ' ').split(',')[0].toLowerCase().trim();
    if (!/^\d+[a-z]?\s+\p{L}/u.test(firstLine)) return null;

    const suffixes = {
        avenue: 'ave', boulevard: 'blvd', circle: 'cir', court: 'ct',
        drive: 'dr', lane: 'ln', parkway: 'pkwy', place: 'pl',
        road: 'rd', street: 'st', terrace: 'ter', trail: 'trl'
    };
    const address = firstLine
        .replace(/\s+(?:unit|apt\.?|apartment|suite|ste\.?)\s+#?\s*(?=[a-z0-9-]+$)|\s+#\s*/g, ' ')
        .replace(/\b([a-z]+)\.?(?=(?:\s+[a-z]?\d[\w-]*)?$)/, (match, word) =>
            Object.hasOwn(suffixes, word) ? suffixes[word] : match)
        .replace(/\s+/g, ' ');
    const unit = address.match(/\s([a-z]?\d[\w-]*)$/);
    const escapeLike = input => input.replace(/[!%_]/g, '!$&');
    return unit
        ? { pattern: escapeLike(address.slice(0, unit.index)) + ' %', unit: unit[1] }
        : { pattern: escapeLike(address) + '%', unit: null };
}

function streetAddressClause(address) {
    const unitFilter = address.unit ? ' AND LOWER(UnitNumber) = ?' : '';
    return {
        clause: "(InternetAddressDisplayYN = 1 AND LOWER(UnparsedAddress) LIKE ? ESCAPE '!'" + unitFilter + ')',
        binds: address.unit ? [address.pattern, address.unit] : [address.pattern]
    };
}

export const escapeLocationLike = value => value.replace(/[!%_]/g, '!$&');

export function normalizeLocationText(value) {
    return value.trim().replace(/\s+/g, ' ')
        .replace(/(?:,\s*|\s+)(?:fl\.?|florida)$/i, '')
        .replace(/\bft\.?\s+/gi, 'Fort ')
        .replace(/\bcounty of\s+/i, '')
        .trim().toLowerCase();
}

export const countyNameSQL = "replace(lower(trim(CountyOrParish)), ' county', '')";
const zipSQL = "substr(trim(PostalCode), 1, 5)";

export function buildListingTextFilter(value, { legacyLocation = false, partialListingId = false, scope } = {}) {
    const q = value.trim();
    const address = streetAddressSearch(q);
    if (address) return streetAddressClause(address);

    const place = normalizeLocationText(q);
    const zip = place.match(/(?:^|[ ,])(\d{5})(?:-\d{4})?$/)?.[1];
    if (zip) {
        return {
            clause: `(${zipSQL} = ? OR lower(ListingId) = lower(?) OR lower(ListingKey) = lower(?))`,
            binds: [zip, q, q]
        };
    }
    if (/\bcounty$/i.test(place) || /^county of\s/i.test(q)) {
        const [city, county] = place.split(',').map(part => part.trim().replace(/\s+county$/, ''));
        return county
            ? { clause: `(${countyNameSQL} = ? AND LOWER(TRIM(City)) = ?)`, binds: [county, city] }
            : { clause: countyNameSQL + ' = ?', binds: [city] };
    }

    const parts = place.split(',').map(part => part.trim()).filter(Boolean);
    const name = parts[0] || place;
    const city = parts[1];
    const like = '%' + escapeLocationLike(name) + '%';
    if (city) {
        return {
            clause: "(LOWER(SubdivisionName) LIKE ? ESCAPE '!' AND LOWER(TRIM(City)) = ?)",
            binds: [like, city]
        };
    }

    const cityMatch = legacyLocation ? 'LOWER(City) = LOWER(?)' : "LOWER(City) LIKE ? ESCAPE '!'";
    const addressMatch = "(InternetAddressDisplayYN = 1 AND LOWER(UnparsedAddress) LIKE ? ESCAPE '!')";
    const agentMatch = "(LOWER(ListAgentFullName) LIKE ? ESCAPE '!' OR LOWER(ListAgentMlsId) = ?)";
    const listId = partialListingId ? "LOWER(ListingId) LIKE ? ESCAPE '!'" : "LOWER(ListingId) = LOWER(?)";
    const flexible = `(${cityMatch} OR LOWER(SubdivisionName) LIKE ? ESCAPE '!' OR ${countyNameSQL} = ?
            OR ${addressMatch} OR LOWER(ListingKey) = LOWER(?) OR ${listId} OR ${agentMatch})`;
    const flexibleBinds = [legacyLocation ? name : like, like, name, like, q, partialListingId ? like : q, like, q.toLowerCase()];
    if (!scope) return {clause:flexible, binds:flexibleBinds};

    // An exact feed city or county takes precedence over incidental address or agent-name matches.
    const isNamedArea = `(LOWER(TRIM(City)) = ? OR ${countyNameSQL} = ?)`;
    return {
        clause: `(${isNamedArea} OR (${flexible} AND NOT EXISTS (
            SELECT 1 FROM sneak_listings WHERE ${scope.clause} AND InternetEntireListingDisplayYN = 1
              AND StandardStatus IN ('Active', 'Active Under Contract', 'Pending') AND ${isNamedArea}
        )))`,
        binds: [name, name, ...flexibleBinds, ...scope.binds, name, name]
    };
}

/**
 * Shared filter helper that compiles parameterized SQL query filters
 * for /idx/v1/search, /idx/v1/map, and Alert Worker saved search matching.
 */
export function buildCommonListingFilters(params, site) {
    const get = (key) => (typeof params.get === 'function' ? params.get(key) : params[key]);
    const has = (key) => (typeof params.has === 'function' ? params.has(key) : (key in params && params[key] !== undefined && params[key] !== null));

    const city = (get('city') || '').substring(0, 200);
    const county = (get('county') || get('CountyOrParish') || '').substring(0, 200).trim();
    const postalCode = (get('postalCode') || get('zip') || get('PostalCode') || '').substring(0, 20).trim();
    const subdivision = (get('subdivision') || get('SubdivisionName') || '').substring(0, 200).trim();
    const location = (get('location') || '').substring(0, 200).trim();

    // Parse price parameters: minPrice, maxPrice, or combined price string (e.g. "300000-600000" or "500000")
    let rawPrice = (get('price') || '').toString().trim();
    let minPrice = parseFloat(get('minPrice') || get('min_price') || get('priceMin')) || null;
    let maxPrice = parseFloat(get('maxPrice') || get('max_price') || get('priceMax')) || null;
    if (rawPrice && !minPrice && !maxPrice) {
        if (rawPrice.includes('-') || rawPrice.includes('_')) {
            const parts = rawPrice.split(/[-_]/).map(p => parseFloat(p.trim().replace(/[^0-9.]/g, ''))).filter(n => !isNaN(n));
            if (parts.length >= 2) {
                minPrice = parts[0];
                maxPrice = parts[1];
            } else if (parts.length === 1) {
                maxPrice = parts[0];
            }
        } else {
            const num = parseFloat(rawPrice.replace(/[^0-9.]/g, ''));
            if (!isNaN(num) && num > 0) {
                maxPrice = num;
            }
        }
    }

    const beds = parseInt(get('beds') || get('bed') || get('minBeds'), 10) || null;
    const baths = parseInt(get('baths') || get('bath') || get('minBaths'), 10) || null;
    const minSqft = parseFloat(get('minSqft') || get('minLivingArea')) || null;
    const maxSqft = parseFloat(get('maxSqft') || get('maxLivingArea')) || null;
    const minAcres = parseFloat(get('minAcres') || get('minLotSizeAcres')) || null;
    const maxAcres = parseFloat(get('maxAcres') || get('maxLotSizeAcres')) || null;
    const minYear = parseInt(get('minYear') || get('minYearBuilt'), 10) || null;
    const maxYear = parseInt(get('maxYear') || get('maxYearBuilt'), 10) || null;
    const waterfront = get('waterfront');
    const pool = get('pool');
    const garage = parseInt(get('garage') || get('minGarage'), 10) || null;
    const newConstruction = get('newConstruction');
    const openHouseOnly = get('openHouse') === '1' || get('openHouseOnly') === 'true' || get('openHouse') === true ||
                          get('openHouses') === '1' || get('openHouses') === 'true' || get('open_houses') === '1' || get('open_houses') === 'true';
    const foreclosureOnly = ['1', 'true', true].includes(get('foreclosure'));
    const priceReduced = get('priceReduced') === '1' || get('priceReduced') === 'true' || get('priceReduced') === true;
    const newListingDays = parseInt(get('newListingDays'), 10) || null;
    const zoning = (get('zoning') || '').trim();
    const propertyType = (get('propertyType') || 'sale').toLowerCase();
    const propertySubType = get('propertySubType');
    const status = get('status') || 'Active';
    const q = (get('q') || get('search') || '').substring(0, 200).trim();

    const whereClauses = [];
    const bindValues = [];

    // 1. Enforce Fail-Closed Tenant Scope
    const scope = buildTenantListingScope(site);
    if (!scope.valid) {
        return { valid: false, error: scope.error };
    }
    whereClauses.push(scope.clause);
    bindValues.push(...scope.binds);

    // 2. Internet Entire Listing Display Compliance (Fail Closed)
    whereClauses.push("InternetEntireListingDisplayYN = 1");

    // Optional agent, featured, or office filter narrowing
    const rawAgent = get('agentMlsId') || get('agent') || get('agents');
    const isFeatured = get('featured') === '1' || get('featured') === 'true' || get('featuredOnly') === 'true';
    if (rawAgent) {
        const agentIds = String(rawAgent).split(',').map(a => a.trim()).filter(Boolean);
        if (agentIds.length === 1) {
            whereClauses.push("ListAgentMlsId = ?");
            bindValues.push(agentIds[0]);
        } else if (agentIds.length > 1) {
            const placeholders = agentIds.map(() => '?').join(',');
            whereClauses.push(`ListAgentMlsId IN (${placeholders})`);
            bindValues.push(...agentIds);
        }
    } else if (isFeatured) {
        const fallbackAgent = site.default_agent_mls_id || (site.scope_type === 'agent' ? site.scope_value : null);
        if (fallbackAgent) {
            whereClauses.push("ListAgentMlsId = ?");
            bindValues.push(fallbackAgent);
        }
    }
    const agentName = get('agentName');
    if (agentName) {
        whereClauses.push("LOWER(ListAgentFullName) LIKE ?");
        bindValues.push(`%${agentName.toLowerCase().trim()}%`);
    }
    const officeMlsId = get('officeMlsId') || get('office');
    if (officeMlsId) {
        whereClauses.push("(ListOfficeMlsId = ? OR ListOfficeKey = ?)");
        bindValues.push(officeMlsId, officeMlsId);
    }

    // 3. Standard Status Filtering
    if (status === 'Pending') {
        whereClauses.push("(StandardStatus = 'Pending' OR StandardStatus = 'Active Under Contract')");
    } else if (status === 'Active Under Contract') {
        whereClauses.push("StandardStatus = 'Active Under Contract'");
    } else if (status === 'Closed') {
        whereClauses.push("StandardStatus = 'Closed'");
    } else if (status === 'All') {
        whereClauses.push("(StandardStatus = 'Active' OR StandardStatus = 'Active Under Contract' OR StandardStatus = 'Pending')");
    } else {
        whereClauses.push("StandardStatus = 'Active'");
    }

    // 4. Property Type Filtering
    if (propertyType === 'sale') {
        whereClauses.push("(PropertyType = 'Residential' OR PropertyType = 'Residential Income' OR PropertyType = 'Boat Dock')");
    } else if (propertyType === 'rental') {
        whereClauses.push("PropertyType = 'Residential Lease'");
    } else if (propertyType === 'commercial') {
        whereClauses.push("(PropertyType = 'Commercial Sale' OR PropertyType = 'Commercial' OR PropertyType = 'Commercial Lease' OR PropertyType = 'Business Opportunity')");
    } else if (propertyType === 'land') {
        whereClauses.push("PropertyType = 'Land'");
    } else if (propertyType && propertyType !== 'all') {
        whereClauses.push("PropertyType = ?");
        bindValues.push(propertyType);
    }

    // 5. SubType Filtering (Only apply residential expansion if propertyType is sale or rental or all)
    if (propertySubType && (propertyType === 'sale' || propertyType === 'rental' || propertyType === 'all')) {
        const subTypes = (Array.isArray(propertySubType) ? propertySubType : String(propertySubType).split(','))
            .map(s => s.trim())
            .filter(Boolean);

        if (subTypes.length > 0) {
            const expanded = [];
            subTypes.forEach(st => {
                if (st === 'Single Family Residence') { expanded.push('Single Family Residence', 'Manufactured Home'); }
                else if (st === 'Condominium') { expanded.push('Condominium', 'High Rise (8+)', 'Mid Rise (4-7)', 'Low Rise (1-3)'); }
                else if (st === 'Townhouse') { expanded.push('Townhouse'); }
                else if (st === 'Multi Family') { expanded.push('Multi Family', 'Duplex', 'Triplex', 'Quadruplex'); }
                else if (st === 'Villa') { expanded.push('Villa Attached', 'Villa Detached'); }
                else { expanded.push(st); }
            });
            const placeholders = expanded.map(() => '?').join(',');
            whereClauses.push(`PropertySubType IN (${placeholders})`);
            bindValues.push(...expanded);
        }
    }

    // 6. City Filtering
    if (city) {
        const cities = (Array.isArray(city) ? city : String(city).split(',')).map(c => c.trim()).filter(Boolean);
        if (cities.length === 1) {
            whereClauses.push("LOWER(City) = LOWER(?)");
            bindValues.push(cities[0]);
        } else if (cities.length > 1) {
            const placeholders = cities.map(() => 'LOWER(?)').join(',');
            whereClauses.push(`LOWER(City) IN (${placeholders})`);
            bindValues.push(...cities);
        }
    }

    // 7. County Filtering
    if (county) {
        whereClauses.push(countyNameSQL + " = ?");
        bindValues.push(normalizeLocationText(county).replace(/\s+county$/, ""));
    }

    // 8. Postal Code Filtering
    if (postalCode) {
        whereClauses.push(zipSQL + " = ?");
        bindValues.push(postalCode.split("-")[0]);
    }

    // 9. Subdivision Filtering
    if (subdivision) {
        let cleanSub = subdivision.replace(/,\s*(fl|florida)$/i, '').trim();
        if (cleanSub.includes(',')) {
            cleanSub = cleanSub.split(',')[0].trim();
        }
        whereClauses.push("LOWER(SubdivisionName) LIKE ?");
        bindValues.push(`%${cleanSub.toLowerCase()}%`);
    }

    if (location && !city && !subdivision && !q) {
        const lookup = buildListingTextFilter(location, { legacyLocation: true, scope });
        whereClauses.push(lookup.clause);
        bindValues.push(...lookup.binds);
    }

    // 10. Price Range
    if (minPrice !== null && minPrice > 0) {
        whereClauses.push("ListPrice >= ?");
        bindValues.push(minPrice);
    }
    if (maxPrice !== null && maxPrice > 0) {
        whereClauses.push("ListPrice <= ?");
        bindValues.push(maxPrice);
    }

    // 11. Bedrooms / Bathrooms (Only apply to residential search)
    if (propertyType === 'sale' || propertyType === 'rental' || propertyType === 'all') {
        if (beds !== null && beds > 0) {
            whereClauses.push("BedroomsTotal >= ?");
            bindValues.push(beds);
        }
        if (baths !== null && baths > 0) {
            whereClauses.push("BathroomsTotalInteger >= ?");
            bindValues.push(baths);
        }
    }

    // 12. Size: Living Area (Sqft) min/max
    if (minSqft !== null && minSqft > 0) {
        whereClauses.push("LivingArea >= ?");
        bindValues.push(minSqft);
    }
    if (maxSqft !== null && maxSqft > 0) {
        whereClauses.push("LivingArea <= ?");
        bindValues.push(maxSqft);
    }

    // 13. Size: Lot Size (Acres) min/max
    if (minAcres !== null && minAcres > 0) {
        whereClauses.push("LotSizeAcres >= ?");
        bindValues.push(minAcres);
    }
    if (maxAcres !== null && maxAcres > 0) {
        whereClauses.push("LotSizeAcres <= ?");
        bindValues.push(maxAcres);
    }

    // 14. Year Built min/max
    if (minYear !== null && minYear > 0) {
        whereClauses.push("YearBuilt >= ?");
        bindValues.push(minYear);
    }
    if (maxYear !== null && maxYear > 0) {
        whereClauses.push("YearBuilt <= ?");
        bindValues.push(maxYear);
    }

    // 15. Wave-1 Amenities
    if (waterfront === '1' || waterfront === 'true' || waterfront === true) {
        whereClauses.push("WaterfrontYN = 1");
    }
    if (pool === '1' || pool === 'true' || pool === true) {
        whereClauses.push("PoolPrivateYN = 1");
    }
    if (garage !== null && garage > 0) {
        whereClauses.push("GarageSpaces >= ?");
        bindValues.push(garage);
    }
    if (newConstruction === '1' || newConstruction === 'true' || newConstruction === true) {
        whereClauses.push("NewConstructionYN = 1");
    }
    if (priceReduced) {
        whereClauses.push("(OriginalListPrice IS NOT NULL AND ListPrice < OriginalListPrice)");
    }
    if (newListingDays !== null && newListingDays > 0) {
        whereClauses.push("ListingContractDate >= date('now', ?)");
        bindValues.push(`-${newListingDays} days`);
    }
    if (foreclosureOnly) {
        whereClauses.push("ForeclosureYN = 1");
    }
    if (openHouseOnly) {
        whereClauses.push("ListingKey IN (SELECT DISTINCT ListingKey FROM sneak_open_houses WHERE (OpenHouseDate IS NULL OR OpenHouseDate >= date('now')))");
    }
    if (zoning) {
        whereClauses.push("LOWER(Zoning) = LOWER(?)");
        bindValues.push(zoning);
    }

    if (q) {
        const lookup = buildListingTextFilter(q, {scope});
        whereClauses.push(lookup.clause);
        bindValues.push(...lookup.binds);
    }

    // 17. Spatial Filtering: Polygon Mode vs. Radius Mode vs. Viewport Bounding Box Mode
    const polygonParam = get('polygon');
    if (polygonParam) {
        let parsedGeo;
        try {
            parsedGeo = typeof polygonParam === 'object' ? polygonParam : JSON.parse(polygonParam);
        } catch (e) {
            return {
                valid: false,
                status: 400,
                error: 'InvalidSpatialFilter',
                message: 'Polygon search geometry is malformed JSON.'
            };
        }

        if (!parsedGeo || parsedGeo.type !== 'Polygon' || !Array.isArray(parsedGeo.coordinates) || parsedGeo.coordinates.length !== 1) {
            return {
                valid: false,
                status: 400,
                error: 'InvalidSpatialFilter',
                message: 'Polygon search geometry must be a valid GeoJSON Polygon with a single exterior ring.'
            };
        }

        const ring = parsedGeo.coordinates[0];
        if (!Array.isArray(ring) || ring.length < 3) {
            return {
                valid: false,
                status: 400,
                error: 'InvalidSpatialFilter',
                message: 'Polygon exterior ring must contain at least 3 vertices.'
            };
        }

        const first = ring[0];
        const last = ring[ring.length - 1];
        if (!Array.isArray(first) || !Array.isArray(last) || first.length < 2 || last.length < 2) {
            return {
                valid: false,
                status: 400,
                error: 'InvalidSpatialFilter',
                message: 'Polygon coordinates are malformed.'
            };
        }

        const isClosed = (first[0] === last[0] && first[1] === last[1]);
        const uniqueVertices = isClosed ? ring.slice(0, -1) : ring;

        if (uniqueVertices.length < 3) {
            return {
                valid: false,
                status: 400,
                error: 'InvalidSpatialFilter',
                message: 'Polygon must have at least 3 unique vertices.'
            };
        }

        if (uniqueVertices.length > 40) {
            return {
                valid: false,
                status: 400,
                error: 'InvalidSpatialFilter',
                message: 'Polygon vertex count exceeds the maximum limit of 40 vertices.'
            };
        }

        let latMin = 90, latMax = -90, lngMin = 180, lngMax = -180;
        const validatedRing = [];

        for (const pt of uniqueVertices) {
            if (!Array.isArray(pt) || pt.length < 2) {
                return {
                    valid: false,
                    status: 400,
                    error: 'InvalidSpatialFilter',
                    message: 'Polygon point must be [longitude, latitude].'
                };
            }
            const lng = Number(pt[0]);
            const lat = Number(pt[1]);

            if (isNaN(lng) || isNaN(lat) || !isFinite(lng) || !isFinite(lat) ||
                lat < -90 || lat > 90 || lng < -180 || lng > 180) {
                return {
                    valid: false,
                    status: 400,
                    error: 'InvalidSpatialFilter',
                    message: 'Polygon coordinates must be valid numbers with latitude in [-90, 90] and longitude in [-180, 180].'
                };
            }

            latMin = Math.min(latMin, lat);
            latMax = Math.max(latMax, lat);
            lngMin = Math.min(lngMin, lng);
            lngMax = Math.max(lngMax, lng);
            validatedRing.push([lng, lat]);
        }

        // Close ring for edge traversal
        validatedRing.push([validatedRing[0][0], validatedRing[0][1]]);

        // Bounding box prefilter
        whereClauses.push("Latitude IS NOT NULL AND Longitude IS NOT NULL");
        whereClauses.push("Latitude >= ? AND Latitude <= ? AND Longitude >= ? AND Longitude <= ?");
        bindValues.push(latMin, latMax, lngMin, lngMax);

        // Build exact Point-in-Polygon (Ray Casting) SQL expression
        const edgeClauses = [];
        for (let i = 0; i < validatedRing.length - 1; i++) {
            const p1 = validatedRing[i];
            const p2 = validatedRing[i + 1];
            const lng1 = p1[0], lat1 = p1[1];
            const lng2 = p2[0], lat2 = p2[1];

            if (lat1 === lat2) {
                // Horizontal edge: ray along latitude will not cross
                continue;
            }

            const edgeLatMin = Math.min(lat1, lat2);
            const edgeLatMax = Math.max(lat1, lat2);
            const slope = (lng2 - lng1) / (lat2 - lat1);

            edgeClauses.push(`CASE WHEN (Latitude >= ? AND Latitude < ? AND Longitude <= (? + (Latitude - ?) * ?)) THEN 1 ELSE 0 END`);
            bindValues.push(edgeLatMin, edgeLatMax, lng1, lat1, slope);
        }

        if (edgeClauses.length > 0) {
            whereClauses.push(`((${edgeClauses.join(' + ')}) % 2) = 1`);
        } else {
            return {
                valid: false,
                status: 400,
                error: 'InvalidSpatialFilter',
                message: 'Polygon is degenerate.'
            };
        }

    } else {
        // Radius Mode vs. Viewport Mode
        const hasAnyRadius = (
            has('centerLat') ||
            has('centerLng') ||
            has('radiusMiles')
        );

        if (hasAnyRadius) {
            const centerLat = parseFloat(get('centerLat'));
            const centerLng = parseFloat(get('centerLng'));
            const radiusMiles = parseFloat(get('radiusMiles'));

            const isValidRadius = (
                !isNaN(centerLat) && !isNaN(centerLng) && !isNaN(radiusMiles) &&
                centerLat >= -90 && centerLat <= 90 &&
                centerLng >= -180 && centerLng <= 180 &&
                radiusMiles > 0 && radiusMiles <= 50
            );

            if (!isValidRadius) {
                return {
                    valid: false,
                    status: 400,
                    error: 'InvalidSpatialFilter',
                    message: 'Radius search parameters are incomplete or invalid.'
                };
            }

            // Radius Mode: Compute geographic bounding box prefilter + parameterized equirectangular distance math
            const deltaLat = radiusMiles / 69.0;
            const cosLat = Math.cos(centerLat * Math.PI / 180.0);
            const cosFactor = 69.0 * cosLat;
            const deltaLng = cosLat !== 0 ? radiusMiles / Math.abs(cosFactor) : 180.0;

            const latMin = Math.max(-90, centerLat - deltaLat);
            const latMax = Math.min(90, centerLat + deltaLat);
            const lngMin = centerLng - deltaLng;
            const lngMax = centerLng + deltaLng;
            const radiusSq = radiusMiles * radiusMiles;

            whereClauses.push("Latitude IS NOT NULL AND Longitude IS NOT NULL");
            whereClauses.push("Latitude >= ? AND Latitude <= ?");
            bindValues.push(latMin, latMax);

            if (lngMin >= -180 && lngMax <= 180) {
                whereClauses.push("Longitude >= ? AND Longitude <= ?");
                bindValues.push(lngMin, lngMax);
            } else {
                // Normalize anti-meridian
                const normLngMin = ((lngMin + 180) % 360 + 360) % 360 - 180;
                const normLngMax = ((lngMax + 180) % 360 + 360) % 360 - 180;
                whereClauses.push("(Longitude >= ? OR Longitude <= ?)");
                bindValues.push(normLngMin, normLngMax);
            }

            // Exact distance constraint
            whereClauses.push("(((Latitude - ?) * 69.0) * ((Latitude - ?) * 69.0) + ((Longitude - ?) * ?) * ((Longitude - ?) * ?)) <= ?");
            bindValues.push(centerLat, centerLat, centerLng, cosFactor, centerLng, cosFactor, radiusSq);

        } else {
            // Viewport Bounding Box Mode (north, south, east, west)
            const north = parseFloat(get('north'));
            const south = parseFloat(get('south'));
            const east = parseFloat(get('east'));
            const west = parseFloat(get('west'));

            if (!isNaN(north) && !isNaN(south) && north >= -90 && north <= 90 && south >= -90 && south <= 90) {
                const minLat = Math.min(south, north);
                const maxLat = Math.max(south, north);
                whereClauses.push("Latitude IS NOT NULL AND Latitude >= ? AND Latitude <= ?");
                bindValues.push(minLat, maxLat);
            }

            if (!isNaN(east) && !isNaN(west) && east >= -180 && east <= 180 && west >= -180 && west <= 180) {
                if (west <= east) {
                    whereClauses.push("Longitude IS NOT NULL AND Longitude >= ? AND Longitude <= ?");
                    bindValues.push(west, east);
                } else {
                    // Anti-meridian boundary
                    whereClauses.push("Longitude IS NOT NULL AND (Longitude >= ? OR Longitude <= ?)");
                    bindValues.push(west, east);
                }
            }
        }
    }

    // Pinning configuration: pin own listings, specific agents, or specific listing keys
    const pinnedAgents = [];
    const pinnedListings = [];

    const pinOwn = get('pinOwn') === '1' || get('pinOwn') === 'true' || get('pinOwn') === true ||
                   get('pin_own') === '1' || get('pin_own') === 'true' || get('pin_own') === true;
    if (pinOwn) {
        const ownAgent = site?.default_agent_mls_id || (site?.scope_type === 'agent' ? site?.scope_value : null);
        if (ownAgent && !pinnedAgents.includes(String(ownAgent).trim())) {
            pinnedAgents.push(String(ownAgent).trim());
        }
    }

    const rawPinAgent = get('pinAgent') || get('pinAgents') || get('pin_agent') || get('pin_agents');
    if (rawPinAgent) {
        String(rawPinAgent).split(',').map(a => a.trim()).filter(Boolean).forEach(a => {
            if (!pinnedAgents.includes(a)) pinnedAgents.push(a);
        });
    }

    const rawPinListings = get('pinListings') || get('pinListing') || get('pinListingKeys') || get('pin_listings');
    if (rawPinListings) {
        String(rawPinListings).split(',').map(k => k.trim()).filter(Boolean).forEach(k => {
            if (!pinnedListings.includes(k)) pinnedListings.push(k);
        });
    }

    return {
        valid: true,
        whereSQL: `WHERE ${whereClauses.join(' AND ')}`,
        whereClauses,
        bindValues,
        pinnedAgents,
        pinnedListings
    };
}

/**
 * Builds parameterized SQL ORDER BY clause with pin precedence.
 * Pinned ListingKeys come first (priority 0), followed by pinned Agent MLS IDs (priority 1),
 * followed by standard sort order (priority 2).
 */
export function buildListingOrderClause(sort = 'newest', pinnedListings = [], pinnedAgents = []) {
    let baseOrderSQL = "ModificationTimestamp DESC, ListingContractDate DESC";
    if (sort === 'priceDesc') {
        baseOrderSQL = "ListPrice DESC, ListingContractDate DESC";
    } else if (sort === 'priceAsc') {
        baseOrderSQL = "ListPrice ASC, ListingContractDate DESC";
    } else if (sort === 'sqftDesc') {
        baseOrderSQL = "LivingArea DESC NULLS LAST, ListPrice DESC";
    } else if (sort === 'acresDesc') {
        baseOrderSQL = "LotSizeAcres DESC NULLS LAST, ListPrice DESC";
    } else if (sort === 'yearDesc') {
        baseOrderSQL = "YearBuilt DESC NULLS LAST, ListPrice DESC";
    } else if (sort === 'dateAsc') {
        baseOrderSQL = "ListingContractDate ASC";
    }

    const orderBinds = [];
    const whenClauses = [];

    if (Array.isArray(pinnedListings) && pinnedListings.length > 0) {
        const placeholders = pinnedListings.map(() => '?').join(',');
        whenClauses.push(`WHEN ListingKey IN (${placeholders}) THEN 0`);
        orderBinds.push(...pinnedListings);
    }

    if (Array.isArray(pinnedAgents) && pinnedAgents.length > 0) {
        const placeholders = pinnedAgents.map(() => '?').join(',');
        whenClauses.push(`WHEN ListAgentMlsId IN (${placeholders}) THEN 1`);
        orderBinds.push(...pinnedAgents);
    }

    let orderSQL = `ORDER BY ${baseOrderSQL}`;
    if (whenClauses.length > 0) {
        orderSQL = `ORDER BY CASE ${whenClauses.join(' ')} ELSE 2 END ASC, ${baseOrderSQL}`;
    }

    return {
        orderSQL,
        orderBinds
    };
}

/**
 * Converts saved search criteria state (from sneak_consumer_saved_searches)
 * into standard parameters map consumable by buildCommonListingFilters.
 */
export function buildSavedSearchListingParams(state) {
    const saved = typeof state === 'string' ? JSON.parse(state) : state;
    const s = saved?.search || saved || {};
    const params = new Map();

    if (s.propertyType) params.set('propertyType', s.propertyType);
    if (s.q) params.set('q', s.q);
    if (s.foreclosure) params.set('foreclosure', '1');
    if (s.minPrice !== null && s.minPrice !== undefined) params.set('minPrice', String(s.minPrice));
    if (s.maxPrice !== null && s.maxPrice !== undefined) params.set('maxPrice', String(s.maxPrice));
    if (s.beds !== null && s.beds !== undefined) params.set('beds', String(s.beds));
    if (s.baths !== null && s.baths !== undefined) params.set('baths', String(s.baths));

    if (Array.isArray(s.propertySubType) && s.propertySubType.length > 0) {
        params.set('propertySubType', s.propertySubType.join(','));
    } else if (typeof s.propertySubType === 'string' && s.propertySubType.trim()) {
        params.set('propertySubType', s.propertySubType.trim());
    }

    if (s.drawerState && typeof s.drawerState === 'object') {
        const ds = s.drawerState;
        if (Array.isArray(ds.subtypes) && ds.subtypes.length > 0) {
            params.set('propertySubType', ds.subtypes.join(','));
        }
        if (ds.minSqft) params.set('minSqft', String(ds.minSqft));
        if (ds.maxSqft) params.set('maxSqft', String(ds.maxSqft));
        if (ds.minAcres) params.set('minAcres', String(ds.minAcres));
        if (ds.maxAcres) params.set('maxAcres', String(ds.maxAcres));
        if (ds.minYear) params.set('minYear', String(ds.minYear));
        if (ds.maxYear) params.set('maxYear', String(ds.maxYear));
        if (ds.county) params.set('county', ds.county);
        if (ds.zip) params.set('postalCode', ds.zip);
        if (ds.subdivision) params.set('subdivision', ds.subdivision);
        if (Array.isArray(ds.cities) && ds.cities.length > 0) params.set('city', ds.cities.join(','));
        if (ds.waterfront) params.set('waterfront', '1');
        if (ds.pool) params.set('pool', '1');
        if (ds.garage) params.set('garage', String(ds.garage));
        if (ds.newConstruction) params.set('newConstruction', '1');
        if (ds.openHouse) params.set('openHouse', '1');
        if (ds.priceReduced) params.set('priceReduced', '1');
        if (ds.newListing) params.set('newListingDays', '7');
    }

    if (s.spatialState && typeof s.spatialState === 'object') {
        const sp = s.spatialState;
        if (sp.mode === 'radius' && sp.centerLat && sp.centerLng) {
            params.set('centerLat', String(sp.centerLat));
            params.set('centerLng', String(sp.centerLng));
            params.set('radiusMiles', String(sp.radiusMiles || 5));
        } else if (sp.mode === 'polygon' && sp.polygon) {
            params.set('polygon', typeof sp.polygon === 'string' ? sp.polygon : JSON.stringify(sp.polygon));
        } else if (sp.mode === 'viewport' && sp.viewportBounds) {
            const vb = sp.viewportBounds;
            if (vb.north !== undefined) params.set('north', String(vb.north));
            if (vb.south !== undefined) params.set('south', String(vb.south));
            if (vb.east !== undefined) params.set('east', String(vb.east));
            if (vb.west !== undefined) params.set('west', String(vb.west));
        }
    }

    return params;
}

/**
 * Builds the complete WHERE SQL clause and bindings for matching listings
 * against a saved search, with strict tenant isolation.
 */
export function buildSavedSearchWhereQuery(site, stateJson) {
    const params = buildSavedSearchListingParams(stateJson);
    return buildCommonListingFilters(params, site);
}
