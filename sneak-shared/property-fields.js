// Only public marketing fields explicitly listed here can enter the standalone page cache.
export const propertyFields = {
    'Interior & equipment': {
        InteriorFeatures:'Interior features', Appliances:'Appliances', Flooring:'Flooring',
        Heating:'Heating', Cooling:'Cooling', LaundryFeatures:'Laundry', WindowFeatures:'Windows',
        Furnished:'Furnished', FireplaceFeatures:'Fireplace', RoomsTotal:'Rooms',
        BathroomsFull:'Full baths', BathroomsHalf:'Half baths'
    },
    'Exterior & construction': {
        ArchitecturalStyle:'Architectural style', ConstructionMaterials:'Construction',
        Roof:'Roof', ExteriorFeatures:'Exterior features', PatioAndPorchFeatures:'Patio and porch',
        ParkingFeatures:'Parking', GarageSpaces:'Garage spaces', PoolFeatures:'Pool features',
        SpaFeatures:'Spa', WaterfrontFeatures:'Waterfront features', View:'View',
        LotFeatures:'Lot features', LotSizeSquareFeet:'Lot size (sq ft)', StoriesTotal:'Stories',
        DirectionFaces:'Exposure', NewConstructionYN:'New construction'
    },
    'Community & schools': {
        AssociationAmenities:'Community amenities', CommunityFeatures:'Community features',
        AssociationFee:'Association fee', AssociationFeeFrequency:'Fee frequency',
        AssociationFee2:'Additional association fee', AssociationFee2Frequency:'Additional fee frequency',
        PetRestrictions:'Pet restrictions', PetsAllowed:'Pets allowed', SeniorCommunityYN:'Senior community',
        ElementarySchool:'Elementary school', MiddleOrJuniorSchool:'Middle school', HighSchool:'High school'
    },
    'Utilities & taxes': {
        Utilities:'Utilities', WaterSource:'Water source', Sewer:'Sewer',
        TaxAnnualAmount:'Annual property tax', TaxYear:'Tax year', Ownership:'Ownership', Zoning:'Zoning'
    }
};

export function marketingValue(value) {
    if (typeof value === 'string') return value.trim().slice(0,600);
    if (typeof value === 'boolean' || Number.isFinite(value)) return value;
    if (Array.isArray(value)) return value.filter(item=>typeof item === 'string').slice(0,40).join(', ').slice(0,600);
    return null;
}

export function publicHttps(value) {
    if (typeof value !== 'string') return '';
    try {
        const url = new URL(value);
        return url.protocol === 'https:' && !url.username && !url.password ? url.href : '';
    } catch {
        return '';
    }
}

export async function readPublicPropertyDetails(db, listingKey) {
    try {
        const row = await db.prepare(`SELECT details_json FROM sneak_listing_public_details
            WHERE listing_key=? AND refreshed_at>=datetime('now','-2 days')`).bind(listingKey).first();
        return row ? JSON.parse(row.details_json) || {} : {};
    } catch {
        return {};
    }
}

export function publicPropertySections(details, listing) {
    return Object.entries(propertyFields).map(([title, fields])=>({
        title,
        facts:Object.entries(fields).flatMap(([key,label])=>{
            const value = marketingValue(details[key] ?? listing[key]);
            if (value === '' || value == null || (value === 0 && ['GarageSpaces','NewConstructionYN'].includes(key))) return [];
            if (typeof value === 'boolean' || key.endsWith('YN') && (value === 0 || value === 1)) {
                return [{label,value:value ? 'Yes' : 'No',kind:'text'}];
            }
            const kind = /^(TaxAnnualAmount|AssociationFee2?)$/.test(key) && typeof value === 'number' ? 'currency' : 'text';
            return [{label,value,kind}];
        })
    })).filter(section=>section.facts.length);
}
