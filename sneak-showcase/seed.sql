-- Apply only to sneak-idx-showcase. All records below are fictional.
INSERT OR IGNORE INTO sneak_accounts (id,member_id,account_name,agent_mls_id,office_mls_id,status,plan)
VALUES ('showcase-account','SHOWCASE','Sable & Tide Realty','SHOWCASE-AGENT','SHOWCASE-OFFICE','active','pro');
INSERT OR IGNORE INTO sneak_sites (id,account_id,site_key,site_name,status,scope_type)
VALUES ('showcase-site','showcase-account','sable-tide-demo','Sable & Tide Realty Demo','active','market');
INSERT OR IGNORE INTO sneak_domains (id,site_id,domain,verified,status)
VALUES ('showcase-domain','showcase-site','sneak-idx-showcase.bonitaspringsrealtors.workers.dev',1,'active');
INSERT OR IGNORE INTO sneak_branding (site_id,display_name,brokerage,primary_color,secondary_color,website_url,config_json)
VALUES ('showcase-site','Avery Lane','Sable & Tide Realty','#153d37','#a24633',
'https://sneak-idx-showcase.bonitaspringsrealtors.workers.dev',
'{"disclaimerOrg":"Fictional property data for product demonstration","showPoweredBy":true}');
INSERT OR IGNORE INTO sneak_widget_configs (id,site_id,widget_type,enabled,config_json)
VALUES ('showcase-search','showcase-site','search',1,'{}'),
('showcase-grid','showcase-site','listing_grid',1,'{}'),
('showcase-open','showcase-site','open_houses',1,'{}');

WITH demo(key,address,city,zip,price,beds,baths,sqft,lat,lng,photo,remarks,agent,subdivision) AS (
    VALUES
    ('SC101','18 Juniper Quay','Bonita Springs','34134',1285000,4,3,2860,26.3462,-81.8184,'juniper','A bright great room opens to a covered lanai. The island kitchen, split-bedroom layout and outdoor dining area make it easy to host.',1,'Juniper Quay'),
    ('SC102','24 Sandpiper Reach','Naples','34108',945000,3,2,2075,26.2544,-81.8071,'sandpiper','An open dining area and shaded terrace overlook garden landscaping. A first-floor primary suite offers easy access to the main living space.',1,'Sandpiper Reach'),
    ('SC103','35 Indigo Wren Lane','Estero','33928',675000,3,2,1835,26.4291,-81.8070,'indigo','Single-level home with a screened patio, updated kitchen, and flexible third bedroom that can double as a home office.',1,'Indigo Grove'),
    ('SC104','72 Copper Palm Court','Bonita Springs','34135',610000,3,2,1720,26.3520,-81.7677,'copper','An airy family room, wide front porch and two-car garage offer useful space inside and out.',0,'Copper Palm'),
    ('SC105','90 Alder Bay Way','Naples','34110',795000,3,2,1950,26.2806,-81.7941,'copper','Sample three-bedroom residence with a shaded outdoor sitting area and room for a home office.',0,'Alder Bay')
)
INSERT OR IGNORE INTO sneak_listings
(ListingKey,ListingId,UnparsedAddress,City,StateOrProvince,PostalCode,CountyOrParish,ListPrice,BedroomsTotal,
 BathroomsTotalInteger,BathroomsFull,LivingArea,Latitude,Longitude,PrimaryPhoto,PublicRemarks,ListAgentMlsId,ListAgentFullName,
 ListOfficeMlsId,ListOfficeName,SubdivisionName,StandardStatus,PropertyType,PropertySubType,YearBuilt,LotSizeAcres,
 ListingContractDate,ModificationTimestamp,StatusChangeTimestamp,OriginatingSystemName)
SELECT key,key,address,city,'FL',zip,'Demo',price,beds,baths,baths,sqft,lat,lng,
 'https://sneak-idx-showcase.bonitaspringsrealtors.workers.dev/showcase/' || photo || '.webp',
 remarks,CASE agent WHEN 1 THEN 'SHOWCASE-AGENT' ELSE 'SHOWCASE-PARTNER' END,
 CASE agent WHEN 1 THEN 'Avery Lane' ELSE 'Morgan Vale' END,
 'SHOWCASE-OFFICE','Sable & Tide Realty (demo)',subdivision,'Active','Residential','Single Family Residence',2022,0.24,
 date('now','-3 days'), datetime('now'), datetime('now'),'Showcase sample data' FROM demo;

INSERT OR IGNORE INTO sneak_open_houses (id,OpenHouseKey,ListingKey,OpenHouseStartTime,OpenHouseEndTime,OpenHouseDate,OpenHouseRemarks)
VALUES ('showcase-open-1','SCOPEN1','SC101',date('now','weekday 6') || 'T17:00:00Z',date('now','weekday 6') || 'T20:00:00Z',date('now','weekday 6'),'Sample open house'),
('showcase-open-2','SCOPEN2','SC103',date('now','weekday 0') || 'T17:00:00Z',date('now','weekday 0') || 'T20:00:00Z',date('now','weekday 0'),'Sample open house');

INSERT OR IGNORE INTO sneak_listing_pages (id,site_id,listing_key,slug,published)
VALUES ('showcase-property','showcase-site','SC101','18-juniper-quay',1);

UPDATE sneak_listings SET InternetEntireListingDisplayYN=1, InternetAddressDisplayYN=1
WHERE ListingKey IN ('SC101','SC102','SC103','SC104','SC105');

INSERT OR IGNORE INTO sneak_account_entitlements (account_id,source,status,plan)
VALUES ('showcase-account','manual','active','pro');
INSERT OR IGNORE INTO sneak_assistant_sites (site_id,source_url,active_generation)
VALUES ('showcase-site','https://sneak-idx-showcase.bonitaspringsrealtors.workers.dev','showcase');
INSERT OR IGNORE INTO sneak_assistant_pages (site_id,generation,url,title,body)
VALUES ('showcase-site','showcase','https://sneak-idx-showcase.bonitaspringsrealtors.workers.dev/contact','Contact Avery',
'To contact Avery, open the demo inquiry form for property questions and showing requests. The demo simulates an inquiry without delivering a message.'),
('showcase-site','showcase','https://sneak-idx-showcase.bonitaspringsrealtors.workers.dev/about-avery','Meet Avery Lane',
'Avery Lane is the fictional Southwest Florida agent at Sable & Tide Realty. The sample site shows homes in Bonita Springs, Naples and Estero.');
