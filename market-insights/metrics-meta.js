/**
 * market-insights/metrics-meta.js
 *
 * What each agg_period column means, how it is shown, and how it is calculated.
 * The "how" text is shown to members next to every number (Domus never said how its numbers were made).
 */

export const METRICS = {
    median_sold_price: { label: 'Median sale price', format: 'usd', good: 'up', group: 'Sales',
        how: 'Middle closing price of residential sales that closed in the period.' },
    units_sold: { label: 'Homes sold', format: 'int', good: 'up', group: 'Sales',
        how: 'Residential sales (not leases) with a closing date in the period.' },
    sold_volume: { label: 'Sales volume', format: 'usd', good: 'up', group: 'Sales',
        how: 'Total of all closing prices in the period.' },
    median_sold_ppsf: { label: 'Median price per sq ft', format: 'usd2', good: 'up', group: 'Sales',
        how: 'Middle of closing price divided by living area, for sales with a living area.' },
    avg_sale_to_list: { label: 'Sale-to-list price', format: 'pct1', good: 'up', group: 'Sales',
        how: 'Average of closing price divided by final list price. Ratios under 50% or over 150% are left out as typos.' },
    avg_sale_to_orig: { label: 'Sale-to-original-list price', format: 'pct1', good: 'up', group: 'Sales',
        how: 'Average of closing price divided by original list price (same typo filter).' },
    pct_above_list: { label: 'Sold above original list', format: 'pct1', good: 'up', group: 'Sales',
        how: 'Share of sales that closed above their original list price.' },
    pct_cash: { label: 'Cash sales', format: 'pct1', good: null, group: 'Sales',
        how: 'Share of sales the MLS records as cash (financing type "Cash").' },
    median_sold_sqft: { label: 'Median size sold', format: 'sqft', good: null, group: 'Sales',
        how: 'Middle living area of homes sold.' },
    median_days_to_contract: { label: 'Days to contract', format: 'days', good: 'down', group: 'Timing',
        how: 'For homes sold in the period: middle number of days from listing to going under contract.' },
    median_days_escrow: { label: 'Days in escrow', format: 'days', good: 'down', group: 'Timing',
        how: 'For homes sold in the period: middle number of days from contract to closing.' },
    median_list_to_close: { label: 'Days list to close', format: 'days', good: 'down', group: 'Timing',
        how: 'For homes sold in the period: middle number of days from listing to closing.' },
    median_dom_contracts: { label: 'Days on market (new contracts)', format: 'days', good: 'down', group: 'Timing',
        how: 'For homes that went under contract in the period: middle number of days from listing to contract.' },
    new_listings: { label: 'New listings', format: 'int', good: null, group: 'Supply',
        how: 'Residential listings whose listing date falls in the period.' },
    median_orig_price: { label: 'Median new-listing price', format: 'usd', good: null, group: 'Supply',
        how: 'Middle original list price of new listings.' },
    pct_distressed: { label: 'Distressed new listings', format: 'pct1', good: 'down', group: 'Supply',
        how: 'Share of new listings marked short sale, bank-owned or another special condition.' },
    new_contracts: { label: 'New contracts', format: 'int', good: 'up', group: 'Demand',
        how: 'Listings that went under contract in the period (first contract, contingent or pending date).' },
    unsold: { label: 'Expired or withdrawn', format: 'int', good: 'down', group: 'Supply',
        how: 'Listings taken off the market unsold in the period: expired, terminated, withdrawn or canceled.' },
    active_inventory: { label: 'Active listings', format: 'int', good: null, group: 'Supply',
        how: 'Listings on the market and not under contract at the end of the period.' },
    pending_inventory: { label: 'Under contract', format: 'int', good: null, group: 'Demand',
        how: 'Listings under contract but not closed at the end of the period. Rebuilt from dates for past periods.' },
    months_supply: { label: 'Months of supply', format: 'dec1', good: null, group: 'Supply',
        how: 'Active listings at the end of the period divided by homes sold in the period. Under 6 is usually read as a seller\'s market.' },
    absorption_rate: { label: 'Absorption rate', format: 'pct1', good: 'up', group: 'Demand',
        how: 'Homes sold in the period as a share of active listings at its end.' },
};

export const METRIC_KEYS = Object.keys(METRICS);

export const TYPES = {
    all: 'All residential', sf: 'Single family', condo: 'Condo', villa: 'Villa',
    townhouse: 'Townhouse', manufactured: 'Manufactured', other: 'Other',
};

export const BANDS = {
    all: 'All prices', 'under-300k': 'Under $300K', '300k-500k': '$300K–$500K',
    '500k-1m': '$500K–$1M', '1m-2m': '$1M–$2M', '2m-plus': '$2M+',
};

export const SOURCE_NOTE = 'Source: Southwest Florida MLS data via the Coconut Coast Organization of REALTORS®. Residential sales in Lee, Collier and Hendry counties; leases excluded. Deemed reliable but not guaranteed.';

/**
 * Metrics only the explorer engine (query.js) computes; they are not columns of agg_period.
 * The explorer shows METRICS and these together (ALL_METRICS).
 */
export const EXTRA_METRICS = {
    median_sold_ppacre: { label: 'Median price per acre', format: 'usd', good: null, group: 'Sales',
        how: 'Middle of closing price divided by lot size in acres, for sales with a lot size.' },
    avg_pct_from_list: { label: '% from list price received', format: 'pct1', good: 'up', group: 'Sales',
        how: 'Average of (closing price − final list price) ÷ closing price. Negative means homes sold under list. Same typo filter as sale-to-list.' },
    avg_pct_from_orig: { label: '% from original price received', format: 'pct1', good: 'up', group: 'Sales',
        how: 'Average of (closing price − original list price) ÷ original list price. Negative means homes sold under their first asking price.' },
    replenishment_rate: { label: 'Replenishment rate', format: 'pct1', good: null, group: 'Supply',
        how: 'New listings ÷ (new contracts + listings taken off unsold). Over 100% means listings are coming on faster than they leave, so inventory is building.' },
    mortgage_rate: { label: '30-year mortgage rate', format: 'pct2raw', good: 'down', group: 'Affordability',
        how: 'Freddie Mac 30-year fixed rate (FRED series MORTGAGE30US), averaged over the weeks in the period.' },
    est_piti: { label: 'Est. monthly payment (PITI)', format: 'usd', good: 'down', group: 'Affordability',
        how: 'Payment on the median sale price: 20% down, 30-year fixed at the period\'s average rate, plus property tax at 1.5% and insurance at 1.0% of price per year. These are estimates; actual taxes and insurance vary widely.' },
    hai: { label: 'Housing affordability index', format: 'dec0', good: 'up', group: 'Affordability',
        how: 'NAR method: HUD median family income ÷ income needed to buy the median-priced home (principal and interest at 25% of income, 20% down) × 100. Over 100 means a median-income family can afford the median home. Uses each county\'s own HUD income when one county is selected or the chart is broken out by county; otherwise Lee County\'s.' },
};

export const ALL_METRICS = { ...METRICS, ...EXTRA_METRICS };
