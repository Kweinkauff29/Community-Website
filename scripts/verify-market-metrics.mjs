#!/usr/bin/env node
/**
 * Checks market-history/metrics.js against the reconciliation results (offline; no Bridge calls).
 * Usage: node scripts/verify-market-metrics.mjs <recon_cache.json> <recon_cache3.json> <recon_ours4.json>
 */
import { readFileSync } from 'node:fs';
import { isHistoryRecord, toHistoryRow } from '../market-history/history.js';
import { computePeriod, monthRange } from '../market-history/metrics.js';

const [c1, c3, oursPath] = process.argv.slice(2);
if (!oursPath) { console.error('usage: verify-market-metrics.mjs <recon_cache.json> <recon_cache3.json> <recon_ours4.json>'); process.exit(2); }
const rows = new Map();
for (const p of [c1, c3]) {
    for (const list of Object.values(JSON.parse(readFileSync(p, 'utf8')))) {
        for (const r of list) if (isHistoryRecord(r)) rows.set(r.ListingKey, toHistoryRow(r));
    }
}
const ours = JSON.parse(readFileSync(oursPath, 'utf8'));
const MAP = {
    SoldPrice: 'median_sold_price', UnitsSold: 'units_sold', SoldPPSF: 'median_sold_ppsf', PAR: 'avg_sale_to_list',
    POR: 'avg_sale_to_orig', PercAboveList: 'pct_above_list', PercCash: 'pct_cash', SoldVolume: 'sold_volume',
    DTC: 'median_days_to_contract', DaysEscrow: 'median_days_escrow', LTCD: 'median_list_to_close',
    SoldLivingArea: 'median_sold_sqft', OriginalPrice: 'median_orig_price', NewListings: 'new_listings',
    Distressed: 'pct_distressed', DOM: 'median_dom_contracts', NewContracts: 'new_contracts', Unsold: 'unsold',
    ActiveInventory: 'active_inventory', PendingInv: 'pending_inventory', MSI: 'months_supply', AbsRate: 'absorption_rate',
};
let worst = 0;
for (const period of Object.keys(ours)) {
    const [a, b] = monthRange(period);
    const m = computePeriod([...rows.values()], a, b);
    const all = m.get('all|all|all');
    for (const [k, col] of Object.entries(MAP)) {
        const want = ours[period][k], got = all[col];
        const diff = want ? Math.abs(got - want) / Math.abs(want) : Math.abs(got);
        worst = Math.max(worst, diff);
        if (diff > 1e-9) console.log(`${period} ${k.padEnd(16)} recon ${want}  js ${got}  (${(diff * 100).toFixed(2)}%)`);
    }
    for (const cty of ['Lee', 'Collier']) {
        const v = m.get(`county:${cty}|all|all`).median_sold_price;
        if (v !== ours[period][cty]) console.log(`${period} median ${cty}: recon ${ours[period][cty]} js ${v}`);
    }
    console.log(`${period}: ${m.size} segments`);
}
console.log(`worst relative difference ${(worst * 100).toFixed(3)}%`);
