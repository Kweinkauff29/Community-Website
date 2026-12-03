#!/usr/bin/env node
/**
 * Builds agg_period rows for past months (and recent weeks) from a local SQLite copy of `listing`
 * (the --sqlite output of backfill-market-history.mjs) and writes them as SQL for `wrangler d1 execute --file`.
 * No Bridge calls. Past-month inventory is reconstructed from list, contract and off-market dates.
 *
 *   node scripts/build-market-aggregates.mjs --sqlite backfill-out/history.db --out backfill-out/agg.sql [--from 2018-01] [--weeks 104]
 */
import { execFileSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { sqlLiteral } from '../market-history/history.js';
import { computePeriod, monthRange, weekRange, PERIOD_ROWS_SQL } from '../market-history/metrics.js';
import { AGG_COLUMNS, weeklySegments } from '../market-history/jobs.js';

const args = Object.fromEntries(process.argv.slice(2).reduce((acc, a, i, all) => {
    if (a.startsWith('--')) acc.push([a.slice(2), all[i + 1] && !all[i + 1].startsWith('--') ? all[i + 1] : true]);
    return acc;
}, []));
if (!args.sqlite || !args.out) {
    console.error('usage: build-market-aggregates.mjs --sqlite <file> --out <file.sql> [--from 2018-01] [--weeks 104]');
    process.exit(2);
}
const FROM = args.from || '2018-01';
const WEEKS = Number(args.weeks ?? 104);
const today = new Date().toISOString().slice(0, 10);

function rowsFor(a, b) {
    const params = [a, b, a, b, a, b, a, b, b, b];
    let i = 0;
    const sql = PERIOD_ROWS_SQL.replace(/\?/g, () => sqlLiteral(params[i++]));
    const out = execFileSync('sqlite3', ['-json', args.sqlite, sql], { maxBuffer: 1 << 30 }).toString().trim();
    return out ? JSON.parse(out) : [];
}

const now = new Date().toISOString();
const lines = [];
function emit(grain, period, metrics) {
    lines.push(`DELETE FROM agg_period WHERE grain = '${grain}' AND period = '${period}';`);
    const rows = [...metrics].map(([seg, m]) => `(${[grain, period, seg, ...AGG_COLUMNS.map(c => m[c] ?? null), now].map(sqlLiteral).join(', ')})`);
    for (let i = 0; i < rows.length; i += 200) {
        lines.push(`INSERT INTO agg_period (grain, period, seg, ${AGG_COLUMNS.join(', ')}, computed_at) VALUES\n${rows.slice(i, i + 200).join(',\n')};`);
    }
}

for (let [y, m] = FROM.split('-').map(Number); `${y}-${String(m).padStart(2, '0')}` <= today.slice(0, 7); m === 12 ? (y++, m = 1) : m++) {
    const period = `${y}-${String(m).padStart(2, '0')}`;
    const [a, b] = monthRange(period);
    const metrics = computePeriod(rowsFor(a, b), a, b);
    emit('month', period, metrics);
    const all = metrics.get('all|all|all') || {};
    console.log(period, 'sold', all.units_sold, 'active', all.active_inventory, 'segments', metrics.size);
}
for (let w = WEEKS - 1; w >= 0; w--) {
    const [a, b] = weekRange(new Date(Date.now() - w * 7 * 86400000).toISOString().slice(0, 10));
    emit('week', a, weeklySegments(computePeriod(rowsFor(a, b), a, b)));
}
writeFileSync(args.out, lines.join('\n') + '\n');
console.log(`${lines.length} statements -> ${args.out}`);
