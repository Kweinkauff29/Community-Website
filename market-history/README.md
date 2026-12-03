# market-history

Sale history, daily inventory and dashboard metrics for Market Insights (the Domus replacement).
One Bridge client writes it; pages, embeds and Coco only read it.

| File | What it does |
|---|---|
| `migrations/0001_market_history.sql` | D1 schema: `listing`, `status_event` (filled by a trigger), `inventory_daily`, `agg_period`, `sync_state`, `api_usage` |
| `history.js` | Bridge record → `listing` row; extra `$select` fields the sync must request; upsert SQL |
| `metrics.js` | Metric rules from the Domus reconciliation, per segment `area\|type\|band` |
| `jobs.js` | `writeHistoryPage` (each changed-records page), `markRemoved` (nightly), `runNightly` (snapshot + month and week aggregates), `takeApiCall` (daily call cap) |

Scripts:

- `scripts/backfill-market-history.mjs`: one-time load since 2017 (about 245 Bridge calls), writes SQL files for `wrangler d1 execute`.
- `scripts/verify-market-metrics.mjs`: checks `metrics.js` against the reconciliation results.

Not wired into a Worker yet: the sync host (sneak-idx-sync or listingsworker) still has to be chosen.
Tests: `node --test test/market-history.test.mjs` (needs the `sqlite3` CLI).
