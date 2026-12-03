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

Host: `sneak-idx-sync` (see `sneak-sync/market-history-sync.js`). Its 15-minute pull requests the history fields too and
writes every changed record here; the 7:23 cron flags removed listings, then runs the snapshot and aggregates.
A failed history write never fails the listing sync: the window is recorded and re-pulled that night.
Off until the `HISTORY` D1 binding is added (steps in `wrangler.sneak-sync.production.toml`).
Tests: `node --test test/market-history.test.mjs` (needs the `sqlite3` CLI).
