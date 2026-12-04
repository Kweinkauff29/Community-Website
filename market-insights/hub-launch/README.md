# Member Hub → Market Insights sign-in

Market Insights is members only. Members open it from the CCOR Member Hub. The hub already verified
them through Matrix SSO or email sign-in plus GrowthZone. Then the hub sends them over with a signed,
60-second, single-use token. Market Insights checks the token and starts its own 7-day session. The hub's
session cookie never leaves the hub.

Who gets in:

- `member_type` is `realtor`, `broker` or `staff`
- `membership_status` is `active`
- `is_active = 1`

Affiliates and lapsed members see a "members only" page.

## Hub changes (ccor-member-hub, `member-hub/`)

1. Copy `market-insights-launch.js` into `member-hub/src/`.
2. In `src/index.js`, add the import:

   ```js
   import { handleMarketInsightsLaunch } from './market-insights-launch.js';
   ```

3. In `handleApi`, add this route before the final `return json({ error: 'Not found.' }, 404);`:

   ```js
   if (path === '/api/tools/market-insights/launch' && method === 'GET') {
     return handleMarketInsightsLaunch(request, env, url, getSessionUser);
   }
   ```

4. In `wrangler.toml` `[vars]`, add:

   ```toml
   MARKET_INSIGHTS_URL = "https://market-insights.bonitaspringsrealtors.workers.dev"
   ```

5. Set the shared secret on both workers. Use the same random value, 48 or more characters:

   ```sh
   wrangler secret put MARKET_INSIGHTS_LAUNCH_SECRET   # in member-hub
   wrangler secret put HUB_LAUNCH_SECRET -c wrangler.market-insights.production.toml   # in Community-Website
   ```

6. In `src/matrix-external-tool-catalog.js`, point the Market Insights tile at
   `/api/tools/market-insights/launch` instead of the Domus dashboard.

## Market Insights side (already in this branch)

- `/auth/launch?t=…&next=…` checks the token, records a profile and sets the `mi_session` cookie
  (HttpOnly, Secure, SameSite=Lax).
- `/signin` is the public page. Its button goes to the hub launch route.
- Members only: `/`, `/flyers`, `/branding`, `/api/market/*`, `/api/me*`.
- Public: `/embed` (numbers rendered on the server), `/asset/<random id>`, `/health`.
