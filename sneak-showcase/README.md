# CCOR IDX showcase

The public example at `https://sneak-idx-showcase.bonitaspringsrealtors.workers.dev/` uses the same IDX browser widgets, property page renderer, template renderers, and listing search code as the platform. The walkthrough lives at `/product`.

The Worker binds only the dedicated `sneak-idx-showcase` database. The seed uses fictional listings, agents, and brokerage details. The demo accepts contact and property inquiry form submissions for practice without persisting or delivering them. Buyer accounts and email alerts are disabled on the public demo. The website assistant uses the platform UI, listing search, and seeded answers without a model binding. The scheduled job advances only the two fictional open-house records each week.

## Publish changes

Run these commands from the Community Website repository. Use Wrangler with access to the showcase Worker.

```sh
sh sneak-showcase/prepare.sh
wrangler deploy --config wrangler.sneak-showcase.toml
```

Only a newly provisioned showcase database needs the repository migrations and the demo seed.

```sh
wrangler d1 migrations apply sneak-idx-showcase --remote --config wrangler.sneak-showcase.toml
wrangler d1 execute sneak-idx-showcase --remote --file sneak-showcase/seed.sql --config wrangler.sneak-showcase.toml
```

Set a separate `SNEAK_SIGNING_SECRET` on each new showcase Worker. The seed and example asset URLs use the current showcase hostname. Update the hostname in the seed when creating a showcase under a different domain.

## Refresh the portal screenshots

The five screenshots are captured from the repository’s actual member and admin renderers. The script intercepts requests with fictional fixtures and never signs into a real account. It requires Node 22, Playwright with Chromium, and Python with Pillow. After running it, rebuild the showcase assets and deploy.

```sh
node sneak-showcase/screenshots.mjs
```

## Illustrative photography

- Coast photograph by [Alex Perez on Unsplash](https://unsplash.com/photos/V6DNClpZ6LM).
- Property images are illustrative stock photographs from [Unsplash](https://unsplash.com/license). The source image identifiers are `1600596542815-ffad4c1539a9`, `1600585154340-be6161a56a0c`, `1580587771525-78b9dba3b914`, and `1512917774080-9991f1c4c750`. The photographs do not depict the fictional property addresses.
