#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
rm -rf .wrangler/showcase-assets
mkdir -p .wrangler/showcase-assets
cp -R sneak-idx/search sneak-idx/quick-search sneak-idx/capture .wrangler/showcase-assets/
cp sneak-idx/embed.js sneak-idx/detail-hydration.js .wrangler/showcase-assets/
cp -R sneak-assistant/assets/. .wrangler/showcase-assets/
cp -R sneak-showcase/public/. .wrangler/showcase-assets/
