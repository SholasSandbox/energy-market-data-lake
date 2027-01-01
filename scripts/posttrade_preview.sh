#!/usr/bin/env bash
# Isolate tsc incremental files, local datasets and PPA assets from deployment.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d "${TMPDIR:-/tmp}/energy-demo.XXXXXXXX")
echo "Demo workspace $work"
ppa="${PPA_ROOT:-$PWD/../gb-solar-ppa-demo}"
mkdir "$work/ui"
cp -R dashboard-ui/{index.html,src,public,tsconfig*.json,vite.config.ts,package.json} "$work/ui/"
ln -s "$PWD/dashboard-ui/node_modules" "$work/ui/node_modules"
out="$work/ui/public/posttrade"
mkdir "$out"
"${PYTHON:-python3}" -m energy_market.posttrade.demo "$work/lake"
cp "$work/lake/"{manifest,curated}.json "$out/"
PYTHONPATH="$ppa" "$ppa/.venv/bin/python" scripts/posttrade_ppa.py "$out/ppa.json"
cp "$ppa/visualizations/ppa_comparison.html" "$out/comparison.html"
cd "$work/ui"
VITE_POSTTRADE=1 npm run build
if [[ ${1:-} != --build-only ]]; then
  exec python3 -m http.server "${PORT:-4173}" --bind 127.0.0.1 --directory dist
fi
