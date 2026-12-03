#!/usr/bin/env bash
# Renders every *.mmd in this directory to an SVG next to it.
# The design doc already links to these SVGs below each mermaid block.
# Requires Node.js; mermaid-cli downloads its own headless Chromium on first run.
set -euo pipefail
cd "$(dirname "$0")"
for f in *.mmd; do
  echo "rendering $f"
  npx -y @mermaid-js/mermaid-cli@11 -i "$f" -o "${f%.mmd}.svg" -b white
done
