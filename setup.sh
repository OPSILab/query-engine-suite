#!/usr/bin/env sh
# Query Engine Suite - setup wizard / configurazione guidata.
# Opens the wizard in the browser (only on this computer, http://127.0.0.1:4999). Needs Node 18 or later.
cd "$(dirname "$0")" || exit 1
if ! command -v node >/dev/null 2>&1; then
  echo ""
  echo "  Node.js is needed (version 18 or later): https://nodejs.org"
  echo "  Serve Node.js (versione 18 o successiva): https://nodejs.org"
  echo ""
  exit 1
fi
exec node setup/server.js "$@"
