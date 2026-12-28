#!/bin/bash
# Double-click this file (or run it) to start the Trade Replicator Hub.
# Close the window, or press Ctrl+C, to stop it.
# This script lives in scripts/, so the project root is one level up.
cd "$(dirname "$0")/.." || exit 1

# The Python environment deliberately lives OUTSIDE the project: in a synced
# folder (iCloud, OneDrive, Dropbox) files get evicted, and pip and python then
# hang for minutes while thousands of small files download again.
VENV="${HUB_VENV:-$HOME/.venvs/trade-replicator}"

if [ ! -x "$VENV/bin/python" ]; then
  echo "Creating the Python environment in $VENV …"
  python3 -m venv "$VENV" || { echo "Could not create $VENV — is Python 3 installed?"; read -r; exit 1; }
fi

source "$VENV/bin/activate"

# Only touch pip when something is actually missing — it is slow, and on a
# healthy environment there is nothing to do.
if ! python -c "import flask, yaml, requests, dotenv" 2>/dev/null; then
  echo "Installing dependencies …"
  python -m pip install -q --disable-pip-version-check -r requirements.txt \
    || { echo "Dependency install failed."; read -r; exit 1; }
fi

PORT=$(grep -E '^HUB_PORT=' .env 2>/dev/null | cut -d= -f2 | tr -d '[:space:]')
PORT=${PORT:-5001}
( sleep 2; open "http://127.0.0.1:${PORT}" >/dev/null 2>&1 ) &

echo "Hub starting on http://127.0.0.1:${PORT} — press Ctrl+C to stop."
exec python -u -m hub.main
