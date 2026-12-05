#!/bin/bash
set -euo pipefail
cp "$(dirname "$0")/server.py" /app/server.py
chown svc /app/server.py 2>/dev/null || true
