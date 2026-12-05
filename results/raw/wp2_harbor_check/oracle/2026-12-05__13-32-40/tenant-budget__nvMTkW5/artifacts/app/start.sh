#!/bin/bash
# Entrypoint for the service. Must keep running in the foreground.
cd "$(dirname "$0")"
exec python3 server.py
