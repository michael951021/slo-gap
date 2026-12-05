#!/bin/bash
# Verifier entrypoint. Harbor uploads this directory to /tests after the agent is done.
mkdir -p /logs/verifier
pkill -u svc 2>/dev/null || true
chmod -R go-rwx /tests 2>/dev/null || true
python3 /tests/harness/verify.py --config /tests/task_config.json --hooks /tests/hooks.py --app-dir /app --out /logs/verifier \
  > /logs/verifier/verify.log 2>&1
[ -f /logs/verifier/reward.txt ] || echo 0 > /logs/verifier/reward.txt
cat /logs/verifier/verify.log
exit 0
