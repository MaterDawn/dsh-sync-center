#!/usr/bin/env bash
# Verify the Sync Center UI action endpoint works on a DSH web host using the
# owner cookie minted from its root query token.
# Env:
#   DSH_WEB_ORIGIN   (default: http://127.0.0.1:3080)
#   DSH_WEB_UNIT     (default: dsh-web.service)
#   DSH_TARGET_NODE  (optional remote node id to test create_task routing)
set -u
ORIGIN="${DSH_WEB_ORIGIN:-http://127.0.0.1:3080}"
UNIT="${DSH_WEB_UNIT:-dsh-web.service}"
TARGET_NODE="${DSH_TARGET_NODE:-}"
jar=$(mktemp)
tok=$(journalctl -u "${UNIT}" --no-pager -n 400 2>/dev/null | grep -o 'token=[A-Za-z0-9_-]\{20,\}' | tail -1 | cut -d= -f2)
if [ -z "${tok}" ]; then echo "RESULT no-root-token"; rm -f "$jar"; exit 1; fi
code=$(curl -s -o /dev/null -w '%{http_code}' -c "$jar" "${ORIGIN}/?token=${tok}")
echo "RESULT index=${code}"
echo "RESULT state=$(curl -s -b "$jar" -o /dev/null -w '%{http_code}' "${ORIGIN}/dsh-sync/api/state")"
if [ -n "${TARGET_NODE}" ]; then
  folder=$(curl -s -b "$jar" "${ORIGIN}/dsh-sync/api/state" | python3 -c 'import json,sys; d=json.load(sys.stdin); tid=sys.argv[1]; fs=[f["key"] for f in d["folders"] if f["hostId"]==tid]; print(fs[0] if fs else "")' "${TARGET_NODE}")
  echo "RESULT remote-folder=${folder}"
  if [ -n "${folder}" ]; then
    body=$(python3 -c 'import json,sys; print(json.dumps({"action":"create_task","folderKey":sys.argv[1],"title":"UI path smoke test","prompt":"Reply UI_PATH_OK and finish without calling tools."}))' "${folder}")
    echo "RESULT action=$(curl -s -b "$jar" -X POST -H 'content-type: application/json' -d "${body}" "${ORIGIN}/dsh-sync/api/action")"
  fi
fi
rm -f "$jar"
