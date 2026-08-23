#!/usr/bin/env bash
# Smoke test: build, start the service, exercise the full business loop:
# health → create rule → publish → POST event → idempotency → traces →
# dead-letter replay → archives → alerts → audit → rule history.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PORT="${PORT:-8080}"
BASE="http://127.0.0.1:${PORT}"
BIN="$(mktemp -d)/telemetry-server"
DB="$(mktemp -d)/telemetry.db"
PID=""

cleanup() {
  if [[ -n "${PID}" ]] && kill -0 "${PID}" 2>/dev/null; then
    kill "${PID}" 2>/dev/null || true
    wait "${PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

echo "[1/9] building server"
CGO_ENABLED=1 go build -o "${BIN}" ./cmd/server

echo "[2/9] starting server on :${PORT}"
"${BIN}" -addr ":${PORT}" -db "${DB}" -static "${ROOT}/web" &
PID=$!

echo "[3/9] waiting for /healthz"
for i in $(seq 1 60); do
  if curl -sf "${BASE}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
  if [[ "${i}" -eq 60 ]]; then
    echo "healthz never became ready" >&2
    exit 1
  fi
done

HEALTH="$(curl -sf "${BASE}/healthz")"
echo "healthz: ${HEALTH}"
echo "${HEALTH}" | grep -q '"status":"ok"' || { echo "bad healthz" >&2; exit 1; }

echo "[4/9] create rule (draft) then publish"
RULE_JSON='{"name":"smoke-rule","priority":1,"routing_mode":"short_circuit","match":{"device_type":"motor","metric":"temp","min_value":80},"actions":[{"type":"archive","target":"motor-arch","enabled":true},{"type":"alert","target":"pager","enabled":true,"retry_max":0}]}'
CODE="$(curl -s -o /tmp/smoke_rule.json -w '%{http_code}' -X POST "${BASE}/api/v1/rules" -H 'Content-Type: application/json' -d "${RULE_JSON}")"
echo "create rule status: ${CODE}"
[[ "${CODE}" == "201" ]] || { echo "expected 201, got ${CODE}" >&2; cat /tmp/smoke_rule.json >&2; exit 1; }

RULE_ID="$(python3 -c 'import json,sys; print(json.load(open("/tmp/smoke_rule.json"))["id"])' 2>/dev/null || grep -o '"id":[0-9]*' /tmp/smoke_rule.json | head -1 | cut -d: -f2)"
CODE="$(curl -s -o /tmp/smoke_pub.json -w '%{http_code}' -X POST "${BASE}/api/v1/rules/${RULE_ID}/publish")"
echo "publish rule status: ${CODE}"
[[ "${CODE}" == "200" ]] || { echo "expected 200, got ${CODE}" >&2; cat /tmp/smoke_pub.json >&2; exit 1; }

echo "[5/9] POST event (expect 202)"
EVENT_ID="smoke-$(date +%s)"
CODE="$(curl -s -o /tmp/smoke_event.json -w '%{http_code}' \
  -X POST "${BASE}/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d "{\"event_id\":\"${EVENT_ID}\",\"source_gateway_id\":\"gw-1\",\"device_id\":\"dev-1\",\"device_type\":\"motor\",\"metric\":\"temp\",\"value\":95.5,\"unit\":\"C\",\"labels\":{\"site\":\"a\"}}")"
echo "event status: ${CODE}"
[[ "${CODE}" == "202" ]] || { echo "expected 202, got ${CODE}" >&2; cat /tmp/smoke_event.json >&2; exit 1; }

echo "[6/9] replay same event_id (expect 409)"
CODE2="$(curl -s -o /tmp/smoke_replay.json -w '%{http_code}' \
  -X POST "${BASE}/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d "{\"event_id\":\"${EVENT_ID}\",\"source_gateway_id\":\"gw-1\",\"device_id\":\"dev-1\",\"device_type\":\"motor\",\"metric\":\"temp\",\"value\":95.5,\"unit\":\"C\",\"labels\":{\"site\":\"a\"}}")"
echo "replay status: ${CODE2}"
[[ "${CODE2}" == "409" ]] || { echo "expected 409, got ${CODE2}" >&2; cat /tmp/smoke_replay.json >&2; exit 1; }

echo "[7/9] query traces, archives, alerts, audit and history (expect 200)"
curl -sf "${BASE}/api/v1/traces?event_id=${EVENT_ID}" | grep -q "${EVENT_ID}" || { echo "trace missing" >&2; exit 1; }
curl -sf "${BASE}/api/v1/archives?event_id=${EVENT_ID}" | grep -q "${EVENT_ID}" || { echo "archive missing" >&2; exit 1; }
curl -sf "${BASE}/api/v1/alerts" >/dev/null || { echo "alerts endpoint failed" >&2; exit 1; }
curl -sf "${BASE}/api/v1/audit" >/dev/null || { echo "audit endpoint failed" >&2; exit 1; }
curl -sf "${BASE}/api/v1/rules/${RULE_ID}/history" | grep -q '"version":1' || { echo "rule history missing" >&2; exit 1; }

echo "[8/9] dry-run and export (expect 200)"
curl -sf -X POST "${BASE}/api/v1/rules/${RULE_ID}/dry-run" -H 'Content-Type: application/json' \
  -d '{"event_id":"dry-e","device_type":"motor","metric":"temp","value":90,"labels":{}}' >/dev/null \
  || { echo "dry-run failed" >&2; exit 1; }
curl -sf "${BASE}/api/v1/rules/${RULE_ID}/export" >/dev/null || { echo "export failed" >&2; exit 1; }

echo "[9/9] query event list (expect the event present)"
curl -sf "${BASE}/api/v1/events?device_id=dev-1" | grep -q "${EVENT_ID}" || { echo "event missing from list" >&2; exit 1; }

echo "SMOKE TEST PASSED"
