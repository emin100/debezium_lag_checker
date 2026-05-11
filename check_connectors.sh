#!/usr/bin/env bash
#
# Kafka Connect / Debezium connector status checker.
# Sends a Teams alert when any connector or task is not RUNNING.
#
# Requirements: curl, jq (docker for Docker-based URL discovery)
# Usage: TEAMS_WEBHOOK_URL=... [CONNECT_URL=... | CONNECT_URLS_STR=...] ./check_connectors.sh
#

set -euo pipefail

# Connect URL: single address or auto-discovered from Docker
CONNECT_URL="${CONNECT_URL:-}"
CONNECT_URLS=()
CONNECT_HOST="${CONNECT_HOST:-localhost}"
CONNECT_PORT="${CONNECT_PORT:-8083}"
TEAMS_WEBHOOK_URL="${TEAMS_WEBHOOK_URL:-}"
STATE_FILE="${STATE_FILE:-/tmp/debezium_connector_state.txt}"
# Set to 1 or true to restart failed connectors/tasks via Kafka Connect REST API
RESTART_FAILED="${RESTART_FAILED:-0}"

log() { printf '%s %s\n' "$(date -Iseconds)" "$*" >&2; }

# Find containers publishing CONNECT_PORT and return their URLs
get_connect_urls_from_docker() {
  local host="${CONNECT_HOST:-localhost}"
  local port_num="${CONNECT_PORT:-8083}"
  if ! command -v docker &>/dev/null; then
    return 1
  fi
  (docker ps --format '{{.Names}}' | grep "connect") 2>/dev/null | while read -r name; do
    local mapped
    mapped=$(docker port "$name" "$port_num" 2>/dev/null)
    if [[ -n "$mapped" ]]; then
      local host_port
      host_port=$(echo "$mapped" | head -1 | sed -n 's/.*:\([0-9]*\)$/\1/p')
      if [[ -n "$host_port" ]]; then
        echo "http://${host}:${host_port}"
      fi
    fi
  done
}

# Resolve Connect URLs from CONNECT_URL, CONNECT_URLS_STR, or Docker
resolve_connect_urls() {
  if [[ -n "${CONNECT_URL:-}" ]]; then
    CONNECT_URLS=( "$CONNECT_URL" )
    return
  fi
  if [[ -n "${CONNECT_URLS_STR:-}" ]]; then
    read -ra CONNECT_URLS <<< "${CONNECT_URLS_STR//,/ }"
    return
  fi
  local urls
  urls=$(get_connect_urls_from_docker)
  if [[ -n "$urls" ]]; then
    CONNECT_URLS=()
    while IFS= read -r line; do [[ -n "$line" ]] && CONNECT_URLS+=( "$line" ); done <<< "$urls"
    log "Found ${#CONNECT_URLS[@]} Connect URL(s) from Docker."
  else
    CONNECT_URLS=( "http://${CONNECT_HOST}:${CONNECT_PORT:-8083}" )
    log "No CONNECT_URL/CONNECT_URLS set, using default: ${CONNECT_URLS[0]}"
  fi
}

send_teams() {
  local title="$1"
  local body="$2"
  local webhook="$3"
  local payload
  # Teams flowbot / Post card action expects Adaptive Card with type at root
  payload=$(jq -n \
    --arg t "$title" \
    --arg b "$body" \
    '{
      type: "AdaptiveCard",
      "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
      version: "1.4",
      body: [
        { type: "TextBlock", text: $t, weight: "bolder", size: "medium" },
        { type: "TextBlock", text: $b, wrap: true }
      ]
    }')
  curl -sf -X POST -H "Content-Type: application/json" -d "$payload" "$webhook" || log "Failed to send Teams message."
}

usage() {
  echo "Usage: TEAMS_WEBHOOK_URL=<url> [CONNECT_URL=... | CONNECT_URLS_STR=... | Docker] $0"
  echo ""
  echo "  TEAMS_WEBHOOK_URL  Teams channel Incoming Webhook URL (required)"
  echo "  CONNECT_URL        Single Kafka Connect REST API URL"
  echo "  CONNECT_URLS_STR   Multiple URLs, space or comma separated (e.g. 'http://a:8083 http://b:8083')"
  echo "  CONNECT_HOST       Host used when building URLs from Docker (default: localhost)"
  echo "  CONNECT_PORT       Container port to look for (default: 8083)"
  echo "  STATE_FILE         File to store last alert state and avoid duplicate alerts (optional)"
  echo "  RESTART_FAILED     Set to 1 to restart failed connectors via REST API (optional)"
  echo ""
  echo "If CONNECT_URL/CONNECT_URLS_STR are not set, containers publishing 8083 are discovered via Docker."
  echo ""
  echo "Cron example (auto URL from Docker):"
  echo "  */5 * * * * TEAMS_WEBHOOK_URL=https://... /path/to/check_connectors.sh"
  exit 1
}

if [[ -z "${TEAMS_WEBHOOK_URL:-}" ]]; then
  log "TEAMS_WEBHOOK_URL is not set."
  usage
fi

if ! command -v jq &>/dev/null; then
  log "Error: jq is not installed. (apt install jq / yum install jq)"
  exit 2
fi

resolve_connect_urls
if [[ ${#CONNECT_URLS[@]} -eq 0 ]]; then
  log "Error: No Connect URL. Set CONNECT_URL or run Docker with a container publishing 8083."
  exit 3
fi

ISSUES=()

for CONNECT_URL in "${CONNECT_URLS[@]}"; do
  CONNECTORS_JSON=$(curl -sf --connect-timeout 5 "${CONNECT_URL}/connectors") || {
    log "Cannot reach Kafka Connect: ${CONNECT_URL}"
    ISSUES+=("[${CONNECT_URL}] Cannot reach server.")
    continue
  }
  CONNECTORS=$(echo "$CONNECTORS_JSON" | jq -r '.[]')
  if [[ -z "${CONNECTORS:-}" ]]; then
    log "No connectors at Connect URL: ${CONNECT_URL}"
    continue
  fi
  while IFS= read -r name; do
    [[ -z "$name" ]] && continue
    STATUS_JSON=$(curl -sf --connect-timeout 5 "${CONNECT_URL}/connectors/${name}/status") || {
      ISSUES+=("[${CONNECT_URL}] Connector: ${name} — could not get status (API error)")
      continue
    }
    NEEDS_RESTART=0
    CONN_STATE=$(echo "$STATUS_JSON" | jq -r '.connector.state')
    if [[ "$CONN_STATE" != "RUNNING" ]]; then
      ISSUES+=("[${CONNECT_URL}] Connector: ${name} — state: ${CONN_STATE}")
      NEEDS_RESTART=1
    fi
    while IFS= read -r task_obj; do
      [[ -z "$task_obj" ]] && continue
      TASK_ID=$(echo "$task_obj" | jq -r '.id')
      TASK_STATE=$(echo "$task_obj" | jq -r '.state')
      if [[ "$TASK_STATE" != "RUNNING" ]]; then
        NEEDS_RESTART=1
        TRACE=$(echo "$task_obj" | jq -r '.trace // empty')
        if [[ -n "$TRACE" ]]; then
          TRACE_SHORT=$(echo "$TRACE" | head -5)
          ISSUES+=("[${CONNECT_URL}] Connector: ${name}, Task ${TASK_ID} — state: ${TASK_STATE}\n\`\`\`\n${TRACE_SHORT}\n\`\`\`")
        else
          ISSUES+=("[${CONNECT_URL}] Connector: ${name}, Task ${TASK_ID} — state: ${TASK_STATE}")
        fi
      fi
    done < <(echo "$STATUS_JSON" | jq -c '.tasks[]? // empty')
    if [[ "$NEEDS_RESTART" -eq 1 && -n "${RESTART_FAILED:-}" && "$RESTART_FAILED" != "0" ]]; then
      if curl -sf -X POST "${CONNECT_URL}/connectors/${name}/restart?includeTasks=true&onlyFailed=false" --connect-timeout 10 >/dev/null 2>&1; then
        log "Restarted connector: ${CONNECT_URL} / ${name}"
      else
        log "Failed to restart connector: ${CONNECT_URL} / ${name}"
      fi
    fi
  done <<< "$CONNECTORS"
done

if [[ ${#ISSUES[@]} -eq 0 ]]; then
  # All connectors RUNNING — if there was a previous alert, send a resolved notification
  if [[ -n "${STATE_FILE:-}" && -f "$STATE_FILE" ]]; then
    rm -f "$STATE_FILE"
    send_teams "Kafka Connect / Debezium — resolved" "All connector(s) and task(s) are back to **RUNNING**." "$TEAMS_WEBHOOK_URL"
    log "All connectors recovered. Teams resolved notification sent."
  else
    log "All connectors and tasks are RUNNING."
  fi
  exit 0
fi

BODY=$(printf '%s\n' "${ISSUES[@]}")
CURRENT_KEY=$(echo "$BODY" | shasum -a 256 2>/dev/null | cut -d' ' -f1 || echo "$BODY")

if [[ -n "${STATE_FILE:-}" ]]; then
  if [[ -f "$STATE_FILE" && "$(cat "$STATE_FILE")" == "$CURRENT_KEY" ]]; then
    log "Same error already reported, skipping Teams notification."
    exit 4
  fi
  echo "$CURRENT_KEY" > "$STATE_FILE"
fi

send_teams "Kafka Connect / Debezium connector alert" "The following connector(s) or task(s) are not RUNNING:\n\n$BODY" "$TEAMS_WEBHOOK_URL"
log "Teams alert sent."
exit 4
