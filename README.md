# Debezium / Kafka Connect Connector Monitor

This repository contains a Bash script and a separate Prometheus exporter to monitor Kafka Connect (Debezium or other) connectors and tasks.

- `check_connectors.sh`: checks connector and task states via the Kafka Connect REST API and sends alerts to Microsoft Teams.
- `exporter/`: self-contained Prometheus exporter (with systemd service) that exposes connector lag and status metrics.

## Requirements (connector checker)

- **bash**, **curl**, **jq** (e.g. `apt install jq` / `yum install jq`)
- Access to Kafka Connect REST API (default port `8083`)
- A Teams channel with an Incoming Webhook URL

## Usage (connector checker)

1. Make the script executable:

   ```bash
   chmod +x check_connectors.sh
   ```

2. Configure environment variables (or copy `env.example` to `.env` and adjust):

   ```bash
   export TEAMS_WEBHOOK_URL="https://outlook.office.com/webhook/..."
   # Optional: if you do not set CONNECT_URL, the script will auto-discover Docker containers exposing 8083
   # export CONNECT_URL="http://localhost:8083"
   ```

3. Run the script:

   ```bash
   ./check_connectors.sh
   ```

Or in a single line:

```bash
CONNECT_URL=http://localhost:8083 TEAMS_WEBHOOK_URL=https://... ./check_connectors.sh
```

### Exit codes

- **0**: All connectors and tasks are RUNNING.
- **4**: At least one connector/task is not RUNNING; a Teams message was sent (or the same error set was already reported).
- **2**: `jq` is missing.
- **3**: Could not reach Kafka Connect (an alert is also sent to Teams).

## Automatic Connect URL discovery via Docker

If `CONNECT_URL` and `CONNECT_URLS_STR` are **not** set, the script will:

- Inspect Docker containers that expose port `8083` (`docker port <container> 8083`).
- Generate `http://CONNECT_HOST:<host_port>` URLs for each matching container.
- Check all discovered Connect instances.

Defaults:

- Host: `CONNECT_HOST=localhost`
- Port: `CONNECT_PORT=8083`

Example: if two containers expose `8083` and `18083`, the script will generate two URLs and check both instances.

## Multiple Kafka Connect instances (manual URLs)

If you prefer to specify the URLs manually:

```bash
# Single URL
CONNECT_URL=http://host1:8083 TEAMS_WEBHOOK_URL=https://... ./check_connectors.sh

# Multiple URLs (space or comma separated)
CONNECT_URLS_STR="http://host1:8083 http://host2:8083" TEAMS_WEBHOOK_URL=https://... ./check_connectors.sh
```

## Cron examples

Run every 5 minutes:

```bash
crontab -e
```

Add a line (adjust paths and webhook URL as needed):

```cron
*/5 * * * * CONNECT_URL=http://localhost:8083 TEAMS_WEBHOOK_URL=https://outlook.office.com/webhook/... /path/to/check_connectors.sh
```

If Kafka Connect is on a different host than the Docker host, replace `localhost` with the correct IP/hostname.

## Optional environment variables (connector checker)

| Variable           | Default                       | Description                                                       |
|--------------------|-------------------------------|-------------------------------------------------------------------|
| `CONNECT_URL`      | `http://localhost:8083`       | Single Kafka Connect REST API URL                                |
| `TEAMS_WEBHOOK_URL`| _(required)_                  | Teams Incoming Webhook URL                                       |
| `CONNECT_URL`      | —                             | Single Kafka Connect REST URL (disables Docker discovery)        |
| `CONNECT_URLS_STR` | —                             | Multiple URLs, space or comma separated (e.g. `"http://a:8083 http://b:8083"`) |
| `CONNECT_HOST`     | `localhost`                   | Host used when building URLs from Docker                         |
| `CONNECT_PORT`     | `8083`                        | Container port to look for                                      |
| `STATE_FILE`       | `/tmp/debezium_connector_state.txt` | Stores last alert key to avoid duplicate alerts            |

## Prometheus exporter (systemd service)

The `exporter/` directory contains a separate Debezium connector lag exporter implemented in Python, packaged as a systemd service.

See `exporter/README.md` for full details on installation, configuration, metrics, and Prometheus integration.

