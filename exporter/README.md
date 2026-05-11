# Debezium Connector Lag Exporter - Systemd Service

Systemd service for exporting Debezium connector lag and status in Prometheus-compatible format.

## 📦 Directory Structure

```
exporter/
├── debezium_connector_exporter.py    # Main exporter
├── requirements.txt                  # Python dependencies
├── debezium-exporter.service         # Systemd service file
├── install.sh                        # Installation script
└── README.md                         # This file
```

## 🚀 Installation

### Step 1: Install Kafka Tools

**macOS:**
```bash
brew install kafka
```

**Linux (Ubuntu/Debian):**
```bash
sudo apt-get install default-jre
wget https://archive.apache.org/dist/kafka/3.6.1/kafka_2.13-3.6.1.tgz
tar -xzf kafka_2.13-3.6.1.tgz
sudo mv kafka_2.13-3.6.1 /opt/kafka
export PATH=$PATH:/opt/kafka/bin
```

**Linux (CentOS/RHEL):**
```bash
sudo yum install java-11-openjdk
# Install Kafka tools manually (as above)
```

### Step 2: Install Service

```bash
cd exporter/
sudo ./install.sh
```

This script automatically:
- Creates `/opt/debezium-exporter` directory
- Sets up Python virtual environment
- Installs dependencies
- Installs systemd service

## ⚙️ Configuration

Edit the service file:

```bash
sudo nano /etc/systemd/system/debezium-exporter.service
```

Set environment variables:

```ini
# If you want to hard-code Connect hosts:
Environment="CONNECT_HOSTS=connect:8083,connect-issue:8083"

# Kafka brokers (required)
Environment="KAFKA_BOOTSTRAP_SERVERS=kafka:9092,kafka-issue:9092"

# Docker-based discovery defaults (used when CONNECT_HOSTS is empty)
Environment="DOCKER_CONNECT_HOST=localhost"
Environment="DOCKER_CONNECT_PORT=8083"

# Exporter settings
Environment="EXPORTER_PORT=8002"
Environment="REFRESH_INTERVAL=30"
Environment="ALERT_THRESHOLD_LAG=5000"
```

Apply changes:

```bash
sudo systemctl daemon-reload
```

## 🎮 Commands

### Start
```bash
sudo systemctl start debezium-exporter
```

### Stop
```bash
sudo systemctl stop debezium-exporter
```

### Restart
```bash
sudo systemctl restart debezium-exporter
```

### Status
```bash
sudo systemctl status debezium-exporter
```

### Logs
```bash
sudo journalctl -u debezium-exporter -f
```

### Enable on Boot
```bash
sudo systemctl enable debezium-exporter
```

### Disable on Boot
```bash
sudo systemctl disable debezium-exporter
```

## 📊 Metrics

```
http://localhost:8002/metrics
```

Available metrics:
- `debezium_connector_status` - Connector status
- `debezium_connector_lag` - Consumer lag in messages
- `debezium_connector_current_offset` - Current offset
- `debezium_connector_log_end_offset` - Log end offset
- `debezium_connector_tasks_running_count` - Running tasks
- `debezium_connector_tasks_failed_count` - Failed tasks

## 🔗 Prometheus Integration

Add to `/etc/prometheus/prometheus.yml`:

```yaml
scrape_configs:
  - job_name: 'debezium'
    static_configs:
      - targets: ['localhost:8002']
    scrape_interval: 30s
```

## 🗑️ Uninstall

```bash
sudo systemctl stop debezium-exporter
sudo systemctl disable debezium-exporter
sudo rm /etc/systemd/system/debezium-exporter.service
sudo rm -rf /opt/debezium-exporter
sudo userdel debezium
sudo systemctl daemon-reload
```

## 🆘 Troubleshooting

### Service won't start

```bash
sudo journalctl -u debezium-exporter -n 50
```

### Metrics not showing

```bash
curl http://localhost:8002/metrics
```

### Cannot connect to Connect

```bash
# Test connection
curl http://localhost:8083/connectors
```

### Kafka consumer groups not found

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
```

## 📝 Logs

```bash
# Real-time logs
sudo journalctl -u debezium-exporter -f

# Last 50 lines
sudo journalctl -u debezium-exporter -n 50

# Since last boot
sudo journalctl -u debezium-exporter -b

# Time range
sudo journalctl -u debezium-exporter --since "2 hours ago"
```

## 🔐 Security

Service features:
- Runs as non-root user (`debezium`) by default
- Uses systemd hardening options (NoNewPrivileges, ProtectSystem, PrivateTmp)

## 📚 Files

- `/opt/debezium-exporter/` - Installation directory
- `/var/lib/debezium-exporter/` - Runtime data
- `/var/log/debezium-exporter/` - Logs (via journalctl)
- `/etc/systemd/system/debezium-exporter.service` - Service file

---

**Status:** Production Ready  
**Version:** 1.0

