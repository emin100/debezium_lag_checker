#!/bin/bash
#
# Debezium Exporter - Installation Script
# Installs exporter as systemd service
#

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

echo -e "${GREEN}╔═══════════════════════════════════════════════════════════════╗${NC}"
echo -e "${GREEN}║   Debezium Connector Lag Exporter - Installation Script      ║${NC}"
echo -e "${GREEN}╚═══════════════════════════════════════════════════════════════╝${NC}"
echo ""

# Check if running as root
if [[ $EUID -ne 0 ]]; then
    echo -e "${RED}✗ This script must be run as root (use sudo)${NC}"
    exit 1
fi

INSTALL_DIR="/opt/debezium-exporter"
SERVICE_FILE="/etc/systemd/system/debezium-exporter.service"

echo -e "${YELLOW}[1/6] Checking prerequisites...${NC}"
if ! command -v python3 &> /dev/null; then
    echo -e "${RED}✗ Python3 not found${NC}"
    exit 1
fi

if ! command -v kafka-consumer-groups.sh &> /dev/null; then
    echo -e "${YELLOW}⚠ kafka-consumer-groups.sh not found in PATH${NC}"
    echo -e "${YELLOW}   You must install Kafka CLI tools (kafka-consumer-groups.sh) and ensure they are on PATH.${NC}"
    echo ""
    echo "Examples:"
    echo "  Ubuntu/Debian:"
    echo "    sudo apt-get install default-jre"
    echo "    wget https://archive.apache.org/dist/kafka/3.6.1/kafka_2.13-3.6.1.tgz"
    echo "    tar -xzf kafka_2.13-3.6.1.tgz"
    echo "    sudo mv kafka_2.13-3.6.1 /opt/kafka"
    echo "    export PATH=\$PATH:/opt/kafka/bin"
    echo ""
    echo "  macOS (Homebrew):"
    echo "    brew install kafka"
    echo ""
    echo -e "${RED}✗ Please install Kafka tools before running this installer again.${NC}"
    exit 1
fi

echo -e "${GREEN}✓ Prerequisites OK${NC}"

echo -e "${YELLOW}[2/6] Creating user...${NC}"
if ! id "debezium" &>/dev/null; then
    useradd --system --home /var/lib/debezium-exporter --shell /bin/false debezium
    echo -e "${GREEN}✓ Created debezium user${NC}"
else
    echo -e "${GREEN}✓ debezium user exists${NC}"
fi

echo -e "${YELLOW}[3/6] Creating directories...${NC}"
mkdir -p "$INSTALL_DIR"
mkdir -p /var/lib/debezium-exporter
mkdir -p /var/log/debezium-exporter

chown -R debezium:debezium "$INSTALL_DIR" || true
chown -R debezium:debezium /var/lib/debezium-exporter || true
chown -R debezium:debezium /var/log/debezium-exporter || true

echo -e "${GREEN}✓ Directories created${NC}"

echo -e "${YELLOW}[4/6] Installing files...${NC}"
cp debezium_connector_exporter.py "$INSTALL_DIR/"
cp requirements.txt "$INSTALL_DIR/"
chmod 755 "$INSTALL_DIR"/debezium_connector_exporter.py
chmod 644 "$INSTALL_DIR"/requirements.txt

echo -e "${GREEN}✓ Files installed${NC}"

echo -e "${YELLOW}[5/6] Installing Python dependencies...${NC}"
python3 -m venv "$INSTALL_DIR/venv"
source "$INSTALL_DIR/venv/bin/activate"
pip install --upgrade pip
pip install -q -r "$INSTALL_DIR/requirements.txt"
deactivate

chown -R debezium:debezium "$INSTALL_DIR/venv" || true

echo -e "${GREEN}✓ Dependencies installed${NC}"

echo -e "${YELLOW}[6/6] Installing systemd service...${NC}"
cp debezium-exporter.service "$SERVICE_FILE"
chmod 644 "$SERVICE_FILE"
systemctl daemon-reload

echo -e "${GREEN}✓ Service installed${NC}"

echo ""
echo -e "${GREEN}╔═══════════════════════════════════════════════════════════════╗${NC}"
echo -e "${GREEN}║                  Installation Complete!                      ║${NC}"
echo -e "${GREEN}╚═══════════════════════════════════════════════════════════════╝${NC}"
echo ""

echo "📝 Configuration:"
echo "   Edit environment variables in: $SERVICE_FILE"
echo ""

echo "🚀 Start the service:"
echo "   sudo systemctl start debezium-exporter"
echo ""

echo "📊 Check status:"
echo "   sudo systemctl status debezium-exporter"
echo "   sudo journalctl -u debezium-exporter -f"
echo ""

echo "⚙️  Enable on boot:"
echo "   sudo systemctl enable debezium-exporter"
echo ""

echo "📌 Access metrics:"
echo "   http://localhost:8002/metrics"
echo ""

echo "🛑 Stop the service:"
echo "   sudo systemctl stop debezium-exporter"
echo ""

echo "🗑️  Uninstall:"
echo "   sudo ./uninstall.sh"
echo ""
