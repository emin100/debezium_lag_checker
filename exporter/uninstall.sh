#!/bin/bash
#
# Debezium Exporter - Uninstall Script
#

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

echo -e "${YELLOW}╔═══════════════════════════════════════════════════════════════╗${NC}"
echo -e "${YELLOW}║  Debezium Connector Lag Exporter - Uninstall Script         ║${NC}"
echo -e "${YELLOW}╚═══════════════════════════════════════════════════════════════╝${NC}"
echo ""

# Check if running as root
if [[ $EUID -ne 0 ]]; then
    echo -e "${RED}✗ This script must be run as root (use sudo)${NC}"
    exit 1
fi

INSTALL_DIR="/opt/debezium-exporter"
SERVICE_FILE="/etc/systemd/system/debezium-exporter.service"

read -p "Are you sure you want to uninstall? (yes/no): " confirm
if [[ "$confirm" != "yes" ]]; then
    echo "Uninstall cancelled"
    exit 0
fi

echo ""
echo -e "${YELLOW}[1/4] Stopping service...${NC}"
systemctl stop debezium-exporter || true
echo -e "${GREEN}✓ Service stopped${NC}"

echo -e "${YELLOW}[2/4] Disabling service...${NC}"
systemctl disable debezium-exporter || true
echo -e "${GREEN}✓ Service disabled${NC}"

echo -e "${YELLOW}[3/5] Removing service file and reloading systemd...${NC}"
rm -f "$SERVICE_FILE"
systemctl daemon-reload
echo -e "${GREEN}✓ Service file removed${NC}"

echo -e "${YELLOW}[4/5] Removing installation directory...${NC}"
rm -rf "$INSTALL_DIR"
rm -rf /var/lib/debezium-exporter
echo -e "${GREEN}✓ Installation directory removed${NC}"

echo -e "${YELLOW}[5/5] Removing user...${NC}"
userdel debezium || true
echo -e "${GREEN}✓ User removed${NC}"

echo ""
echo -e "${GREEN}╔═══════════════════════════════════════════════════════════════╗${NC}"
echo -e "${GREEN}║              Uninstall Complete!                             ║${NC}"
echo -e "${GREEN}╚═══════════════════════════════════════════════════════════════╝${NC}"
echo ""
