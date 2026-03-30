#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────
# Lobster Cross-CVM Deployment Script
# ─────────────────────────────────────────────────────────
#
# Prerequisites:
#   - Docker & Docker Compose installed on both CVMs
#   - Port 4222, 6222, 8222, 80 open between CVMs
#   - This repo cloned on both CVMs
#
# Usage:
#   # On CVM-A (Boss):
#   ./deploy-cvm.sh boss 10.0.1.2 boss MyBossPass MyArchPass
#
#   # On CVM-B (Architect peilinxing):
#   ./deploy-cvm.sh architect 10.0.1.1 peilinxing MyBossPass MyArchPass
#
# Args:
#   $1 — profile: "boss" or "architect"
#   $2 — peer CVM IP address
#   $3 — agent name (e.g., "boss", "peilinxing", "charlesun")
#   $4 — NATS boss password
#   $5 — NATS architect password
# ─────────────────────────────────────────────────────────

set -euo pipefail

PROFILE="${1:?Usage: $0 <boss|architect> <peer_ip> <agent_name> <boss_pwd> <arch_pwd>}"
PEER_IP="${2:?Peer CVM IP required}"
AGENT_NAME="${3:?Agent name required}"
BOSS_PWD="${4:?Boss password required}"
ARCH_PWD="${5:?Architect password required}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

echo "═══════════════════════════════════════════════"
echo "  Lobster CVM Deployment"
echo "  Profile:    ${PROFILE}"
echo "  Agent:      ${AGENT_NAME}"
echo "  Peer CVM:   ${PEER_IP}"
echo "═══════════════════════════════════════════════"

# Generate NATS config with ACL
echo "[1/3] Generating NATS config..."
python3 nats/generate_nats_conf.py \
    --boss-password "${BOSS_PWD}" \
    --architects "peilinxing:${ARCH_PWD},charlesun:${ARCH_PWD}" \
    --cluster-peer "${PEER_IP}" \
    --output nats/nats-server.conf

echo "[2/3] Exporting environment..."
export NATS_CLUSTER_PEER="${PEER_IP}"
export LOBSTER_BOSS_PWD="${BOSS_PWD}"
export LOBSTER_ARCH_PWD="${ARCH_PWD}"
export AUROGEN_AGENT_NAME="${AGENT_NAME}"

echo "[3/3] Starting services (profile=${PROFILE})..."
docker compose -f docker-compose.cvm.yml --profile "${PROFILE}" up -d --build

echo ""
echo "Deployment complete!"
echo "  NATS:    nats://localhost:4222"
echo "  Monitor: http://localhost:8222"
echo "  Aurogen: http://localhost:80"
echo ""
echo "Verify NATS cluster:"
echo "  curl http://localhost:8222/routez"
echo ""
echo "Verify lobster channel:"
echo "  curl http://localhost/channels"
