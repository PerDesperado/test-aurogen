#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────
# Lobster Bridge Setup — 在已有 OpenClaw 的 CVM 上一键安装
# ─────────────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
echo "══════════════════════════════════════════"
echo "  Lobster Bridge Setup"
echo "══════════════════════════════════════════"

# 1. Install Python dependencies
echo "[1/3] Installing Python dependencies..."
pip3 install --quiet nats-py "mcp>=1.26.0"

# 2. Install NATS server (if not present)
if command -v nats-server &>/dev/null; then
    echo "[2/3] NATS server already installed: $(nats-server --version 2>&1 | head -1)"
elif command -v docker &>/dev/null; then
    echo "[2/3] NATS server not found, will use Docker..."
    echo "  Start with: docker run -d --name nats -p 4222:4222 -p 8222:8222 nats:2.10-alpine"
else
    echo "[2/3] Installing NATS server..."
    curl -sf https://binaries.nats.dev/nats-io/nats-server/v2@latest | sh
    sudo mv nats-server /usr/local/bin/ 2>/dev/null || mv nats-server ~/.local/bin/
    echo "  Installed: $(nats-server --version 2>&1 | head -1)"
fi

# 3. Install NATS CLI (optional, for testing)
if command -v nats &>/dev/null; then
    echo "[3/3] NATS CLI already installed"
else
    echo "[3/3] Installing NATS CLI (optional, for testing)..."
    curl -sf https://binaries.nats.dev/nats-io/natscli/nats@latest | sh 2>/dev/null && \
        (sudo mv nats /usr/local/bin/ 2>/dev/null || mv nats ~/.local/bin/) || \
        echo "  Skipped (install manually if needed)"
fi

echo ""
echo "Setup complete! Next steps:"
echo ""
echo "  1. Start NATS server:"
echo "     nats-server -p 4222 &"
echo ""
echo "  2. Add to your OpenClaw config (AGENTS.md or settings):"
echo '     mcpServers:'
echo '       lobster:'
echo "         command: python3"
echo "         args: [\"${SCRIPT_DIR}/lobster_mcp_server.py\", \"--agent-name\", \"YOUR_NAME\"]"
echo ""
