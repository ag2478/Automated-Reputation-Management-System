#!/usr/bin/env bash
set -e

REPO_DIR="$HOME/Automated-Reputation-Management-System"
BACKEND_DIR="$REPO_DIR/Backend"
SERVICE_FILE="/etc/systemd/system/arms-backend.service"

echo "=== Setting up ARMS Backend Worker on $(hostname) ==="

# 1. Ensure .env exists
if [ ! -f "$BACKEND_DIR/.env" ]; then
    cp "$BACKEND_DIR/.env.example" "$BACKEND_DIR/.env"
    echo "[!] Created $BACKEND_DIR/.env from .env.example."
    echo "[!] Edit DB_PASS in $BACKEND_DIR/.env if needed, then restart arms-backend.service."
else
    echo "[OK] Found existing $BACKEND_DIR/.env"
fi

# 2. Install Python dependencies
echo "[*] Installing required Python packages..."
pip3 install --quiet --break-system-packages pika python-dotenv pymysql passlib 2>/dev/null \
    || pip3 install --quiet pika python-dotenv pymysql passlib

# 3. Create systemd service
echo "[*] Configuring arms-backend.service..."
sudo tee "$SERVICE_FILE" > /dev/null << UNIT
[Unit]
Description=ARMS Backend Auth Worker (HA RabbitMQ + Galera)
After=network-online.target rabbitmq-server.service tailscaled.service
Wants=network-online.target

[Service]
Type=simple
User=$USER
WorkingDirectory=$BACKEND_DIR
ExecStart=/usr/bin/python3 $BACKEND_DIR/auth_worker.py
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
UNIT

# 4. Enable and start service
sudo systemctl daemon-reload
sudo systemctl enable arms-backend.service
sudo systemctl restart arms-backend.service
sleep 2

echo "=== Setup Complete ==="
echo "Service Status: $(systemctl is-active arms-backend.service)"
echo "Recent Logs:"
sudo journalctl -u arms-backend.service -n 5 --no-pager
