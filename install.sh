#!/usr/bin/env bash
set -Eeuo pipefail
APP_DIR="/opt/karasu"
SERVICE="karasu"
SOURCE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
[[ "$EUID" -eq 0 ]] || { echo "Run: sudo bash install.sh"; exit 1; }
command -v apt-get >/dev/null || { echo "Ubuntu/Debian (apt) required."; exit 1; }
echo "=== Karasu Stability VPS Installer ==="
read -r -p "Domain for HTTPS (blank = HTTP on port 8000): " DOMAIN
if [[ -n "$DOMAIN" && ! "$DOMAIN" =~ ^([a-zA-Z0-9-]+\.)+[a-zA-Z]{2,}$ ]]; then echo "Invalid domain."; exit 1; fi
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y python3 python3-venv python3-pip curl ca-certificates nginx ufw rsync
[[ -f "$SOURCE_DIR/main.py" && -d "$SOURCE_DIR/client" ]] || { echo "Run install.sh from the extracted Karasu project directory."; exit 1; }
mkdir -p "$APP_DIR/data"
if [[ "$SOURCE_DIR" != "$APP_DIR" ]]; then
  rsync -a --exclude '.venv/' --exclude 'data/' --exclude 'backups/' --exclude 'panel.db' --exclude 'secret.key' "$SOURCE_DIR/" "$APP_DIR/"
fi
cd "$APP_DIR"
python3 -m venv .venv
.venv/bin/pip install --upgrade pip wheel
.venv/bin/pip install -r requirements.txt
if ! id karasu >/dev/null 2>&1; then useradd --system --home-dir "$APP_DIR" --shell /usr/sbin/nologin karasu; fi
chown -R root:root "$APP_DIR"
chown -R karasu:karasu "$APP_DIR/data"
chown root:karasu "$APP_DIR"
chmod 750 "$APP_DIR"
cat >/etc/systemd/system/karasu.service <<UNIT
[Unit]
Description=Karasu Stability Panel
After=network-online.target
Wants=network-online.target
[Service]
Type=simple
User=karasu
Group=karasu
WorkingDirectory=${APP_DIR}
Environment=PORT=8000
Environment=PANEL_DATA_DIR=${APP_DIR}/data
Environment=PANEL_IP_TRUSTED_HOPS=1
Environment=PYTHONUNBUFFERED=1
ExecStart=${APP_DIR}/.venv/bin/uvicorn main:app --host 127.0.0.1 --port 8000 --workers 1
Restart=always
RestartSec=5
TimeoutStopSec=30
UMask=0027
NoNewPrivileges=true
PrivateTmp=true
ProtectHome=true
ProtectSystem=full
ReadWritePaths=${APP_DIR}/data
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now karasu
if [[ -n "$DOMAIN" ]]; then
cat >/etc/nginx/sites-available/karasu <<NGINX
server {
 listen 80;
 server_name ${DOMAIN};
 client_max_body_size 20m;
 location / {
  proxy_pass http://127.0.0.1:8000;
  proxy_http_version 1.1;
  proxy_set_header Host \$host;
  proxy_set_header X-Real-IP \$remote_addr;
  proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
  proxy_set_header X-Forwarded-Proto \$scheme;
  proxy_set_header Upgrade \$http_upgrade;
  proxy_set_header Connection "upgrade";
  proxy_read_timeout 3600s;
  proxy_send_timeout 3600s;
 }
}
NGINX
ln -sfn /etc/nginx/sites-available/karasu /etc/nginx/sites-enabled/karasu
rm -f /etc/nginx/sites-enabled/default
nginx -t && systemctl reload nginx
apt-get install -y certbot python3-certbot-nginx
echo "Requesting Let's Encrypt certificate; DNS must point to this VPS and ports 80/443 must be open."
certbot --nginx -d "$DOMAIN" --non-interactive --agree-tos --register-unsafely-without-email --redirect || echo "HTTPS setup failed; HTTP proxy remains configured."
PANEL_URL="https://${DOMAIN}"
ufw allow 80/tcp || true; ufw allow 443/tcp || true
else
PANEL_URL="http://SERVER-IP:8000"
ufw allow 8000/tcp || true
fi
ufw allow OpenSSH || true
install -m 0755 "$APP_DIR/karasu" /usr/local/bin/karasu
echo "Install complete. URL: ${PANEL_URL}"
echo "Manage: sudo karasu"
echo "Check: sudo systemctl status karasu"
echo "Change the admin password immediately after first login."
