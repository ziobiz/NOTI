#!/usr/bin/env bash
# Bootstrap NOTI test server: Node 20 + nginx + certbot + PM2 + /srv/pg-noti
# Domain: test.noti.icopay.net  |  APP_ENV=test → config-test/
set -euo pipefail

DOMAIN="${DOMAIN:-test.noti.icopay.net}"
NOTI_DIR="${NOTI_DIR:-/srv/pg-noti}"
PM2_NAME="${PM2_NAME:-pg-noti-relay-dev}"
NOTI_PORT="${NOTI_PORT:-3000}"
GIT_URL="${GIT_URL:-https://github.com/ziobiz/NOTI.git}"
GIT_BRANCH="${GIT_BRANCH:-main}"
CERTBOT_EMAIL="${CERTBOT_EMAIL:-admin@icopay.net}"

export DEBIAN_FRONTEND=noninteractive
export PATH="/usr/local/bin:/usr/bin:/bin:${PATH}"

echo "=== [1/7] apt packages ==="
apt-get update -y
apt-get install -y curl ca-certificates gnupg git nginx ufw \
  python3 python3-venv python3-certbot-nginx

if ! command -v node >/dev/null 2>&1 || ! node -v | grep -qE 'v20\.|v22\.'; then
  echo "=== [2/7] Node.js 20 ==="
  curl -fsSL https://deb.nodesource.com/setup_20.x | bash -
  apt-get install -y nodejs
else
  echo "=== [2/7] Node already present: $(node -v) ==="
fi

echo "node=$(node -v) npm=$(npm -v)"
npm install -g pm2

echo "=== [3/7] firewall ==="
ufw allow OpenSSH || true
ufw allow 80/tcp || true
ufw allow 443/tcp || true
ufw --force enable || true
ufw status || true

echo "=== [4/7] app tree ${NOTI_DIR} ==="
mkdir -p /srv
if [[ -d "${NOTI_DIR}/.git" ]]; then
  cd "${NOTI_DIR}"
  git fetch origin
  git checkout "${GIT_BRANCH}"
  git pull --ff-only origin "${GIT_BRANCH}" || git reset --hard "origin/${GIT_BRANCH}"
else
  rm -rf "${NOTI_DIR}"
  git clone --branch "${GIT_BRANCH}" --depth 1 "${GIT_URL}" "${NOTI_DIR}"
fi
cd "${NOTI_DIR}"
npm install --omit=dev

mkdir -p "${NOTI_DIR}/config-test" "${NOTI_DIR}/data" "${NOTI_DIR}/scripts/ops"
# Seed ingress examples into config-test (no production secrets)
shopt -s nullglob
for ex in "${NOTI_DIR}/config/"*.example.json "${NOTI_DIR}/config/"*.json.example; do
  base="$(basename "$ex")"
  out="${base%.example.json}.json"
  out="${out%.json.example}.json"
  if [[ "$base" == *.json.example ]]; then
    out="${base%.json.example}.json"
  elif [[ "$base" == *.example.json ]]; then
    out="${base%.example.json}.json"
  fi
  if [[ ! -f "${NOTI_DIR}/config-test/${out}" ]]; then
    cp -f "$ex" "${NOTI_DIR}/config-test/${out}"
    echo "seeded config-test/${out}"
  fi
done
shopt -u nullglob

echo "=== [5/7] nginx ${DOMAIN} ==="
cat > /etc/nginx/sites-available/pg-noti-test <<EOF
server {
    listen 80;
    listen [::]:80;
    server_name ${DOMAIN};

    client_max_body_size 20m;

    location / {
        proxy_pass http://127.0.0.1:${NOTI_PORT};
        proxy_http_version 1.1;
        proxy_set_header Host \$host;
        proxy_set_header X-Real-IP \$remote_addr;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto \$scheme;
        proxy_read_timeout 120s;
        proxy_send_timeout 120s;
    }
}
EOF
ln -sfn /etc/nginx/sites-available/pg-noti-test /etc/nginx/sites-enabled/pg-noti-test
rm -f /etc/nginx/sites-enabled/default
nginx -t
systemctl enable nginx
systemctl restart nginx

echo "=== [6/7] TLS certbot ==="
if [[ ! -d "/etc/letsencrypt/live/${DOMAIN}" ]]; then
  certbot --nginx -d "${DOMAIN}" --non-interactive --agree-tos -m "${CERTBOT_EMAIL}" --redirect || {
    echo "WARN: certbot failed — HTTP may still work; fix DNS/email and re-run certbot"
  }
else
  echo "cert already exists for ${DOMAIN}"
fi
systemctl enable certbot.timer 2>/dev/null || true
systemctl start certbot.timer 2>/dev/null || true

echo "=== [6b/7] /etc/hosts pin for api-dev (until public DNS ready) ==="
ICOPAY_DEV_IP="${ICOPAY_DEV_IP:-162.35.57.221}"
ICOPAY_DEV_API_HOST="${ICOPAY_DEV_API_HOST:-api-dev.icopay.co.kr}"
# ICOPAY DEV: site=https://dev.icopay.co.kr  api=https://api-dev.icopay.co.kr
if grep -qE "[[:space:]]${ICOPAY_DEV_API_HOST}([[:space:]]|$)" /etc/hosts; then
  sed -i -E "s/^[0-9.:a-fA-F]+[[:space:]]+${ICOPAY_DEV_API_HOST}.*/${ICOPAY_DEV_IP} ${ICOPAY_DEV_API_HOST}/" /etc/hosts
else
  echo "${ICOPAY_DEV_IP} ${ICOPAY_DEV_API_HOST}" >> /etc/hosts
fi
grep "${ICOPAY_DEV_API_HOST}" /etc/hosts || true

echo "=== [7/7] PM2 APP_ENV=test ==="
cd "${NOTI_DIR}"
export PORT="${NOTI_PORT}"
export APP_ENV=test
export NODE_ENV=production
export NOTI_PUBLIC_BASE_URL="https://${DOMAIN}"
export TRUST_PROXY=1
export MONITOR_SSL_LE_DOMAIN="${DOMAIN}"
export MONITOR_SSL_CERT_PATH="/etc/letsencrypt/live/${DOMAIN}/fullchain.pem"
# DEV: api-dev cert may not match until public DNS/cert are fully aligned
export NODE_TLS_REJECT_UNAUTHORIZED="${NODE_TLS_REJECT_UNAUTHORIZED:-0}"

if pm2 describe "${PM2_NAME}" >/dev/null 2>&1; then
  pm2 delete "${PM2_NAME}" || true
fi
# remove legacy live-named process if present on test host
if [[ "${PM2_NAME}" != "pg-noti-relay" ]] && pm2 describe pg-noti-relay >/dev/null 2>&1; then
  pm2 delete pg-noti-relay || true
fi
PORT="${PORT}" APP_ENV=test NODE_ENV=production \
  NOTI_PUBLIC_BASE_URL="https://${DOMAIN}" TRUST_PROXY=1 \
  NODE_TLS_REJECT_UNAUTHORIZED="${NODE_TLS_REJECT_UNAUTHORIZED}" \
  MONITOR_SSL_LE_DOMAIN="${DOMAIN}" \
  MONITOR_SSL_CERT_PATH="/etc/letsencrypt/live/${DOMAIN}/fullchain.pem" \
  pm2 start server.js --name "${PM2_NAME}" --update-env

pm2 save
env PATH="$PATH" pm2 startup systemd -u root --hp /root >/tmp/pm2-startup.out 2>&1 || true
tail -n 15 /tmp/pm2-startup.out || true
systemctl enable pm2-root.service 2>/dev/null || true
systemctl start pm2-root.service 2>/dev/null || true

if [[ -f "${NOTI_DIR}/scripts/ops/install-pg-noti-autostart.sh" ]]; then
  NOTI_DIR="${NOTI_DIR}" PM2_NAME="${PM2_NAME}" NOTI_PORT="${NOTI_PORT}" \
    bash "${NOTI_DIR}/scripts/ops/install-pg-noti-autostart.sh" || true
fi

sleep 2
echo "=== verify ==="
pm2 list | head -n 20
curl -sS -o /dev/null -w "local_health=%{http_code}\n" --connect-timeout 5 "http://127.0.0.1:${NOTI_PORT}/health" || true
curl -sS -o /dev/null -w "http_domain=%{http_code}\n" --connect-timeout 5 "http://${DOMAIN}/health" || true
curl -sS -o /dev/null -w "https_domain=%{http_code}\n" --connect-timeout 8 "https://${DOMAIN}/health" || true
curl -sS --connect-timeout 5 "http://127.0.0.1:${NOTI_PORT}/health" || true
echo
echo "BOOTSTRAP_OK domain=${DOMAIN} dir=${NOTI_DIR} app_env=test"
