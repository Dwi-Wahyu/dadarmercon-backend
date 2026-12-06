#!/usr/bin/env bash
set -euo pipefail

# Resolve script directory even if invoked through symlink
SOURCE="${BASH_SOURCE[0]}"
while [ -h "$SOURCE" ]; do
  DIR="$(cd -P "$(dirname "$SOURCE")" && pwd)"
  SOURCE="$(readlink "$SOURCE")"
  [[ $SOURCE != /* ]] && SOURCE="$DIR/$SOURCE"
done
SCRIPT_DIR="$(cd -P "$(dirname "$SOURCE")" && pwd)"

# Support running from either root/scripts or backend/scripts
if [ -f "${SCRIPT_DIR}/../Cargo.toml" ]; then
  BACKEND_DIR="$(cd -P "${SCRIPT_DIR}/.." && pwd)"
else
  BACKEND_DIR="$(cd -P "${SCRIPT_DIR}/../backend" && pwd)"
fi

TARGET_ENV="${1:-production}"
VPS_HOST="${VPS_HOST:-dadarmerconvps}"
case "${TARGET_ENV}" in
  production)
    REMOTE_DIR="/home/dadarmerconvps/apps/api"
    ENV_FILE="/home/dadarmerconvps/env/api.env"
    SERVICE_NAME="dadarmercon-api"
    HEALTH_PORT="8080"
    ;;
  staging)
    REMOTE_DIR="/home/dadarmerconvps/apps/api-staging"
    ENV_FILE="/home/dadarmerconvps/env/api-staging.env"
    SERVICE_NAME="dadarmercon-api-staging"
    HEALTH_PORT="8081"
    ;;
  *)
    echo "❌ Target environment tidak dikenal: '${TARGET_ENV}' (gunakan 'production' atau 'staging')."
    exit 1
    ;;
esac
TARGET="x86_64-unknown-linux-musl"
RELEASE_ID="local-$(date +%Y%m%d%H%M%S)"
RELEASE_DIR="${REMOTE_DIR}/releases/${RELEASE_ID}"

echo "🦀 [DadarMercon API] Building static Linux binary (${TARGET})..."
cd "${BACKEND_DIR}"

if command -v musl-gcc >/dev/null 2>&1; then
  export CC_x86_64_unknown_linux_musl="$(command -v musl-gcc)"
elif [ -x "${HOME}/.local/musl/usr/bin/musl-gcc" ]; then
  export CC_x86_64_unknown_linux_musl="${HOME}/.local/musl/usr/bin/musl-gcc"
else
  echo "❌ musl-gcc tidak ditemukan! Install musl-tools (sudo apt install -y musl-tools) terlebih dahulu."
  exit 1
fi
export CFLAGS_x86_64_unknown_linux_musl="-U_FORTIFY_SOURCE -D_FORTIFY_SOURCE=0"

cargo build --release --target "${TARGET}"

BIN_PATH="target/${TARGET}/release/api"
if ldd "${BIN_PATH}" 2>&1 | grep -q "=> /"; then
  echo "❌ [DadarMercon API] Binary is NOT statically linked!"
  exit 1
fi

echo "📦 [DadarMercon API] Syncing static binary and migrations to ${VPS_HOST}:${RELEASE_DIR}/..."
ssh "${VPS_HOST}" "mkdir -p '${REMOTE_DIR}/shared/uploads' '${RELEASE_DIR}/migrations'"
rsync -az "${BIN_PATH}" "${VPS_HOST}:${RELEASE_DIR}/api.new"
rsync -az --delete migrations/ "${VPS_HOST}:${RELEASE_DIR}/migrations/"

echo "🔄 [DadarMercon API:${TARGET_ENV}] Switching current symlink atomically, running DB migrate+seed, & restarting ${SERVICE_NAME}..."
ssh "${VPS_HOST}" "bash -s" -- "${REMOTE_DIR}" "${RELEASE_DIR}" "${RELEASE_ID}" "${SERVICE_NAME}" "${ENV_FILE}" "${HEALTH_PORT}" <<'EOF'
set -euo pipefail
BASE="$1"
REL="$2"
REL_ID="$3"
SVC="$4"
ENV_FILE="$5"
HEALTH_PORT="$6"
PREV="$(readlink -f "${BASE}/current" 2>/dev/null || true)"

mv "${REL}/api.new" "${REL}/api"
chmod +x "${REL}/api"
rm -rf "${REL}/uploads"
ln -sfn "${BASE}/shared/uploads" "${REL}/uploads"

if [ -f "${ENV_FILE}" ]; then
  ln -sfn "${ENV_FILE}" "${REL}/.env"
fi

ln -sfn "${REL}" "${BASE}/current"
sudo systemctl restart "${SVC}"

OK=0
for _ in $(seq 1 15); do
  if curl -sf "http://127.0.0.1:${HEALTH_PORT}/api/health" >/dev/null; then
    OK=1
    break
  fi
  sleep 2
done

if [ "$OK" -ne 1 ]; then
  echo "❌ Health check failed! Rolling back to ${PREV:-none}..."
  if [ -n "$PREV" ] && [ -d "$PREV" ] && [ "$PREV" != "$REL" ]; then
    ln -sfn "$PREV" "${BASE}/current"
    sudo systemctl restart "${SVC}" || true
  fi
  journalctl -u "${SVC}" -n 40 --no-pager || true
  exit 1
fi

systemctl is-active "${SVC}"
cd "${BASE}/releases"
(ls -1dt */ 2>/dev/null | grep -v "^${REL_ID}/$" || true) | tail -n +3 | xargs -r rm -rf
EOF

echo "✅ [DadarMercon API] Deployed (${RELEASE_ID}) and healthy!"
