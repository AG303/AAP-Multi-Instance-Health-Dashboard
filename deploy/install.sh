#!/usr/bin/env bash
# install.sh - install the AAP multi-instance health dashboard on a Linux web server (RHEL 8/9,
# Rocky, Alma, Fedora, Ubuntu, Debian). Idempotent: re-run to upgrade the script; existing config,
# tokens and the generated site are never overwritten.
#
#   sudo ./deploy/install.sh                       # cron schedule (default)
#   sudo ./deploy/install.sh --scheduler systemd   # systemd timer instead of cron
#   sudo ./deploy/install.sh --scheduler none      # install only; trigger runs yourself
#   sudo ./deploy/install.sh --web nginx|apache    # also drop in the web server snippet
#
# Layout
#   /opt/aap-health/aap_health_dashboard.py, bin/aap-health-run   code (root-owned, read-only)
#   /etc/aap-health/environments.json                            the four instances (URLs, tiers)
#   /etc/aap-health/aap-health.env                               tokens as AAP_<NAME>_TOKEN=... (0600)
#   /etc/aap-health/tokens/<name>.token                          optional: one token file per instance
#   /var/www/aap-health/                                         generated site (served by the web server)
#   /var/log/aap-health/                                         run logs (30 days)
set -euo pipefail

SCHEDULER=cron
WEB=""
RUN_USER=aaphealth
APP_DIR=/opt/aap-health
CONF_DIR=/etc/aap-health
OUT=/var/www/aap-health
LOG_DIR=/var/log/aap-health
SRC="$(cd "$(dirname "$0")/.." && pwd)"

while [ $# -gt 0 ]; do
  case "$1" in
    --scheduler) SCHEDULER="$2"; shift 2 ;;
    --web) WEB="$2"; shift 2 ;;
    --user) RUN_USER="$2"; shift 2 ;;
    -h|--help) sed -n '2,20p' "$0"; exit 0 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
[ "$(id -u)" -eq 0 ] || { echo "run as root (sudo)" >&2; exit 2; }
command -v python3 >/dev/null || { echo "python3 (3.9+) is required" >&2; exit 2; }
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 9) else 1)' || {
  echo "python3 must be 3.9 or newer" >&2; exit 2; }

echo "== service user $RUN_USER"
if ! id "$RUN_USER" >/dev/null 2>&1; then
  useradd --system --home-dir "$APP_DIR" --shell /sbin/nologin "$RUN_USER" 2>/dev/null ||
    useradd --system --home-dir "$APP_DIR" --shell /usr/sbin/nologin "$RUN_USER"
fi

echo "== code -> $APP_DIR"
install -d -m 0755 -o root -g root "$APP_DIR" "$APP_DIR/bin"
install -m 0755 -o root -g root "$SRC/aap_health_dashboard.py" "$APP_DIR/aap_health_dashboard.py"
install -m 0755 -o root -g root "$SRC/bin/aap-health-run" "$APP_DIR/bin/aap-health-run"
# Metric collectors (part of this repository; imported by aap_health_dashboard.py on every run)
install -d -m 0755 -o root -g root "$APP_DIR/collectors"
find "$APP_DIR/collectors" -mindepth 1 -maxdepth 1 \( -name '*.py' -o -name '*.pyc' -o -name '__pycache__' \) \
  -exec rm -rf {} +
for f in "$SRC"/collectors/*.py; do
  install -m 0644 -o root -g root "$f" "$APP_DIR/collectors/$(basename "$f")"
done
# Self-check: the installed copy must import using only its own files and the standard library.
if ! v="$(python3 -I -B "$APP_DIR/aap_health_dashboard.py" --version)"; then
  echo "ERROR: $APP_DIR/aap_health_dashboard.py failed to start (collectors/ incomplete?)" >&2
  exit 1
fi
echo "   aap_health_dashboard.py $v with collectors: $(cd "$APP_DIR/collectors" && ls ./*.py | tr '\n' ' ')"

echo "== config -> $CONF_DIR"
install -d -m 0750 -o root -g "$RUN_USER" "$CONF_DIR"
install -d -m 0750 -o "$RUN_USER" -g "$RUN_USER" "$CONF_DIR/tokens"
if [ ! -f "$CONF_DIR/environments.json" ]; then
  install -m 0640 -o root -g "$RUN_USER" "$SRC/environments.example.json" "$CONF_DIR/environments.json"
  echo "   created $CONF_DIR/environments.json - edit the four aap_url values"
fi
if [ ! -f "$CONF_DIR/aap-health.env" ]; then
  install -m 0600 -o "$RUN_USER" -g "$RUN_USER" "$SRC/deploy/aap-health.env.example" "$CONF_DIR/aap-health.env"
  echo "   created $CONF_DIR/aap-health.env - add one read-only token per instance"
fi

echo "== site -> $OUT, logs -> $LOG_DIR"
install -d -m 0755 -o "$RUN_USER" -g "$RUN_USER" "$OUT"
install -d -m 0750 -o "$RUN_USER" -g "$RUN_USER" "$LOG_DIR"
if command -v restorecon >/dev/null 2>&1; then
  restorecon -R "$OUT" "$APP_DIR" "$CONF_DIR" "$LOG_DIR" || true   # SELinux: /var/www -> httpd_sys_content_t
fi

case "$SCHEDULER" in
  cron)
    install -m 0644 -o root -g root "$SRC/deploy/cron/aap-health-dashboard.cron" /etc/cron.d/aap-health-dashboard
    sed -i "s/ aaphealth / $RUN_USER /" /etc/cron.d/aap-health-dashboard
    if systemctl list-unit-files aap-health-dashboard.timer >/dev/null 2>&1; then
      systemctl disable --now aap-health-dashboard.timer >/dev/null 2>&1 || true
    fi
    echo "== cron: /etc/cron.d/aap-health-dashboard (23:00 America/Chicago)" ;;
  systemd)
    install -m 0644 "$SRC/deploy/systemd/aap-health-dashboard.service" /etc/systemd/system/
    install -m 0644 "$SRC/deploy/systemd/aap-health-dashboard.timer" /etc/systemd/system/
    sed -i "s/^User=aaphealth/User=$RUN_USER/; s/^Group=aaphealth/Group=$RUN_USER/" \
      /etc/systemd/system/aap-health-dashboard.service
    rm -f /etc/cron.d/aap-health-dashboard
    systemctl daemon-reload
    systemctl enable --now aap-health-dashboard.timer
    echo "== systemd: aap-health-dashboard.timer enabled" ;;
  none) echo "== no schedule installed" ;;
  *) echo "unknown scheduler $SCHEDULER (cron|systemd|none)" >&2; exit 2 ;;
esac

case "$WEB" in
  nginx) [ -d /etc/nginx/conf.d ] || { echo "nginx is not installed (/etc/nginx/conf.d missing)" >&2; exit 2; }
         install -m 0644 "$SRC/deploy/web/nginx-aap-health.conf" /etc/nginx/conf.d/aap-health.conf
         echo "== nginx: edit server_name/certificates in /etc/nginx/conf.d/aap-health.conf, then nginx -t && systemctl reload nginx" ;;
  apache) d=/etc/httpd/conf.d; [ -d "$d" ] || d=/etc/apache2/conf-enabled
          [ -d "$d" ] || { echo "Apache httpd is not installed" >&2; exit 2; }
          install -m 0644 "$SRC/deploy/web/apache-aap-health.conf" "$d/aap-health.conf"
          echo "== apache: $d/aap-health.conf (needs mod_headers), then apachectl configtest && reload" ;;
  "") ;;
  *) echo "unknown web server $WEB (nginx|apache)" >&2; exit 2 ;;
esac

echo
echo "Next:"
echo "  1. sudoedit $CONF_DIR/environments.json      # the four aap_url values, CA bundle"
echo "  2. sudoedit $CONF_DIR/aap-health.env         # AAP_TEST_TOKEN, AAP_QA_TOKEN, AAP_PROD_WARREN_TOKEN, AAP_PROD_MILFORD_TOKEN"
echo "  3. sudo $APP_DIR/bin/aap-health-run --check-config"
echo "  4. sudo $APP_DIR/bin/aap-health-run          # first run; then browse to the web server"
