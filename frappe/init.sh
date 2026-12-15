#!/bin/bash
# Installation de Frappe + ERPNext + HRMS au premier démarrage (script officiel de frappe/hrms),
# puis simple démarrage les fois suivantes.
set -e

cd /home/frappe
export PATH="${NVM_DIR}/versions/node/v${NODE_VERSION_DEVELOP}/bin/:${PATH}"

if [ -d "/home/frappe/frappe-bench/apps/hrms" ]; then
    echo "Installation déjà faite : démarrage"
    cd frappe-bench
    exec bench start
fi

echo "Première installation de Frappe HR (15 à 30 minutes)..."
bench init --skip-redis-config-generation frappe-bench
cd frappe-bench

# Utiliser les conteneurs MariaDB et Redis plutôt que localhost
bench set-mariadb-host mariadb
bench set-redis-cache-host redis://redis:6379
bench set-redis-queue-host redis://redis:6379
bench set-redis-socketio-host redis://redis:6379

# Redis et le rechargement à chaud ne tournent pas dans ce conteneur
sed -i '/redis/d' ./Procfile
sed -i '/watch/d' ./Procfile

bench get-app erpnext
bench get-app hrms

bench new-site hrms.localhost \
  --force \
  --mariadb-root-password 123 \
  --admin-password admin \
  --no-mariadb-socket

bench --site hrms.localhost install-app hrms
bench --site hrms.localhost set-config developer_mode 1
bench --site hrms.localhost enable-scheduler
bench --site hrms.localhost clear-cache
# Site par défaut : répond quel que soit le nom d'hôte (localhost:8087, host.docker.internal:8087...)
bench use hrms.localhost

exec bench start
