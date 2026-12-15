#!/bin/bash
# Installe un OpenLMIS v3 de TEST, avec les données de démonstration officielles
# (établissements, programmes, produits, réquisitions...), à partir de la distribution de
# référence (github.com/OpenLMIS/openlmis-ref-distro).
#
# ATTENTION : ~20 conteneurs Java, prévoir 8 Go de RAM libres. Arrêter Trino et les autres
# sources de test pendant l'essai si la machine est juste.
#
# Lancement (depuis ce dossier) : bash installer.sh
# Interface : http://<IP de la machine>:8089    Compte : administrator / password
# Arrêt     : cd distro && docker compose down     (ajouter -v pour effacer les données)
set -euo pipefail
cd "$(dirname "$0")"

PORT=8089

# OpenLMIS refuse « localhost » : chaque conteneur doit joindre la passerelle par une vraie adresse
IP=$(hostname -I | awk '{print $1}')
if [ -z "$IP" ]; then
  echo "Impossible de trouver l'adresse IP de la machine." >&2
  exit 1
fi

if [ ! -d distro ]; then
  git clone --depth 1 https://github.com/OpenLMIS/openlmis-ref-distro.git distro
fi

cd distro
cp settings-sample.env settings.env
sed -i \
  -e "s|^BASE_URL=.*|BASE_URL=http://${IP}:${PORT}|" \
  -e "s|^PUBLIC_URL=.*|PUBLIC_URL=http://${IP}:${PORT}|" \
  -e "s|^VIRTUAL_HOST=.*|VIRTUAL_HOST=${IP}|" \
  settings.env
grep -q '^spring_profiles_active=' settings.env || echo 'spring_profiles_active=demo-data' >> settings.env

# Port de la passerelle (80 est déjà pris sur cette machine)
grep -q '^OL_HTTP_PORT=' .env && sed -i "s|^OL_HTTP_PORT=.*|OL_HTTP_PORT=${PORT}|" .env || echo "OL_HTTP_PORT=${PORT}" >> .env

# Retire la publication du port PostgreSQL 5432 (déjà pris sur cette machine)
cp ../docker-compose.override.yml .

docker compose pull
docker compose up -d

echo
echo "OpenLMIS démarre (5 à 15 minutes). Suivi : docker stats   (une erreur 502 = encore en démarrage)"
echo "Interface : http://${IP}:${PORT}   Compte : administrator / password"
echo "Connexion Airflow « openlmis » : Host http://${IP}:${PORT}, Login administrator, Password password"
