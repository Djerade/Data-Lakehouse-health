#!/bin/bash
# Installe un OpenELIS Global 2 de TEST à partir du dépôt officiel (github.com/DIGI-UW/OpenELIS-Global-2),
# comme openlmis/installer.sh. Le pipeline lit le serveur FHIR d'OpenELIS (« external-fhir-api », HAPI FHIR).
#
# ATTENTION : ~6 conteneurs (dont 2 Java), prévoir 4 Go de RAM libres. Arrêter OpenLMIS pendant l'essai.
#
# Lancement (depuis ce dossier) : bash installer.sh
# Ports (8080, 80, 443... sont déjà pris sur cette machine) :
#   serveur FHIR  : http://localhost:8093/fhir      <- lu par Airflow
#   application   : https://localhost:8449          (interface OpenELIS, compte admin / adminADMIN!)
# Données de test : python3 ../fhir_test/injecter_fhir.py --profil openelis --url http://localhost:8093/fhir
# Arrêt           : cd distro && docker compose down     (ajouter -v pour effacer les données)
#
# Connexion Airflow « openelis » : Host http://host.docker.internal:8093 (ni Login ni Password)
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -d distro ]; then
  git clone --depth 1 --branch develop https://github.com/DIGI-UW/OpenELIS-Global-2.git distro
fi
cd distro

# .env : mots de passe de TEST (base locale uniquement) et ports libres
if [ ! -f .env ]; then
  cp .env.example .env
fi
regler() {  # regler CLE VALEUR : remplace ou ajoute CLE=VALEUR dans .env
  if grep -q "^$1=" .env; then sed -i "s|^$1=.*|$1=$2|" .env; else echo "$1=$2" >> .env; fi
}
regler OE_DB_PASSWORD clinlims
regler ADMIN_PASSWORD adminADMIN!
regler POSTGRES_PASSWORD postgres
regler OE_FHIR_HTTP_PORT 8093
regler OE_FHIR_HTTPS_PORT 8448
regler OE_WEBAPP_HTTP_PORT 8096
regler OE_WEBAPP_HTTPS_PORT 8447
regler OE_HTTP_PORT 8097
regler OE_HTTPS_PORT 8449

# Mot de passe du premier compte administrateur (lu seulement si aucun administrateur n'existe)
mkdir -p secrets
[ -f secrets/initial-admin-password ] || echo 'adminADMIN!' > secrets/initial-admin-password

docker compose pull
docker compose up -d

echo
echo "OpenELIS démarre (5 à 10 minutes). Suivi : docker logs -f external-fhir-api"
echo "Serveur FHIR : http://localhost:8093/fhir/metadata   (répond quand il est prêt)"
echo "Ensuite : python3 ../fhir_test/injecter_fhir.py --profil openelis --url http://localhost:8093/fhir"
