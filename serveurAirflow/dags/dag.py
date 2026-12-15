import json
import logging
import tempfile
from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path

from airflow.exceptions import AirflowNotFoundException, AirflowSkipException
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sdk import DAG, Connection, Variable, get_current_context, task, task_group
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import LoadMode, TestBehavior
from cosmos.operators.local import DbtDocsLocalOperator

DBT_PROJET = '/opt/airflow/dbt'
DBT_EXECUTABLE = '/home/airflow/dbt_venv/bin/dbt'
DBT_PROFIL = ProfileConfig(
    profile_name='analytics',
    target_name='dev',
    profiles_yml_filepath=f'{DBT_PROJET}/profiles/profiles.yml',
)

from commun.http import ErreurApi

from outils_airflow.connexions import (
    catalogue_iceberg,
    cle_earth_engine,
    client_alfresco,
    client_api_json,
    client_chirps,
    client_copernicus,
    client_dhis2,
    client_frappe,
    client_ihris,
    client_open_msupply,
    client_openelis,
    client_openlmis,
    client_openmrs,
    client_senaite,
    client_worldpop,
)
from outils_airflow.copie_clickhouse import copier_marts
from outils_airflow.diagramme_dbt import generer_diagramme
from outils_airflow.documentation_dbt import publier_docs
from outils_airflow.stockage_brut import (
    deposer_brut,
    deposer_fichier_brut,
    est_json,
    lire_brut,
    noms_fichiers_bruts,
    source_et_famille,
)
from sources import eios, haya
from sources.copernicus import DELAI_PUBLICATION_JOURS, VARIABLES_DEFAUT, ZONE_TOGO
from sources.earth_engine import FAMILLES_DEFAUT as FAMILLES_EARTH_ENGINE
from sources.frappe import DOCTYPES as DOCTYPES_FRAPPE
from sources.ihris import FAMILLES as FAMILLES_IHRIS
from sources.open_msupply import FAMILLES_PAR_MAGASIN as FAMILLES_OPEN_MSUPPLY
from sources.openelis import FAMILLES as FAMILLES_OPENELIS
from sources.openlmis import FAMILLES as FAMILLES_OPENLMIS
from sources.openmrs import FAMILLES as FAMILLES_OPENMRS
from sources.senaite import FAMILLES as FAMILLES_SENAITE
from sources.worldpop import JEU_DEFAUT as JEU_WORLDPOP

logger = logging.getLogger(__name__)

# Recouvrement de l'extraction incrémentale (fuseaux horaires, saisies tardives) ;
# les doublons éventuels sont retirés ensuite dans dbt (dernière version de chaque uid)
MARGE_INCREMENTALE = timedelta(days=1)
# Documents filtrés sur leur date de CRÉATION (mouvements, factures) : leur statut change encore
# pendant des semaines, on relit donc un mois en arrière
MARGE_STATUTS = timedelta(days=30)
# CHIRPS : nombre maximal de jours téléchargés par run (~15 Mo chacun) ; le reste au run suivant
CHIRPS_JOURS_MAX = 31
# Earth Engine : les composites MODIS (8 et 16 jours) arrivent avec ~2 semaines de retard,
# on relit donc un mois ; premier run : un an d'historique
MARGE_EARTH_ENGINE = timedelta(days=32)
HISTORIQUE_EARTH_ENGINE = timedelta(days=365)

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    # Reprise automatique : une nouvelle tentative, 5 minutes après l'échec
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def envoyer_alerte(context, sujet, contenu_html):
    """Envoie un e-mail d'alerte (sujet et contenu peuvent utiliser les modèles Jinja du contexte).

    Expéditeur : le Login de la connexion « smtp_default ». Destinataires : la variable
    « alerte_emails » (adresses séparées par des virgules), sinon l'expéditeur lui-même.
    Sans connexion « smtp_default », aucune alerte n'est envoyée (simple avertissement dans les logs).
    """
    try:
        expediteur = Connection.get('smtp_default').login
    except AirflowNotFoundException:
        logger.warning("Alerte non envoyée : connexion « smtp_default » absente.")
        return
    SmtpNotifier(
        smtp_conn_id='smtp_default',
        from_email=expediteur,
        to=Variable.get('alerte_emails', default=expediteur),
        subject=sujet,
        html_content=contenu_html,
    )(context)


def alerte_echec(context):
    """Le run du DAG a échoué (un seul e-mail par run, pas un par tâche)."""
    envoyer_alerte(
        context,
        '[Airflow] Échec de {{ dag.dag_id }} ({{ run_id }})',
        '<p>Le run <b>{{ run_id }}</b> du DAG <b>{{ dag.dag_id }}</b> a échoué.</p>'
        '<p>Raison : {{ reason }}</p>'
        '<p>Voir la vue Grid dans Airflow pour les tâches en échec.</p>',
    )


def debut_incremental(marge=MARGE_INCREMENTALE):
    """Début de l'extraction : dernier run réussi moins une marge, ou None au premier run (tout)."""
    dernier_succes = get_current_context().get('prev_start_date_success')
    return dernier_succes - marge if dernier_succes else None


def fenetre_dhis2():
    """Filtre d'extraction DHIS2 (valeurs agrégées, événements) :

    - runs suivants : {'depuis': ...} = dernier run réussi moins la marge (date de MODIFICATION) ;
    - premier chargement : {'debut', 'fin'} = PÉRIODES depuis la variable dhis2_historique_depuis
      jusqu'au 31 décembre de l'année en cours (périodes trimestrielles et annuelles en cours comprises).
      Filtrer ici sur la date de modification manquerait les données anciennes jamais modifiées depuis.
    """
    depuis = debut_incremental()
    if depuis:
        return {'depuis': depuis}
    annee = get_current_context()['dag_run'].run_after.year
    return {'debut': Variable.get('dhis2_historique_depuis', default='2015-01-01'), 'fin': f'{annee}-12-31'}


def depot(source, famille, resultat, nb):
    """Résultat d'une tâche d'extraction : fichier déposé dans le data lake et nombre d'éléments."""
    return {'fichier': deposer_brut(source, famille, resultat), 'nb': nb}


def groupe_fhir(source, familles, fabrique_client, info):
    """Groupe de tâches d'une source FHIR (OpenMRS, OpenELIS, iHRIS) : une tâche par ressource, incrémentale.

    Une ressource que le serveur ne déclare pas (CapabilityStatement) est ignorée, comme un DocType absent
    chez Frappe ; une URL incorrecte, elle, fait échouer la tâche (et part en alerte).
    """

    @task_group(group_id=f'extract_{source}', tooltip=info)
    def groupe():

        @task()
        def extraire_ressource(famille, ressource):
            with fabrique_client() as fhir:
                if not fhir.supporte(ressource):
                    raise AirflowSkipException(f"Ressource FHIR « {ressource} » non proposée par ce serveur")
                resultat = fhir.extraire(ressource, depuis=debut_incremental())
            return depot(source, famille, resultat, len(resultat))

        return [extraire_ressource.override(task_id=famille)(famille, ressource) for famille, ressource in familles.items()]

    return groupe()


def groupe_api_json(source, module):
    """Groupe de tâches d'une API JSON générique (EIOS, HAYA).

    Les familles sont lues dans la variable <module.VARIABLE_POINTS_ACCES> au moment du run :
    une tâche par famille (tâches dynamiques). Sans connexion ou sans variable, le groupe est ignoré.
    """

    @task_group(group_id=f'extract_{source}', tooltip=f'{module.NOM} : une tâche par point d\'accès configuré')
    def groupe():

        @task()
        def points_acces():
            client_api_json(source, module.NOM)  # sans connexion : skipped
            configuration = Variable.get(module.VARIABLE_POINTS_ACCES, default=None)
            if not configuration:
                raise AirflowSkipException(
                    f"Variable « {module.VARIABLE_POINTS_ACCES} » absente : points d'accès {module.NOM} non configurés"
                )
            return sorted(json.loads(configuration))

        @task(map_index_template='{{ famille }}')
        def extraire_famille(famille):
            config = json.loads(Variable.get(module.VARIABLE_POINTS_ACCES))[famille]
            with client_api_json(source, module.NOM) as api:
                resultat = api.extraire(config, depuis=debut_incremental())
            return depot(source, famille, resultat, len(resultat))

        return [extraire_famille.expand(famille=points_acces())]

    return groupe()


def aplatir(extractions):
    """Résultats des tâches d'extraction, à plat : une tâche dynamique (EIOS, HAYA) en renvoie une liste."""
    for extraction in extractions:
        if isinstance(extraction, Sequence) and not isinstance(extraction, (str, bytes, dict)):
            yield from extraction
        else:
            yield extraction


with DAG(
    'data_lake_pipeline',
    default_args=default_args,
    description='Collecte des sources vers le data lake (SeaweedFS + Iceberg), puis transformations',
    schedule='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    on_failure_callback=alerte_echec,
) as dag:

    @task_group(group_id='source', tooltip='Une sous-tâche par source et par famille de données')
    def sources():

        # ---------- DHIS2 ----------
        @task_group(group_id='extract_dhis2', tooltip='Une tâche par famille de données DHIS2')
        def extract_dhis2():

            @task()
            def metadonnees():
                with client_dhis2() as dhis2:
                    resultat = dhis2.extraire_metadonnees()
                return depot('dhis2', 'metadonnees', resultat, {f: len(e) for f, e in resultat.items()})

            @task()
            def valeurs_agregees():
                # Premier run : périodes depuis dhis2_historique_depuis ; ensuite : valeurs saisies,
                # corrigées ou supprimées depuis le dernier run réussi (voir fenetre_dhis2).
                # Jeux de données : variable dhis2_dataset (UID séparés par ;)
                with client_dhis2() as dhis2:
                    resultat = dhis2.extraire_valeurs_agregees(
                        datasets=Variable.get('dhis2_dataset'),
                        ou=Variable.get('dhis2_ou'),
                        **fenetre_dhis2(),
                    )
                return depot('dhis2', 'valeurs_agregees', resultat, len(resultat))

            @task()
            def evenements():
                # Premier run : événements survenus depuis dhis2_historique_depuis ; ensuite : créés,
                # modifiés ou supprimés depuis le dernier run réussi (voir fenetre_dhis2).
                # Programmes : variable dhis2_programme (UID séparés par ;)
                with client_dhis2() as dhis2:
                    resultat = dhis2.extraire_evenements(
                        programmes=Variable.get('dhis2_programme'),
                        ou=Variable.get('dhis2_ou'),
                        **fenetre_dhis2(),
                    )
                return depot('dhis2', 'evenements', resultat, len(resultat))

            @task()
            def entites_suivies():
                # Personnes suivies, avec attributs (données personnelles, pseudonymisées dans dbt)
                # et inscriptions. Incrémental, mêmes variables que les événements.
                depuis = debut_incremental() or Variable.get('dhis2_historique_depuis', default='2015-01-01')
                with client_dhis2() as dhis2:
                    resultat = dhis2.extraire_entites_suivies(
                        programmes=Variable.get('dhis2_programme'),
                        ou=Variable.get('dhis2_ou'),
                        depuis=depuis,
                    )
                return depot('dhis2', 'entites_suivies', resultat, len(resultat))

            # Les familles sont extraites en parallèle
            return [metadonnees(), valeurs_agregees(), evenements(), entites_suivies()]

        # ---------- SENAITE ----------
        @task_group(group_id='extract_senaite', tooltip='Une tâche par famille de données SENAITE')
        def extract_senaite():

            @task()
            def extraire_famille(famille):
                # Incrémental : ce qui a changé depuis le dernier run réussi (tout, au premier run)
                with client_senaite() as senaite:
                    resultat = senaite.extraire(famille, depuis=debut_incremental())
                    print(f"Senaite {famille} : {len(resultat)} éléments extraits")
                return depot('senaite', famille, resultat, len(resultat))

            # Une tâche par famille, nommée d'après la famille (echantillons, analyses...)
            return [extraire_famille.override(task_id=famille)(famille) for famille in FAMILLES_SENAITE]

        # ---------- Frappe HR ----------
        @task_group(group_id='extract_frappe', tooltip='Une tâche par DocType Frappe HR')
        def extract_frappe():

            @task()
            def extraire_doctype(famille, doctype):
                with client_frappe() as frappe:
                    try:
                        resultat = frappe.extraire(doctype, depuis=debut_incremental())
                    except ErreurApi as erreur:
                        if erreur.statut != 404:
                            raise
                        # DocType absent du site (ex. Attendance sans l'application Frappe HR) : ignoré
                        raise AirflowSkipException(f"DocType « {doctype} » absent de ce site Frappe") from None
                return depot('frappe', famille, resultat, len(resultat))

            return [
                extraire_doctype.override(task_id=famille)(famille, doctype)
                for famille, doctype in DOCTYPES_FRAPPE.items()
            ]

        # ---------- Alfresco ----------
        @task_group(group_id='extract_alfresco', tooltip='Métadonnées des documents Alfresco')
        def extract_alfresco():

            @task()
            def documents():
                # Dossier de départ, relatif à Company Home (ex. Sites/sante/documentLibrary) ; vide = tout
                dossier = Variable.get('alfresco_dossier', default=None)
                with client_alfresco() as alfresco:
                    resultat = alfresco.extraire_documents(dossier, depuis=debut_incremental())
                return depot('alfresco', 'documents', resultat, len(resultat))

            return [documents()]

        # ---------- OpenLMIS ----------
        @task_group(group_id='extract_openlmis', tooltip='Une tâche par famille de données OpenLMIS')
        def extract_openlmis():

            @task()
            def extraire_famille(famille):
                with client_openlmis() as lmis:
                    resultat = lmis.extraire(famille, depuis=debut_incremental())
                return depot('openlmis', famille, resultat, len(resultat))

            return [extraire_famille.override(task_id=famille)(famille) for famille in FAMILLES_OPENLMIS]

        # ---------- Copernicus CDS (ERA5-Land) ----------
        @task_group(group_id='extract_copernicus', tooltip='Météo ERA5-Land (fichier NetCDF dans le data lake)')
        def extract_copernicus():

            # Le CDS met les requêtes en file d'attente : on laisse jusqu'à 6 heures
            @task(execution_timeout=timedelta(hours=6))
            def era5_land():
                jour = get_current_context()['dag_run'].run_after.date() - timedelta(days=DELAI_PUBLICATION_JOURS)
                variables = Variable.get('copernicus_variables', default=';'.join(VARIABLES_DEFAUT)).split(';')
                zone = json.loads(Variable.get('copernicus_zone', default=json.dumps(ZONE_TOGO)))
                with tempfile.TemporaryDirectory() as dossier, client_copernicus() as cds:
                    fichier = cds.telecharger_era5_land(jour, variables, zone, Path(dossier) / 'era5_land.nc')
                    chemin = deposer_fichier_brut('copernicus', 'era5_land', fichier)
                return {'fichier': chemin, 'nb': 1, 'jour': jour.isoformat()}

            return [era5_land()]

        # ---------- Open mSupply ----------
        @task_group(group_id='extract_open_msupply', tooltip='Open mSupply (GraphQL), une tâche par famille')
        def extract_open_msupply():

            @task()
            def magasins():
                with client_open_msupply() as oms:
                    resultat = oms.extraire('magasins')
                return depot('open_msupply', 'magasins', resultat, len(resultat))

            @task()
            def extraire_famille(famille):
                # Magasins à extraire : variable « open_msupply_magasins » (id séparés par ;),
                # sinon tous les magasins accessibles au compte
                choisis = Variable.get('open_msupply_magasins', default='')
                marge = MARGE_STATUTS if famille in ('mouvements', 'requisitions') else MARGE_INCREMENTALE
                resultat, refuses = {}, []
                with client_open_msupply() as oms:
                    ids = [i.strip() for i in choisis.split(';') if i.strip()] or [
                        magasin['id'] for magasin in oms.magasins_accessibles()
                    ]
                    for id_magasin in ids:
                        try:
                            # Un résultat par magasin : {id_magasin: [éléments]} (le magasin devient _sous_type)
                            resultat[id_magasin] = oms.extraire(famille, store_id=id_magasin, depuis=debut_incremental(marge))
                        except ErreurApi as erreur:
                            if erreur.statut != 403:
                                raise
                            refuses.append(id_magasin)  # magasin visible mais sans droit de lecture
                if refuses:
                    logger.warning("Open mSupply %s : accès refusé aux magasins %s", famille, refuses)
                if not resultat:
                    raise RuntimeError(f"Open mSupply {famille} : aucun magasin lisible (refusés : {refuses})")
                return depot('open_msupply', famille, resultat, {i: len(e) for i, e in resultat.items()})

            return [
                magasins(),
                *(extraire_famille.override(task_id=famille)(famille) for famille in sorted(FAMILLES_OPEN_MSUPPLY)),
            ]

        # ---------- OpenMRS / Bahmni, OpenELIS, iHRIS (FHIR R4) ----------
        def extract_openmrs():
            return groupe_fhir('openmrs', FAMILLES_OPENMRS, client_openmrs, 'Dossier patient OpenMRS/Bahmni (FHIR R4)')

        def extract_openelis():
            return groupe_fhir('openelis', FAMILLES_OPENELIS, client_openelis, 'Laboratoire OpenELIS Global (FHIR R4)')

        def extract_ihris():
            return groupe_fhir('ihris', FAMILLES_IHRIS, client_ihris, 'Ressources humaines iHRIS (FHIR R4)')

        # ---------- CHIRPS (précipitations quotidiennes) ----------
        @task_group(group_id='extract_chirps', tooltip='Précipitations CHIRPS v3 (GeoTIFF quotidiens dans le data lake)')
        def extract_chirps():

            # Les jours sont publiés par lots, avec plusieurs semaines de retard : on télécharge
            # les jours publiés qui ne sont pas encore dans le data lake (au plus CHIRPS_JOURS_MAX par run)
            @task(execution_timeout=timedelta(hours=2))
            def precipitations():
                fin = get_current_context()['dag_run'].run_after.date()
                debut = datetime.strptime(Variable.get('chirps_debut', default=f'{fin.year}-01-01'), '%Y-%m-%d').date()
                deja = noms_fichiers_bruts('chirps', 'precipitations')
                with client_chirps() as chirps:
                    publies = [j for annee in range(debut.year, fin.year + 1) for j in chirps.jours_publies(annee)]
                    a_faire = [j for j in publies if debut <= j <= fin and f'chirps_{j.isoformat()}' not in deja]
                    if not a_faire:
                        raise AirflowSkipException(f"CHIRPS : aucun nouveau jour publié (dernier : {max(publies, default='aucun')})")
                    a_faire = a_faire[:CHIRPS_JOURS_MAX]
                    with tempfile.TemporaryDirectory() as dossier:
                        for jour in a_faire:
                            fichier = chirps.telecharger_jour(jour, Path(dossier) / f'chirps_{jour.isoformat()}.tif')
                            chemin = deposer_fichier_brut('chirps', 'precipitations', fichier, nom=fichier.stem)
                            fichier.unlink()
                return {'fichier': chemin, 'nb': len(a_faire), 'jours': [a_faire[0].isoformat(), a_faire[-1].isoformat()]}

            return [precipitations()]

        # ---------- WorldPop (population maillée, annuelle) ----------
        @task_group(group_id='extract_worldpop', tooltip='Population WorldPop 100 m (GeoTIFF annuel dans le data lake)')
        def extract_worldpop():

            @task(execution_timeout=timedelta(hours=1))
            def population():
                annee = int(Variable.get('worldpop_annee', default=get_current_context()['dag_run'].run_after.year))
                pays = Variable.get('worldpop_pays', default='TGO')
                jeu = Variable.get('worldpop_jeu', default=JEU_WORLDPOP)
                nom = f'population_{pays.lower()}_{annee}'
                if nom in noms_fichiers_bruts('worldpop', 'population'):
                    raise AirflowSkipException(f"WorldPop {pays} {annee} déjà dans le data lake")
                with client_worldpop() as worldpop:
                    fichiers = worldpop.fichiers(pays, jeu)
                    if annee not in fichiers:
                        raise AirflowSkipException(f"WorldPop {jeu} : pas de données {pays} {annee} (années : {sorted(fichiers)})")
                    with tempfile.TemporaryDirectory() as dossier:
                        fichier = worldpop.telecharger(fichiers[annee], Path(dossier) / f'{nom}.tif')
                        chemin = deposer_fichier_brut('worldpop', 'population', fichier, nom=nom)
                return {'fichier': chemin, 'nb': 1, 'annee': annee, 'pays': pays}

            return [population()]

        # ---------- Google Earth Engine (statistiques satellite par zone) ----------
        @task_group(group_id='extract_earth_engine', tooltip='Earth Engine : moyenne sur la zone, image par image')
        def extract_earth_engine():

            @task(execution_timeout=timedelta(hours=1))
            def statistiques(famille):
                from sources.earth_engine import ClientEarthEngine  # earthengine-api importé seulement ici

                cle, projet = cle_earth_engine()  # sans connexion : skipped
                familles = json.loads(Variable.get('gee_familles', default=json.dumps(FAMILLES_EARTH_ENGINE)))
                if famille not in familles:
                    raise AirflowSkipException(f"Famille Earth Engine « {famille} » retirée de la variable gee_familles")
                zone = json.loads(Variable.get('gee_zone', default=json.dumps(ZONE_TOGO)))
                fin = get_current_context()['dag_run'].run_after
                debut = debut_incremental(MARGE_EARTH_ENGINE) or fin - HISTORIQUE_EARTH_ENGINE
                with ClientEarthEngine(cle, projet=projet) as gee:
                    resultat = gee.statistiques(familles[famille], zone, debut.date(), fin.date())
                return depot('earth_engine', famille, resultat, len(resultat))

            return [statistiques.override(task_id=famille)(famille) for famille in FAMILLES_EARTH_ENGINE]

        # ---------- EIOS (OMS) et HAYA : API JSON configurées par variable ----------
        def extract_eios():
            return groupe_api_json('eios', eios)

        def extract_haya():
            return groupe_api_json('haya', haya)

        return [
            *extract_dhis2(),
            *extract_senaite(),
            *extract_frappe(),
            *extract_alfresco(),
            *extract_openlmis(),
            *extract_copernicus(),
            *extract_open_msupply(),
            *extract_openmrs(),
            *extract_openelis(),
            *extract_ihris(),
            *extract_chirps(),
            *extract_worldpop(),
            *extract_earth_engine(),
            *extract_eios(),
            *extract_haya(),
        ]

    # all_done : on charge ce qui a été extrait, même si une autre source a échoué ou est ignorée
    @task(trigger_rule='all_done')
    def chargement(extractions):
        """Charge chaque fichier JSON du bucket raw dans sa table Iceberg : raw_<source>.<famille>.

        Les fichiers non JSON (NetCDF de Copernicus) restent dans le bucket raw. Une source
        indisponible ne bloque pas le pipeline : ses extractions en échec sont signalées dans les logs,
        le reste est chargé et dbt tourne. La tâche n'échoue que si aucune extraction n'a abouti.
        """
        contexte = get_current_context()
        run_id = contexte['dag_run'].run_id
        extractions = list(aplatir(extractions))  # les tâches dynamiques (EIOS, HAYA) renvoient une liste
        a_charger = [e for e in extractions if e and est_json(e['fichier'])]

        chargements = []
        if a_charger:
            from chargement.iceberg import charger_brut

            catalogue = catalogue_iceberg()
            for extraction in a_charger:
                source, famille = source_et_famille(extraction['fichier'])
                nb_lignes = charger_brut(
                    catalogue,
                    source,
                    famille,
                    lire_brut(extraction['fichier']),
                    run_id=run_id,
                    fichier=extraction['fichier'],
                )
                chargements.append({'table': f'iceberg.raw_{source}.{famille}', 'nb_lignes': nb_lignes})

        etats = contexte['ti'].get_task_states(dag_id=dag.dag_id, task_group_id='source', run_ids=[run_id])
        echecs = sorted(t for t, etat in etats.get(run_id, {}).items() if etat in ('failed', 'upstream_failed'))
        if echecs:
            logger.warning(
                "%d extraction(s) en échec, ignorée(s) pour ce run : %s", len(echecs), ', '.join(echecs)
            )
            # Le run continue (dbt tourne sur ce qui a été chargé), mais on prévient : sinon une source
            # en panne passerait inaperçue tant que dbt réussit
            liste = ''.join(f'<li>{tache}</li>' for tache in echecs)
            envoyer_alerte(
                contexte,
                f'[Airflow] {len(echecs)} extraction(s) en échec ({{{{ run_id }}}})',
                f'<p>Run <b>{{{{ run_id }}}}</b> du DAG <b>{{{{ dag.dag_id }}}}</b> : ces extractions ont échoué '
                f'après toutes leurs tentatives. Le reste a été chargé et dbt continue.</p><ul>{liste}</ul>',
            )
        # Plus rien d'utile à transformer : on échoue pour que l'alerte parte
        if not chargements and not any(e for e in extractions if e):
            raise RuntimeError(f"Aucune extraction n'a abouti : {', '.join(echecs) or 'aucune tâche'}")
        logger.info("%d table(s) chargée(s) : %s", len(chargements), chargements)
        return {'chargements': chargements, 'extractions_en_echec': echecs}

    transformation = DbtTaskGroup(
        group_id='transformation',
        project_config=ProjectConfig(DBT_PROJET, install_dbt_deps=False),
        profile_config=DBT_PROFIL,
        execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            test_behavior=TestBehavior.AFTER_EACH,
            # Tests « relationships » (fait -> dimension) : une tâche à part, lancée une fois les DEUX modèles
            # construits. Sinon le test partirait avec le fait, parfois avant la dimension (ex. dim_patient).
            should_detach_multiple_parents_tests=True,
        ),
    )

    # Documentation dbt (dbt docs generate), visible dans Airflow : Browse > Documentation dbt.
    # all_done : la doc est régénérée même si un modèle ou un test a échoué (elle décrit le projet,
    # pas le résultat du run).
    documentation_dbt = DbtDocsLocalOperator(
        task_id='documentation_dbt',
        project_dir=DBT_PROJET,
        profile_config=DBT_PROFIL,
        dbt_executable_path=DBT_EXECUTABLE,
        install_deps=False,
        callback=publier_docs,
        trigger_rule='all_done',
    )

    @task()
    def diagramme_marts():
        """Diagramme du modèle en étoile (dbterd) : diagrammes/modele_etoile.md et .dbml dans le projet."""
        return {'nb_liens': generer_diagramme(get_current_context()['ds'])}

    # Copie des marts dans ClickHouse : après documentation_dbt, qui publie manifest.json
    @task(execution_timeout=timedelta(hours=1))
    def copie_clickhouse():
        """Copie des marts dans ClickHouse (base entrepot), pour Superset et CH-UI."""
        return copier_marts()

    chargement(sources()) >> transformation >> documentation_dbt >> [diagramme_marts(), copie_clickhouse()]