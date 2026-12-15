"""Clients construits à partir des connexions Airflow (Admin > Connections).

À utiliser uniquement à l'intérieur d'une tâche Airflow.

Une source dont la connexion n'existe pas est IGNORÉE (tâche « skipped », en rose dans l'UI) :
on active une source en créant sa connexion. Le stockage S3 (SeaweedFS) et Iceberg, eux, sont obligatoires.
"""
import json

import boto3
from airflow.exceptions import AirflowNotFoundException, AirflowSkipException
from airflow.sdk import Connection

from sources.alfresco import ClientAlfresco
from sources.api_json import ClientApiJson
from sources.chirps import ClientChirps
from sources.copernicus import ClientCopernicus
from sources.dhis2 import ClientDhis2
from sources.frappe import ClientFrappe
from sources.ihris import client_ihris as _client_ihris
from sources.msupply import CONNEXION_CONTACT, CONNEXION_UTILISATEUR, ClientMsupply
from sources.open_msupply import ClientOpenMsupply
from sources.openelis import client_openelis as _client_openelis
from sources.openlmis import CLIENT_OAUTH_DEFAUT, ClientOpenLmis
from sources.openmrs import client_openmrs as _client_openmrs
from sources.senaite import ClientSenaite
from sources.worldpop import ClientWorldPop


def connexion_source(conn_id):
    """Connexion d'une source ; si elle n'existe pas, la tâche est ignorée au lieu d'échouer."""
    try:
        return Connection.get(conn_id)
    except AirflowNotFoundException:
        raise AirflowSkipException(f"Connexion « {conn_id} » absente : source non configurée, ignorée.") from None


def client_dhis2():
    """Client DHIS2 : connexion « dhis2 » (Host = URL, Password = jeton d'accès personnel)."""
    conn = connexion_source('dhis2')
    return ClientDhis2(conn.host, conn.password)


def client_senaite():
    """Client SENAITE : connexion « senaite » (Host = adresse du site, Login, Password)."""
    conn = connexion_source('senaite')
    return ClientSenaite(conn.host, conn.login, conn.password)


def client_frappe():
    """Client Frappe HR : connexion « frappe » (Host = URL, Login = clé d'API, Password = secret d'API)."""
    conn = connexion_source('frappe')
    return ClientFrappe(conn.host, conn.login, conn.password)


def client_alfresco():
    """Client Alfresco : connexion « alfresco » (Host = URL du serveur, Login, Password)."""
    conn = connexion_source('alfresco')
    return ClientAlfresco(conn.host, conn.login, conn.password)


def client_openlmis():
    """Client OpenLMIS : connexion « openlmis » (Host, Login, Password).

    Client OAuth dans Extra, sinon les valeurs par défaut d'OpenLMIS :
    {"client_id": "user-client", "client_secret": "changeme"}
    """
    conn = connexion_source('openlmis')
    extra = conn.extra_dejson
    client_oauth = (
        extra.get('client_id', CLIENT_OAUTH_DEFAUT[0]),
        extra.get('client_secret', CLIENT_OAUTH_DEFAUT[1]),
    )
    return ClientOpenLmis(conn.host, conn.login, conn.password, client_oauth=client_oauth)


def client_copernicus():
    """Client Copernicus CDS : connexion « copernicus » (Password = jeton ; Host facultatif)."""
    conn = connexion_source('copernicus')
    return ClientCopernicus(conn.host or None, conn.password)


def client_msupply():
    """Client mSupply, compte CONTACT de magasin : connexion « msupply » (Host, Login, Password)."""
    conn = connexion_source('msupply')
    return ClientMsupply(conn.host, conn.login, conn.password, type_connexion=CONNEXION_CONTACT)


def client_msupply_magasin():
    """Client mSupply, compte UTILISATEUR mSupply : connexion « msupply_magasin » (Host, Login, Password)."""
    conn = connexion_source('msupply_magasin')
    return ClientMsupply(conn.host, conn.login, conn.password, type_connexion=CONNEXION_UTILISATEUR)


def client_open_msupply():
    """Client Open mSupply : connexion « open_msupply » (Host = URL du serveur, Login, Password)."""
    conn = connexion_source('open_msupply')
    return ClientOpenMsupply(conn.host, conn.login, conn.password)


def client_openmrs():
    """Client FHIR OpenMRS/Bahmni : connexion « openmrs » (Host = adresse du serveur, Login, Password).

    Extra facultatif : {"chemin_fhir": "/openmrs/ws/fhir2/R4"} si le serveur est installé ailleurs.
    """
    conn = connexion_source('openmrs')
    chemin = conn.extra_dejson.get('chemin_fhir')
    return _client_openmrs(conn.host, conn.login, conn.password, **({'chemin_fhir': chemin} if chemin else {}))


def client_openelis():
    """Client FHIR OpenELIS : connexion « openelis » (Host = serveur FHIR ; Login/Password ou Extra {"jeton"})."""
    conn = connexion_source('openelis')
    extra = conn.extra_dejson
    options = {'chemin_fhir': extra['chemin_fhir']} if extra.get('chemin_fhir') else {}
    return _client_openelis(conn.host, conn.login, conn.password, jeton=extra.get('jeton'), **options)


def client_ihris():
    """Client FHIR iHRIS : connexion « ihris » (Host = serveur HAPI FHIR ; Login/Password ou Extra {"jeton"})."""
    conn = connexion_source('ihris')
    extra = conn.extra_dejson
    options = {'chemin_fhir': extra['chemin_fhir']} if extra.get('chemin_fhir') else {}
    return _client_ihris(conn.host, conn.login, conn.password, jeton=extra.get('jeton'), **options)


def client_chirps():
    """Client CHIRPS (données publiques) : connexion « chirps », qui active la source (Host facultatif)."""
    conn = connexion_source('chirps')
    return ClientChirps(conn.host or None)


def client_worldpop():
    """Client WorldPop (données publiques) : connexion « worldpop », qui active la source (Host facultatif)."""
    conn = connexion_source('worldpop')
    return ClientWorldPop(conn.host or None)


def cle_earth_engine():
    """Clé JSON du compte de service Earth Engine : connexion « earth_engine » (Password, ou Extra {"cle_json"}).

    Renvoie (clé JSON, projet Google Cloud ou None). Le client est créé dans la tâche
    (import d'earthengine-api seulement là où il sert).
    """
    conn = connexion_source('earth_engine')
    extra = conn.extra_dejson
    cle = extra.get('cle_json') or conn.password
    if isinstance(cle, dict):  # Extra saisi comme objet JSON
        cle = json.dumps(cle)
    return cle, extra.get('projet')


def client_api_json(conn_id, nom):
    """Client REST JSON générique (EIOS, HAYA) : connexion <conn_id>.

    Host = URL de base ; Password = jeton (en-tête Authorization: Bearer, ou Extra {"entete_jeton": "X-API-Key"}) ;
    ou Login + Password en Basic si Extra {"auth": "basic"}.
    """
    conn = connexion_source(conn_id)
    extra = conn.extra_dejson
    if extra.get('auth') == 'basic':
        return ClientApiJson(nom, conn.host, utilisateur=conn.login, mot_de_passe=conn.password)
    return ClientApiJson(nom, conn.host, jeton=conn.password, entete_jeton=extra.get('entete_jeton', 'Authorization'))


def client_s3():
    """Client S3 vers le stockage du data lake (SeaweedFS) : connexion « s3_lake » (Host, Login, Password)."""
    stockage = Connection.get('s3_lake')
    return boto3.client(
        's3',
        endpoint_url=stockage.host,
        aws_access_key_id=stockage.login,
        aws_secret_access_key=stockage.password,
        region_name='us-east-1',
    )


def catalogue_iceberg():
    """Catalogue Iceberg REST (connexion « iceberg_rest », champ Host), fichiers dans SeaweedFS (« s3_lake »).

    PyIceberg est importé ici, et non en haut du fichier, pour ne pas ralentir le chargement des DAG.
    """
    from chargement.iceberg import ouvrir_catalogue

    stockage = Connection.get('s3_lake')
    return ouvrir_catalogue(
        uri=Connection.get('iceberg_rest').host,
        s3_endpoint=stockage.host,
        s3_cle=stockage.login,
        s3_secret=stockage.password,
    )
