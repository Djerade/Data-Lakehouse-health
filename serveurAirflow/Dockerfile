FROM apache/airflow:3.1.3

# Cosmos dans Airflow (on fixe la version d'Airflow pour que pip ne la change pas)
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "astronomer-cosmos>=1.10"

# PyIceberg : chargement des données brutes dans Iceberg (catalogue REST + SeaweedFS)
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "pyiceberg==0.10.0"

# cdsapi : téléchargement des données Copernicus CDS (ERA5-Land)
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "cdsapi>=0.7.7"

# earthengine-api : statistiques satellite Google Earth Engine (NDVI, température de surface)
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "earthengine-api>=1.0"

# Provider Trino : DAG de maintenance des tables Iceberg (maintenance_iceberg.py)
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "apache-airflow-providers-trino"

# dbt dans un environnement Python séparé pour éviter les conflits avec Airflow
RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-core==1.8.3" "dbt-trino==1.8.5"

# dbterd : diagramme du modèle en étoile des marts (tâche diagramme_marts du DAG), lui aussi à part
RUN python -m venv /home/airflow/dbterd_venv \
 && /home/airflow/dbterd_venv/bin/pip install --no-cache-dir "dbterd==1.35.2"
