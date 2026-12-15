# Modèle en étoile des marts

Généré automatiquement par dbterd (DAG data_lake_pipeline, run du 2026-12-14). Ne pas modifier à la main : les liens viennent des tests `relationships` de `dbt/models/marts/*/_*.yml`.

```mermaid
erDiagram
  "DIM_AGENT" {
    varchar systeme
    varchar id_agent
    varchar sexe
    bigint annee_naissance
    boolean est_actif
    varchar poste
    varchar categorie
    date date_embauche
    varchar id_site_systeme
    varchar uid_dhis2
    varchar etablissement
    varchar region
    varchar district
  }
  "DIM_DATE" {
    date date_jour
    bigint annee
    bigint trimestre
    bigint mois
    bigint semaine_iso
    bigint annee_semaine_iso
    bigint jour_semaine
    date debut_mois
    varchar periode_dhis2_mois
    varchar periode_dhis2_trimestre
    varchar periode_dhis2_semaine
  }
  "DIM_ETABLISSEMENT" {
    varchar uid_dhis2
    varchar nom
    varchar code
    integer niveau
    varchar uid_parent
    varchar uid_niveau_2
    varchar region
    varchar uid_niveau_3
    varchar district
    date date_ouverture
    date date_fermeture
    boolean est_ouvert
  }
  "DIM_PATIENT" {
    varchar systeme
    varchar id_patient
    varchar sexe
    bigint annee_naissance
    varchar region_residence
    varchar district_residence
  }
  "DIM_PRODUIT" {
    varchar systeme
    varchar id_produit_systeme
    varchar code_systeme
    varchar nom
    varchar unite
    varchar code_produit
    varchar methode
  }
  "FCT_CLIMAT_MENSUEL" {
    date mois
    varchar zone
    double ndvi_moyen
    double temperature_surface_moyenne_c
    double temperature_surface_max_c
    bigint nb_mesures
  }
  "FCT_CONGES" {
    varchar id_conge
    varchar id_agent
    varchar type_conge
    date debut
    date fin
    double nb_jours
    varchar statut
    date demande_le
    varchar uid_dhis2
    varchar etablissement
    varchar region
    varchar district
  }
  "FCT_CONSULTATIONS" {
    varchar id_rencontre
    varchar id_visite
    varchar id_patient
    varchar sexe
    bigint age_annees
    varchar tranche_age
    varchar type_rencontre
    varchar statut
    date date_consultation
    timestamp(6)-with-time-zone debut_le
    varchar site_openmrs
    varchar uid_dhis2
    varchar etablissement
    varchar region
    varchar district
  }
  "FCT_DELAIS_RENDU" {
    date mois
    varchar systeme
    varchar uid_dhis2
    varchar etablissement
    varchar region
    varchar district
    varchar code_analyse
    varchar analyse
    bigint nb_resultats
    bigint nb_avec_delai
    decimal(26,6) delai_moyen_heures
    real delai_median_heures
    real delai_p90_heures
    bigint nb_rendus_24h
  }
  "FCT_DIAGNOSTICS" {
    varchar id_condition
    varchar id_patient
    varchar id_rencontre
    varchar code_diagnostic
    varchar diagnostic
    varchar statut_clinique
    varchar statut_verification
    date date_diagnostic
    varchar sexe
    bigint age_annees
    varchar uid_dhis2
    varchar region
    varchar district
  }
  "FCT_DOCUMENTS" {
    timestamp(6)-with-time-zone mois
    varchar dossier
    varchar format
    bigint nb_documents
    decimal(29,9) taille_mo
  }
  "FCT_EFFECTIFS" {
    varchar systeme
    varchar uid_dhis2
    varchar etablissement
    varchar region
    varchar district
    varchar poste
    varchar categorie
    varchar sexe
    bigint nb_agents
  }
  "FCT_EVENEMENTS_QUOTIDIENS" {
    date date_evenement
    varchar uid_programme
    varchar uid_dhis2
    varchar region
    varchar district
    varchar statut
    bigint nb_evenements
  }
  "FCT_INDICATEURS" {
    varchar uid_donnee
    varchar donnee
    varchar uid_combinaison
    varchar combinaison
    varchar uid_combinaison_attribut
    varchar periode
    varchar type_periode
    date debut_periode
    varchar uid_dhis2
    varchar etablissement
    varchar region
    varchar district
    double valeur
  }
  "FCT_MOUVEMENTS" {
    varchar systeme
    varchar id_ligne
    varchar id_mouvement
    varchar type_mouvement
    varchar statut
    date date_mouvement
    varchar id_site_systeme
    varchar uid_dhis2
    varchar etablissement
    varchar region
    varchar district
    varchar id_produit_systeme
    varchar code_produit
    varchar produit
    varchar lot
    integer sens
    double nb_unites
    double quantite_signee
    double montant_ttc
  }
  "FCT_PRESCRIPTIONS" {
    varchar id_prescription
    varchar id_patient
    varchar id_rencontre
    varchar id_medicament
    varchar medicament
    varchar statut
    varchar intention
    date date_prescription
    varchar uid_dhis2
    varchar region
    varchar district
  }
  "FCT_PRESENCES_MENSUELLES" {
    date mois
    varchar id_agent
    varchar uid_dhis2
    varchar etablissement
    varchar statut
    bigint nb_jours
  }
  "FCT_REQUISITIONS" {
    varchar systeme
    varchar id_requisition
    varchar programme
    varchar statut
    boolean est_urgente
    date debut_periode
    date fin_periode
    date date_creation
    varchar id_site_systeme
    varchar uid_dhis2
    varchar etablissement
    varchar region
    varchar district
  }
  "FCT_RESULTATS" {
    varchar systeme
    varchar id_resultat
    varchar id_echantillon
    varchar id_patient
    varchar code_analyse
    varchar analyse
    varchar type_echantillon
    varchar valeur_texte
    double valeur_numerique
    varchar unite
    varchar statut
    varchar statut_commun
    timestamp(6)-with-time-zone recu_le
    timestamp(6)-with-time-zone resultat_le
    timestamp(6)-with-time-zone valide_le
    date date_resultat
    decimal(26,6) delai_rendu_heures
    varchar uid_dhis2
    varchar etablissement
    varchar region
    varchar district
  }
  "FCT_STOCK" {
    varchar systeme
    varchar id_site_systeme
    varchar uid_dhis2
    varchar etablissement
    varchar region
    varchar district
    varchar id_produit_systeme
    varchar code_produit
    varchar produit
    bigint nb_lots
    double unites_disponibles
    double unites_total
    double unites_perimees
    double unites_perimant_90j
    date prochaine_peremption
    double valeur_stock
    timestamp(6)-with-time-zone photographie_le
  }
  "PONT_ETABLISSEMENT_SYSTEME" {
    varchar systeme
    varchar id_systeme
    varchar uid_dhis2
    varchar methode
    varchar etablissement
    varchar region
    varchar district
  }
  "SITES_NON_RACCORDES" {
    varchar systeme
    varchar id_systeme
    varchar code
    varchar nom
  }
  "DIM_AGENT" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_CONGES" }|--|| "DIM_AGENT": id_agent
  "FCT_CONGES" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_CONSULTATIONS" }|--|| "DIM_DATE": date_jour--date_consultation
  "FCT_CONSULTATIONS" }|--|| "DIM_PATIENT": id_patient
  "FCT_CONSULTATIONS" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_DELAIS_RENDU" }|--|| "DIM_DATE": date_jour--mois
  "FCT_DELAIS_RENDU" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_DIAGNOSTICS" }|--|| "DIM_DATE": date_jour--date_diagnostic
  "FCT_DIAGNOSTICS" }|--|| "DIM_PATIENT": id_patient
  "FCT_DIAGNOSTICS" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_EFFECTIFS" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_EVENEMENTS_QUOTIDIENS" }|--|| "DIM_DATE": date_jour--date_evenement
  "FCT_EVENEMENTS_QUOTIDIENS" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_INDICATEURS" }|--|| "DIM_DATE": date_jour--debut_periode
  "FCT_INDICATEURS" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_MOUVEMENTS" }|--|| "DIM_DATE": date_jour--date_mouvement
  "FCT_MOUVEMENTS" }|--|| "DIM_PRODUIT": id_produit_systeme
  "FCT_MOUVEMENTS" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_PRESCRIPTIONS" }|--|| "DIM_DATE": date_jour--date_prescription
  "FCT_PRESCRIPTIONS" }|--|| "DIM_PATIENT": id_patient
  "FCT_PRESCRIPTIONS" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_PRESENCES_MENSUELLES" }|--|| "DIM_AGENT": id_agent
  "FCT_PRESENCES_MENSUELLES" }|--|| "DIM_DATE": date_jour--mois
  "FCT_PRESENCES_MENSUELLES" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_REQUISITIONS" }|--|| "DIM_DATE": date_jour--date_creation
  "FCT_REQUISITIONS" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_RESULTATS" }|--|| "DIM_DATE": date_jour--date_resultat
  "FCT_RESULTATS" }|--|| "DIM_PATIENT": id_patient
  "FCT_RESULTATS" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "FCT_STOCK" }|--|| "DIM_PRODUIT": id_produit_systeme
  "FCT_STOCK" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
  "PONT_ETABLISSEMENT_SYSTEME" }|--|| "DIM_ETABLISSEMENT": uid_dhis2
```
