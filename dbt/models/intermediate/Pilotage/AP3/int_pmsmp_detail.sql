-- Grain : une PMSMP (instance × bénéficiaire × période).
-- Garde les dates pour compter les PMSMP par mois (int_pmsmp les agrège par bénéficiaire
-- et les perd). Rattachement au mois de début : règle par défaut, à confirmer par le métier.
SELECT
  instance,
  id_benef,
  date_debut,
  date_fin,
  CAST(FORMAT_DATE('%Y%m', date_debut) AS INT64) AS annee_mois_pmsmp,
  nb_heures,
  1 AS nb_pmsmp
FROM {{ ref("stg_pmsmp") }}
