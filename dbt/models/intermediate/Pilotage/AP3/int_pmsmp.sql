-- Agrégat par bénéficiaire, joint dans int_pilotage_global. Sortie inchangée ;
-- calculé depuis int_pmsmp_detail (grain PMSMP daté).
SELECT
  instance,
  id_benef,
  SUM(nb_heures) AS total_nb_heure,
  SUM(nb_pmsmp)  AS nb_pmsmp
FROM {{ ref("int_pmsmp_detail") }}
GROUP BY instance, id_benef
