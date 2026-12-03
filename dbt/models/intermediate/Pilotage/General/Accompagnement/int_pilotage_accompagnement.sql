-- Union SI-Emploi + Téo, puis rattachement de la note de satisfaction.
WITH commandes AS (
SELECT
    instance,
    CAST(id_benef AS STRING)                                               AS id_benef,
    CAST(numero_commande AS STRING)                                        AS numero_commande,
    nom,
    email,
    ide,
    agence,
    conseiller,
    referent,
    CAST(id_ref_principal AS STRING)                                       AS id_ref_principal,
    date_demarrage,
    date_fin_theo,
    date_fin_prest,
    CAST(id_presta_coll AS STRING)                                         AS id_presta_coll,
    lot,
    marche,
    region,
    lot_unique,
    lot_sans_action,
    site,
    CAST(id_site AS STRING)                                                AS id_site,
    organisme,
    statut,
    situation,
    activite,
    adhesion,
    non_adhere,
    oriente,
    prime,
    sortie_anticipee_rep_emploi,
    Prestation_aboutie_rep_emploi,
    Prestation_aboutie,
    retour_emploi,
    portefeuille,
    sortie_anticipee,
    sorties_anticipees_hors_sorties_positives,
    abandon,
    recu,
    annee_mois_sort,
    retour_emploi_env_semap,
    CAST(Montant_prime AS FLOAT64)                                         AS Montant_prime,
    Date_primes,
    dont_sessions_annulee,
    dont_nb_sessions_demarrees,
    CAST(total_nb_heure AS FLOAT64)                                        AS total_nb_heure,
    nb_pmsmp,
    rnk_lc,
    dont_nb_sessions
FROM {{ ref('int_teo') }}

UNION ALL

SELECT
    instance,
    CAST(id_benef AS STRING)                                               AS id_benef,
    CAST(numero_commande AS STRING)                                        AS numero_commande,
    nom,
    email,
    ide,
    agence,
    conseiller,
    referent,
    CAST(id_ref_principal AS STRING)                                       AS id_ref_principal,
    date_demarrage,
    date_fin_theo,
    date_fin_prest,
    CAST(id_presta_coll AS STRING)                                         AS id_presta_coll,
    lot,
    marche,
    region,
    lot_unique,
    lot_sans_action,
    site,
    CAST(id_site AS STRING)                                                AS id_site,
    organisme,
    statut,
    situation,
    activite,
    adhesion,
    non_adhere,
    oriente,
    prime,
    sortie_anticipee_rep_emploi,
    Prestation_aboutie_rep_emploi,
    Prestation_aboutie,
    retour_emploi,
    portefeuille,
    sortie_anticipee,
    sorties_anticipees_hors_sorties_positives,
    abandon,
    recu,
    annee_mois_sort,
    retour_emploi_env_semap,
    CAST(Montant_prime AS FLOAT64)                                         AS Montant_prime,
    Date_primes,
    dont_sessions_annulee,
    dont_nb_sessions_demarrees,
    CAST(total_nb_heure AS FLOAT64)                                        AS total_nb_heure,
    nb_pmsmp,
    rnk_lc,
    dont_nb_sessions
FROM {{ ref('int_pilotage_global') }}
),

-- Chaque réponse est rattachée à UNE commande : même email, même marché (ou n'importe
-- quel marché pour les réponses sans Clé Action, avant novembre 2026), celle qui a
-- démarré le plus près avant la réponse (à défaut, juste après). Recopier la note sur
-- toutes les commandes du bénéficiaire gonflait SUM(nb_de_note) : une personne qui
-- suit trois ateliers et répond une fois comptait trois notes.
attribution AS (
    SELECT
        r.id_reponse,
        r.Horodateur,
        r.note_globale,
        c.instance,
        c.id_benef,
        c.numero_commande,
        c.date_demarrage
    FROM {{ ref('int_satisfaction_beneficiaire') }} r
    JOIN commandes c
      ON LOWER(TRIM(c.email)) = r.mail_normalise
     AND (r.marche_satisfaction IS NULL OR r.marche_satisfaction = c.marche)
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY r.id_reponse
        ORDER BY IF(c.date_demarrage <= DATE(r.Horodateur), 0, 1),
                 IFNULL(ABS(DATE_DIFF(DATE(r.Horodateur), c.date_demarrage, DAY)), 999999),
                 c.instance, c.numero_commande
    ) = 1
),

-- Une commande qui reçoit plusieurs réponses garde la plus récente
note_par_commande AS (
    SELECT instance, id_benef, numero_commande, date_demarrage, note_globale
    FROM attribution
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY instance, id_benef, numero_commande, date_demarrage
        ORDER BY Horodateur DESC
    ) = 1
)

SELECT
    c.*,
    n.note_globale,
    CASE WHEN n.note_globale BETWEEN 0 AND 5 THEN 1 ELSE 0 END                AS nb_de_note
FROM commandes c
LEFT JOIN note_par_commande n
  USING (instance, id_benef, numero_commande, date_demarrage)
