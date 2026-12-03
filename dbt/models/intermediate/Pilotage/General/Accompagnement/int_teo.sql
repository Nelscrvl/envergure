-- Présences par dossier (séances non annulées uniquement)
WITH presences AS (
    SELECT
        dossier_id,
        MAX(IF(attendance = 'present', 1, 0))                                     AS present,
        MAX(IF(attendance = 'present' AND est_entretien_entree, 1, 0))            AS present_entree,
        MIN(IF(attendance = 'present' AND est_entretien_entree, start_at, NULL))  AS date_entree,
        MAX(IF(attendance = 'present', start_at, NULL))                           AS derniere_presence,
        MAX(IF(attendance = 'abandoned', 1, 0))                                   AS abandon
    FROM {{ ref('stg_teo_presence') }}
    WHERE NOT seance_annulee
    GROUP BY dossier_id
),

-- Repli quand le dossier n'a pas de date de commande (1 267 dossiers AP3) : entretien
-- d'entrée prévu, sinon première séance, annulées comprises (certains dossiers n'ont que
-- des séances annulées). Même mois que la commande dans ~90 % des dossiers datés.
date_repli AS (
    SELECT
        dossier_id,
        DATE(COALESCE(MIN(IF(est_entretien_entree, start_at, NULL)), MIN(start_at))) AS date_seance
    FROM {{ ref('stg_teo_presence') }}
    GROUP BY dossier_id
),

base AS (
    SELECT
        'Téo'                                                               AS instance,
        id                                                                  AS id_benef,
        iid                                                                 AS numero_commande,
        CONCAT(COALESCE(first_name, ''), ' ', COALESCE(last_name, ''))     AS nom,
        email,
        CAST(NULL AS STRING)                                                AS ide,
        location_name                                                       AS agence,
        CONCAT(
            COALESCE(consultant_first_name, ''), ' ',
            COALESCE(consultant_last_name, '')
        )                                                                   AS conseiller,
        CONCAT(
            COALESCE(consultant_first_name, ''), ' ',
            COALESCE(consultant_last_name, '')
        )                                                                   AS referent,
        CAST(consultant_id AS STRING)                                       AS id_ref_principal,
        COALESCE(order_start_date, r.date_seance)                          AS date_demarrage,
        CAST(NULL AS DATE)                                                  AS date_fin_theo,
        order_end_date                                                      AS date_fin_prest,
        CAST(NULL AS STRING)                                                AS id_presta_coll,
        service_name                                                        AS lot,
        CASE
            WHEN service_name = 'LPR'             THEN 'LPR'
            WHEN service_name LIKE 'Activ%'       THEN 'AP3'
            ELSE NULL
        END                                                                 AS marche,
        -- même libellé que SI-Emploi, sinon un filtre région sépare Téo du reste
        'PAYS DE LA LOIRE'                                                  AS region,
        -- Téo ne fournit pas de numéro de lot : numéro confirmé par le client (seed_lot)
        (SELECT sl.numero_lot FROM {{ ref('seed_lot') }} sl
          WHERE sl.cle = CONCAT('TEO|', service_name))                      AS lot_unique,
        service_name                                                        AS lot_sans_action,
        location_name                                                       AS site,
        CAST(location_id AS STRING)                                         AS id_site,
        'ENVERGURE'                                                         AS organisme,
        status                                                              AS statut,
        CAST(NULL AS STRING)                                                AS situation,

        -- Métriques, à partir des présences Téo (validé le 02/12/2026) :
        --   présent (activite, recu) = au moins une présence à une séance non annulée ;
        --   adhésion = présent à l'entretien d'entrée (contractualisation AP3, entrée en
        --   prestation LPR), et dossier encore ouvert ou revu après cet entretien ;
        --   non-adhésion = présent à l'entretien d'entrée puis dossier fermé sans suite.
        -- LPR : adhésion = présent (relevé client 12/2026 : adhésions LPR = reçus).
        COALESCE(p.present, 0)                                              AS activite,
        CASE
            WHEN service_name = 'LPR'                                       THEN IF(p.present = 1, 1, NULL)
            WHEN p.present_entree = 1
             AND (d.status != 'CLOSED' OR p.derniere_presence > p.date_entree) THEN 1
            WHEN p.present_entree = 1                                       THEN 0
        END                                                                 AS adhesion,
        CASE
            WHEN service_name = 'LPR'                                       THEN IF(p.present = 1, 0, NULL)
            WHEN p.present_entree = 1
             AND (d.status != 'CLOSED' OR p.derniere_presence > p.date_entree) THEN 0
            WHEN p.present_entree = 1                                       THEN 1
        END                                                                 AS non_adhere,
        1                                                                   AS oriente,
        0                                                                   AS prime,
        CAST(NULL AS INT64)                                                 AS sortie_anticipee_rep_emploi,
        CAST(NULL AS INT64)                                                 AS Prestation_aboutie_rep_emploi,
        CAST(NULL AS INT64)                                                 AS Prestation_aboutie,
        CAST(NULL AS INT64)                                                 AS retour_emploi,
        -- order_end_date est la fin prévue (toujours renseignée) : le portefeuille = dossiers encore ouverts
        CASE WHEN d.status = 'OPENED' THEN 1 ELSE 0 END                    AS portefeuille,
        0                                                                   AS sortie_anticipee,
        0                                                                   AS sorties_anticipees_hors_sorties_positives,
        -- abandon saisi sur une séance (attendance « abandoned »)
        COALESCE(p.abandon, 0)                                              AS abandon,
        COALESCE(p.present, 0)                                              AS recu,
        CAST(FORMAT_DATE('%Y%m', COALESCE(order_start_date, r.date_seance)) AS INT64) AS annee_mois_sort,

        -- Colonnes sans équivalent Teo
        0                                                                   AS retour_emploi_env_semap,
        CAST(NULL AS NUMERIC)                                               AS Montant_prime,
        CAST(NULL AS DATE)                                                  AS Date_primes,
        0                                                                   AS dont_sessions_annulee,
        0                                                                   AS dont_nb_sessions_demarrees,
        CAST(NULL AS FLOAT64)                                               AS total_nb_heure,
        CAST(NULL AS INT64)                                                 AS nb_pmsmp

    FROM {{ ref('stg_teo_dossier') }} d
    LEFT JOIN presences p ON p.dossier_id = d.id
    LEFT JOIN date_repli r ON r.dossier_id = d.id
),

ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY numero_commande ORDER BY date_demarrage ASC
        )                                                                   AS rnk_lc
    FROM base
)

-- La note de satisfaction est rattachée dans int_pilotage_accompagnement.
SELECT
    *,
    CASE
        WHEN marche IN ('ATR', 'ESPR', 'VS2', 'SPR') AND rnk_lc = 1 THEN 1
        ELSE 0
    END                                                                     AS dont_nb_sessions
FROM ranked
ORDER BY date_demarrage DESC
