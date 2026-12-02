-- Réponses au questionnaire de satisfaction (copie native alimentée par la requête
-- programmée stg_satisfaction_from_gsheet_TEST, en ajout seul).
-- cle_action / nom_action n'existent que depuis novembre 2026 (fichier « actions »).
WITH source AS (
    SELECT
        *,
        REGEXP_REPLACE(UPPER(TRIM(cle_action)), r'-+$', '') AS cle_action_courte
    FROM {{ source('Importation_gsheet', 'stg_satisfaction_de') }}
    WHERE Horodateur IS NOT NULL
)

SELECT
    Horodateur,
    CASE
        WHEN REGEXP_CONTAINS(TRIM(note_satisfaction), r'^\d+$')
        THEN CAST(TRIM(note_satisfaction) AS INT64)
    END                         AS note_globale,
    prenom,
    nom,
    NULLIF(TRIM(mail), '0')     AS mail,
    -- Email exploitable pour les jointures (minuscules, adresse valide uniquement)
    IF(REGEXP_CONTAINS(mail, r'@'), LOWER(TRIM(mail)), NULL) AS mail_normalise,
    date_debut,
    date_fin,
    departement,
    objectifs_atteints,
    remarques_objectifs,
    points_positifs,
    points_amelioration,
    souhait_recontact,
    intervenant,
    organisateur,
    action_distance,

    -- Action suivie (Clé Action du questionnaire, ex. « ATR------ »)
    NULLIF(TRIM(cle_action), '') AS cle_action,
    nom_action,
    -- Marché SI-Emploi correspondant, quand la Clé Action en désigne un
    CASE cle_action_courte
        WHEN 'VSI' THEN 'VS2'
        WHEN 'ATR' THEN 'ATR'
        WHEN 'AP3' THEN 'AP3'
        WHEN 'DSE' THEN 'DSE'
        WHEN 'LPR' THEN 'LPR'
        WHEN 'UES' THEN 'UES'
        WHEN 'PES' THEN 'PES'
        WHEN 'BC'  THEN 'BC'
    END                         AS marche_satisfaction,
    CASE
        WHEN cle_action_courte IS NULL OR cle_action_courte = '' THEN NULL
        WHEN cle_action_courte IN ('VSI', 'ATR', 'AP3', 'DSE', 'LPR', 'UES', 'PES', 'BC')
          OR STARTS_WITH(cle_action_courte, 'CD')
        THEN 'Accompagnement'
        ELSE 'Formation et autres'
    END                         AS categorie_action
FROM source
