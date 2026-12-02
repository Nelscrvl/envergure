-- Réponses au questionnaire de satisfaction, une ligne par réponse, sans donnée
-- personnelle (ni nom ni email) : sert la page Looker « satisfaction par marché /
-- action / département », indépendamment du rattachement aux bénéficiaires.
-- Les notes ne sont exploitables qu'à partir d'août 2026 (janvier-juin : colonne note
-- décalée dans l'archive ; 13/08-31/10 : réponses non copiées), validé le 20/11/2026.
WITH reponses AS (
    SELECT *
    FROM {{ ref('stg_satisfaction_de') }}
    WHERE Horodateur >= '2026-08-01'
),

emails_si_emploi AS (
    SELECT DISTINCT LOWER(TRIM(email)) AS mail
    FROM {{ ref('stg_benef') }}
    WHERE REGEXP_CONTAINS(email, r'@')
),

emails_sofia AS (
    SELECT DISTINCT mail
    FROM {{ ref('Int_inscrit_formation') }},
    UNNEST([LOWER(TRIM(stg_email_pro)), LOWER(TRIM(stg_email_perso))]) AS mail
    WHERE REGEXP_CONTAINS(mail, r'@')
)

SELECT
    r.Horodateur                                    AS date_reponse,
    DATE(r.Horodateur)                              AS jour_reponse,
    DATE_TRUNC(DATE(r.Horodateur), MONTH)           AS mois_reponse,

    r.note_globale,
    IF(r.note_globale BETWEEN 1 AND 5, 1, 0)        AS a_une_note,
    -- Satisfait = note de 4 ou 5 sur 5
    IF(r.note_globale >= 4, 1, 0)                   AS est_satisfait,

    r.cle_action,
    r.marche_satisfaction                           AS marche,
    r.categorie_action,
    r.nom_action,
    r.departement,
    r.organisateur,
    r.intervenant,
    r.action_distance,
    r.objectifs_atteints,

    -- Rattachement possible aux bénéficiaires / stagiaires (par email)
    IF(si.mail IS NOT NULL, 1, 0)                   AS est_beneficiaire_si_emploi,
    IF(so.mail IS NOT NULL, 1, 0)                   AS est_stagiaire_sofia,
    1                                               AS nb_reponses
FROM reponses r
LEFT JOIN emails_si_emploi si ON si.mail = r.mail_normalise
LEFT JOIN emails_sofia     so ON so.mail = r.mail_normalise
