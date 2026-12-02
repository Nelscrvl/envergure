-- Réponses au questionnaire de satisfaction exploitables pour l'accompagnement :
-- une ligne par réponse notée avec un email valide. Le rattachement à une commande
-- (une seule par réponse) est fait dans int_pilotage_accompagnement, après l'union
-- SI-Emploi / Téo, pour qu'une réponse ne soit jamais comptée deux fois.
SELECT
    FARM_FINGERPRINT(CONCAT(CAST(Horodateur AS STRING), '|', mail_normalise)) AS id_reponse,
    Horodateur,
    mail_normalise,
    marche_satisfaction,
    note_globale
FROM {{ ref('stg_satisfaction_de') }}
WHERE note_globale IS NOT NULL
  AND mail_normalise IS NOT NULL
