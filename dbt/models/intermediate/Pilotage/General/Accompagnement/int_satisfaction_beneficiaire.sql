-- Note de satisfaction à rattacher aux bénéficiaires de l'accompagnement (SI-Emploi, Téo).
-- Une ligne par email et par portée :
--   portee = 'marche' : réponse avec Clé Action, rattachée par email + marché
--                       (la plus récente pour ce marché) ;
--   portee = 'email'  : réponses sans Clé Action (avant novembre 2026), rattachées
--                       par email seul (la plus récente).
-- Joindre toutes les réponses d'un email dupliquait les commandes des bénéficiaires
-- ayant répondu plusieurs fois.
WITH reponses AS (
    SELECT Horodateur, mail_normalise, cle_action, marche_satisfaction, note_globale
    FROM {{ ref('stg_satisfaction_de') }}
    WHERE note_globale IS NOT NULL
      AND mail_normalise IS NOT NULL
)

SELECT 'marche' AS portee, mail_normalise, marche_satisfaction, note_globale, Horodateur
FROM reponses
WHERE marche_satisfaction IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY mail_normalise, marche_satisfaction ORDER BY Horodateur DESC) = 1

UNION ALL

SELECT 'email' AS portee, mail_normalise, CAST(NULL AS STRING), note_globale, Horodateur
FROM reponses
WHERE cle_action IS NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY mail_normalise ORDER BY Horodateur DESC) = 1
