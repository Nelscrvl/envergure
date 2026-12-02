-- Présences Téo : une ligne par séance (activity) et par dossier participant.
-- La colonne dossiers de l'extraction est une représentation Python (guillemets simples),
-- pas du JSON : les couples id / attendance sont lus par expression régulière.
-- attendance : present, absent, expected (à venir), cancelled, abandoned.
with participants as (
    select
        a.id                as activity_id,
        a.action_name,
        a.start_at,
        a.is_cancelled,
        paire
    from {{ ref('stg_teo_activity') }} a,
    unnest(regexp_extract_all(a.dossiers_json, r"'id': '[0-9a-f-]{36}', 'attendance': '[a-z]+'")) as paire
)

select
    activity_id,
    regexp_extract(paire, r"'id': '([0-9a-f-]{36})'")       as dossier_id,
    regexp_extract(paire, r"'attendance': '([a-z]+)'")       as attendance,
    action_name,
    start_at,
    coalesce(is_cancelled, false)                            as seance_annulee,
    -- Entretien d'entrée en prestation : contractualisation (AP3) ou entrée en prestation (LPR)
    regexp_contains(lower(action_name), r'contractualisation|entr[ée]e en prestation') as est_entretien_entree
from participants
