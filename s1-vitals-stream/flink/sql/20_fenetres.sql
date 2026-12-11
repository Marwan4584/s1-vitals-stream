-- Moyenne glissante de la FC par patient : L = 60 s, P = 10 s
SELECT
    patient_id,
    window_start,
    window_end,
    COUNT(*)                  AS nb_releves,
    ROUND(AVG(`value`), 1)    AS hr_moyen,
    MAX(`value`)              AS hr_max,
    MAX(event_time)           AS dernier_event_ms
FROM TABLE(
    HOP(
        TABLE vitals_src,
        DESCRIPTOR(event_ts),         -- attribut de temps ÉVÉNEMENTIEL
        INTERVAL '10' SECONDS,        -- le PAS vient en PREMIER
        INTERVAL '60' SECONDS         -- la LARGEUR ensuite
    )
)
WHERE vital_type = 'HR'
GROUP BY patient_id, window_start, window_end;
