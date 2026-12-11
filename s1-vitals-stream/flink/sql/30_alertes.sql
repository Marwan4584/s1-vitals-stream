-- Job d'alerte : fenêtres HOP par patient -> topic vitals-alerts
-- Seuils et minimum à recaler sur la mesure 5 si besoin.
INSERT INTO vitals_alerts
SELECT
    patient_id,
    CAST(window_start AS TIMESTAMP(3)),
    CAST(window_end   AS TIMESTAMP(3)),
    'HR',
    hr_moyen,
    hr_max,
    nb_releves,
    dernier_event_ms,
    CASE WHEN hr_moyen > 130 OR hr_moyen < 40 THEN 'CRITIQUE' ELSE 'ALERTE' END,
    CURRENT_TIMESTAMP
FROM (
    SELECT
        patient_id,
        window_start,
        window_end,
        COUNT(*)               AS nb_releves,
        ROUND(AVG(`value`), 1) AS hr_moyen,
        MAX(`value`)           AS hr_max,
        MAX(event_time)        AS dernier_event_ms
    FROM TABLE(
        HOP(TABLE vitals_src, DESCRIPTOR(event_ts),
            INTERVAL '10' SECONDS, INTERVAL '60' SECONDS)
    )
    WHERE vital_type = 'HR'
    GROUP BY patient_id, window_start, window_end
)
-- Placé APRÈS le GROUP BY : il filtre des fenêtres, pas des relevés.
-- Représentativité (mesure 5), puis seuil haut, puis seuil bas.
-- (Le client SQL exige que la ligne finisse par ';' : pas de commentaire après.)
WHERE nb_releves >= 10
  AND (hr_moyen > 110
    OR hr_moyen < 50);
