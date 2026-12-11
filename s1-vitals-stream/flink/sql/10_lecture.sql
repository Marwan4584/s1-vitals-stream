-- Contrôle de désérialisation : pas de fenêtre, pas d'agrégation. Quitter avec q.
SELECT patient_id, kafka_partition, kafka_offset, vital_type, `value`, event_ts, kafka_ts
FROM vitals_src
WHERE vital_type = 'HR';
