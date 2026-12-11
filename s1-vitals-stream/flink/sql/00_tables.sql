-- ===== Réglages de session =====
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'parallelism.default' = '2';

-- Une partition sans trafic depuis ce délai est déclarée inactive : son watermark
-- sort du calcul du minimum. Doit rester nettement au-dessus de l'intervalle de
-- production d'un patient (INTERVAL_S du producteur).
SET 'table.exec.source.idle-timeout' = '10 s';

-- ===== Table source : vue sur le topic mimic-vitals =====
CREATE TABLE IF NOT EXISTS vitals_src (
    -- 1. Les cinq champs du JSON (schéma figé en séance 1)
    patient_id      STRING,
    event_time      BIGINT,
    vital_type      STRING,
    `value`         DOUBLE,
    unit            STRING,

    -- 2a. Métadonnées de l'enregistrement Kafka (lecture seule)
    kafka_partition INT              METADATA FROM 'partition' VIRTUAL,
    kafka_offset    BIGINT           METADATA FROM 'offset'    VIRTUAL,
    kafka_ts        TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,

    -- 2b. Colonnes calculées
    -- event_time est en millisecondes epoch -> précision 3
    event_ts AS TO_TIMESTAMP_LTZ(event_time, 3),
    proc_ts  AS PROCTIME(),

    -- 3. Temps événementiel + tolérance au retard (5 s, valeur de départ imposée)
    WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'mimic-vitals',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-vitals-s4',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'false'
);

-- ===== Table puits : topic vitals-alerts (schéma figé pour S5/S6) =====
CREATE TABLE IF NOT EXISTS vitals_alerts (
    patient_id       STRING,
    window_start     TIMESTAMP(3),
    window_end       TIMESTAMP(3),
    vital_type       STRING,
    hr_moyen         DOUBLE,
    hr_max           DOUBLE,
    nb_releves       BIGINT,
    dernier_event_ms BIGINT,
    severite         STRING,
    emitted_at       TIMESTAMP_LTZ(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'vitals-alerts',
    'properties.bootstrap.servers' = 'kafka:9092',
    -- Clé du message : la chaîne brute, et non un objet JSON encapsulant le champ.
    'key.format' = 'raw',
    'key.fields' = 'patient_id',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'value.json.timestamp-format.standard' = 'ISO-8601',
    -- Partitionneur du client Kafka Java : murmur2 sur la clé
    'sink.partitioner' = 'default'
);
