# HealthStream ICU Monitor — conteneurs, flux, persistance, traitement temps réel

Travaux pratiques du module *Infrastructure et architecture de données* (M2, YNOV Montpellier). Une seule pile Docker Compose, construite séance après séance, qui simule les signes vitaux de 12 patients de réanimation et les fait circuler jusqu'à des alertes cliniques.

| Séance | Brique ajoutée | Répond à la question |
|---|---|---|
| 1 | **Kafka** en mode KRaft + producteur Python | « où passent les relevés, et dans quel ordre ? » |
| 2 | **PostgreSQL** + consommateur de persistance | « qu'est-il arrivé, et quand ? » |
| 4 | **Apache Flink** : fenêtres glissantes et alertes | « que se passe-t-il, en ce moment, pour chaque patient ? » |

## Contenu

| Chemin | Rôle |
|---|---|
| `s1-vitals-stream/docker-compose.yml` | Services `kafka`, `postgres`, `producer`, `consumer`, `flink-jobmanager`, `flink-taskmanager`, sur le réseau `vitals-net` |
| `s1-vitals-stream/producer/` | Producteur `confluent-kafka` : clé `patient_id`, `acks=all`, idempotence, partitionneur `murmur2_random` (S1) |
| `s1-vitals-stream/consumer/` | Consommateur `vitals-persister` vers la table `vitals_raw`, par lots, avec acquittement manuel (S2) |
| `s1-vitals-stream/sql/` | Schéma PostgreSQL (`init.sql`) et son export (S2) |
| `s1-vitals-stream/flink/` | Image Flink 1.20.5 + connecteur Kafka, et les quatre fichiers Flink SQL (S4) |
| `s1-vitals-stream/injecteur/` | Injecteur d'épisode de tachycardie, à l'heure ou en retard (S4) |
| `s1-vitals-stream/s2.sh`, `s4.sh` | Scripts qui déroulent chaque TP partie par partie et capturent les sorties brutes |
| `s1-vitals-stream/outils/` | Répartition des clés (S2), client REST Flink et analyse des captures (S4) |
| `s1-vitals-stream/captures_s2/`, `captures_s4/` | Sorties brutes d'où viennent tous les chiffres des fichiers de mesures |
| `s1-vitals-stream/MESURES.md`, `MESURES_S2.md`, `MESURES_S4.md` | Mesures relevées et réponses aux questions de chaque séance |
| `Enonce_TP1.pdf` | Énoncé du TP1 |

## Séance 4 en bref

- Table source Flink SQL sur `mimic-vitals` : métadonnées Kafka, `event_ts` en temps événementiel, watermark de 5 s.
- Fenêtre `HOP` de 60 s, recalculée toutes les 10 s, sur la fréquence cardiaque de chaque patient.
- **Watermark bloqué** : la partition 2 ne reçoit aucun patient (hachage murmur2 de 12 clés sur 6 partitions), donc aucune fenêtre ne se ferme. Réglé par `table.exec.source.idle-timeout = 10 s`.
- Alertes (`ALERTE` ou `CRITIQUE`) publiées dans le topic `vitals-alerts`, avec `patient_id` comme clé : toutes les alertes d'un patient restent dans la même partition.
- Mesuré : ~6 s entre le dernier relevé d'une fenêtre et l'alerte, ~24 s entre le début d'un épisode et sa détection, un débit multiplié par 10 encaissé sans contre-pression.

## Lancer

```bash
cd s1-vitals-stream
python3 -m venv .venv && .venv/bin/pip install confluent-kafka psycopg2-binary
docker compose up -d kafka
docker compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic mimic-vitals --partitions 6 --replication-factor 1
docker compose up -d --build

# Séance 4, de bout en bout (~40 min ; garder le Mac éveillé)
caffeinate -i bash s4.sh tout
```

Interface Flink : <http://localhost:8081>. Arrêt : `docker compose down`, qui conserve les volumes ; `docker compose down -v` les supprime.
