#!/usr/bin/env bash
# TP seance 4 HealthStream — Apache Flink. Une partie a la fois, dans l'ordre :
#   bash ~/s1-vitals-stream/s4.sh partie1     remise en route, memoire               (~2 min)
#   bash ~/s1-vitals-stream/s4.sh partie2     image + cluster Flink, WordCount        (~5 min)
#   bash ~/s1-vitals-stream/s4.sh partie3     lecture du flux, temps evt / traitement (~4 min)
#   bash ~/s1-vitals-stream/s4.sh partie4     fenetres HOP, watermark, retardataires  (~10 min)
#   bash ~/s1-vitals-stream/s4.sh partie5     topic vitals-alerts, job d'alerte       (~4 min)
#   bash ~/s1-vitals-stream/s4.sh partie6     latence, charge x10, slot manquant      (~11 min)
#   bash ~/s1-vitals-stream/s4.sh nettoyage   annulation des jobs, down sans -v
#   bash ~/s1-vitals-stream/s4.sh tout        les sept a la suite (~40 min)
#   bash ~/s1-vitals-stream/s4.sh archive     S4_KORICH_Marwan.zip (une fois MESURES_S4.md rempli)
# Chaque partie ecrit sa sortie complete dans captures_s4/<partie>.log.
#
# Les SELECT que l'enonce fait coller dans le client interactif sont soumis ici tels quels
# (lus dans flink/sql/), mais rediriges vers une table 'print' temporaire : les lignes
# sortent dans les logs du TaskManager, horodatees, ce qui permet de les compter et de
# mesurer les delais sans rester devant l'ecran.
export LC_ALL=C LC_NUMERIC=C
PARTIE="${1:?Indique la partie : partie1 ... partie6, nettoyage, tout ou archive}"
cd "$(dirname "$0")" || exit 1

if [ "$PARTIE" = tout ]; then
  for p in partie1 partie2 partie3 partie4 partie5 partie6 nettoyage; do
    bash "$0" "$p" || { echo "ARRET : $p a echoue"; exit 1; }
  done
  exit 0
fi

D=captures_s4
mkdir -p "$D" data/flink
exec > >(tee "$D/$PARTIE.log") 2>&1
trap 'kill $(jobs -p) 2>/dev/null' EXIT
[ -x /opt/homebrew/bin/brew ] && eval "$(/opt/homebrew/bin/brew shellenv)"
# Fichiers du Mac en 600 : illisibles par l'utilisateur flink (uid 9999) du conteneur
chmod -R a+rX flink injecteur outils 2>/dev/null
chmod 777 data/flink

PY=.venv/bin/python
GROUPE_FLINK=flink-vitals-s4
SEUIL_HAUT=110

# ---------- raccourcis (image cp-kafka : pas de /opt/kafka/bin/*.sh)
kt() { docker compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 "$@"; }
kg() { docker compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 "$@"; }
psql_() { docker compose exec -T postgres psql -U hs_user -d healthstream "$@"; }
fl() { docker compose exec -T flink-jobmanager /opt/flink/bin/flink "$@"; }
sqlc() { docker compose exec -T flink-jobmanager /opt/flink/bin/sql-client.sh "$@"; }
FR() { $PY outils/flink_rest.py "$@"; }
AN() { $PY outils/analyse_s4.py "$@"; }
titre() { echo; echo "================ $* ($(date +%H:%M:%S))"; }
now() { perl -MTime::HiRes=time -e 'printf "%.1f", time'; }
now_ms() { perl -MTime::HiRes=time -e 'printf "%d", time*1000'; }
ecart() { awk -v a="$1" -v b="$(now)" 'BEGIN{printf "%.1f", b-a}'; }
iso_utc() { date -u +%Y-%m-%dT%H:%M:%SZ; }
memoire() { docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}"; }
total_mem() {
  docker stats --no-stream --format "{{.MemUsage}}" | awk '{
    v=$1; u=v; gsub(/[0-9.]/,"",u); gsub(/[A-Za-z]/,"",v);
    if(u=="GiB")v*=1024; else if(u=="KiB")v/=1024; else if(u=="B")v/=1048576; s+=v
  } END{printf "TOTAL conteneurs : %.0f MiB\n", s}'
}
tm_logs() { docker logs -t --since "$1" ${2:+--until "$2"} vitals-flink-tm 2>&1; }
somme_lag() { kg --describe --group "$1" 2>/dev/null | awk '$6 ~ /^[0-9]+$/ {s+=$6} END{print s+0}'; }

attendre_healthy() {  # conteneur, max secondes -> affiche le delai
  local t0; t0=$(now)
  while :; do
    [ "$(docker inspect -f '{{.State.Health.Status}}' "$1" 2>/dev/null)" = healthy ] && { ecart "$t0"; return 0; }
    [ "$(awk -v e="$(ecart "$t0")" -v m="$2" 'BEGIN{print (e>m)}')" = 1 ] && { echo "TIMEOUT"; return 1; }
    sleep 0.5
  done
}

# Requete d'un fichier SQL, sans commentaires ni point-virgule final
req() { sed -e 's/--.*$//' "$1" | tr '\n' ' ' | sed -e 's/;[[:space:]]*$//'; }
ecrire_sql() { printf '%s\n' "$2" > "data/flink/$1.sql"; chmod a+r "data/flink/$1.sql"; }

# Soumet un fichier par -i/-f et affiche le JobID
soumettre() {  # init_conteneur fichier_conteneur
  local out j
  out=$(sqlc -i "$1" -f "$2" 2>&1)
  printf '%s\n' "$out" >> "$D/sqlclient_$PARTIE.log"
  j=$(printf '%s\n' "$out" | grep -o 'Job ID: [0-9a-f]*' | tail -1 | awk '{print $3}')
  if [ -z "$j" ]; then
    echo "ECHEC de soumission de $2 :" >&2
    printf '%s\n' "$out" | grep -iE 'error|exception|caused' | head -8 >&2
    return 1
  fi
  echo "$j"
}
annuler_tout() { for j in $(FR running 2>/dev/null); do fl cancel "$j" >/dev/null 2>&1 && echo "job annule : $j"; done; }

# Table print qui recoit exactement la requete de 20_fenetres.sql
sql_fenetres() {  # identifiant
  echo "CREATE TEMPORARY TABLE dbg_$1 (patient_id STRING, window_start TIMESTAMP(3), window_end TIMESTAMP(3),
  nb_releves BIGINT, hr_moyen DOUBLE, hr_max DOUBLE, dernier_event_ms BIGINT)
  WITH ('connector' = 'print', 'print-identifier' = '$1');
INSERT INTO dbg_$1 SELECT patient_id, CAST(window_start AS TIMESTAMP(3)), CAST(window_end AS TIMESTAMP(3)),
  nb_releves, hr_moyen, hr_max, dernier_event_ms FROM ($(req flink/sql/20_fenetres.sql));"
}
injecter() { KAFKA_BOOTSTRAP=localhost:29092 $PY injecteur/injecteur_critique.py; }

case "$PARTIE" in

# =====================================================================================
partie1)
  titre "1.1 Volumes survivants"
  docker volume ls | grep -E "kafka-data|pg-data"
  titre "Demarrage de la chaine S1-S2 (kafka, postgres, producer, consumer)"
  docker compose up -d kafka postgres producer consumer
  echo "kafka healthy en $(attendre_healthy vitals-kafka 180) s"
  echo "postgres healthy en $(attendre_healthy vitals-postgres 120) s"
  docker compose ps
  titre "Topic mimic-vitals"
  if kt --describe --topic mimic-vitals >/dev/null 2>&1; then
    echo "topic present : non recree"
  else
    echo "TOPIC ABSENT (volume kafka-data recree) : recreation a 6 partitions"
    kt --create --topic mimic-vitals --partitions 6 --replication-factor 1
    echo "--- producteur et consommateur relances pour qu'ils voient le topic"
    docker compose restart producer consumer
    sleep 30
  fi
  kt --describe --topic mimic-vitals | head -2
  echo "partitions = $(kt --describe --topic mimic-vitals | grep -c 'Partition: ')"
  titre "Consumer groups"
  kg --list
  titre "vitals_raw"
  psql_ -c "SELECT count(*) AS lignes, count(DISTINCT patient_id) AS patients FROM vitals_raw;"
  titre "Services Airflow dans le Compose"
  docker compose config --services | grep -i airflow || echo "aucun service Airflow dans docker-compose.yml"
  titre "Mesure 1 — memoire"
  echo "--- nombre de lignes une minute plus tard"
  sleep 40
  psql_ -c "SELECT count(*) AS lignes, count(DISTINCT patient_id) AS patients FROM vitals_raw;"
  kg --list
  docker info --format '{{.MemTotal}}' | awk '{printf "MemTotal moteur Docker : %d octets = %.2f GiB\n", $1, $1/1073741824}'
  sleep 20
  memoire; total_mem
  titre "Producteur : plages et intervalle"
  grep -A4 '^PLAGES' producer/producer.py
  docker compose logs --tail 2 producer
  ;;

# =====================================================================================
partie2)
  titre "2.2 Construction de l'image"
  docker compose config --quiet && echo "compose OK"
  docker compose build flink-jobmanager flink-taskmanager || exit 1
  docker run --rm --entrypoint ls vitals-flink:1.20.5 -l /opt/flink/lib/ | grep kafka
  titre "2.4 Demarrage"
  docker compose stop flink-taskmanager flink-jobmanager >/dev/null 2>&1
  docker compose rm -f flink-taskmanager flink-jobmanager >/dev/null 2>&1
  TUP=$(now)
  docker compose up -d flink-jobmanager flink-taskmanager
  attendre_healthy vitals-flink-jm 240 >/dev/null
  echo "Duree up -d -> JobManager healthy : $(ecart "$TUP") s"
  sleep 10
  docker compose ps flink-jobmanager flink-taskmanager
  FR overview
  titre "WordCount"
  fl run /opt/flink/examples/streaming/WordCount.jar 2>&1 | tail -4
  sleep 3
  fl list -a
  FR jobs
  FR overview
  titre "Mesure 1 — pile avec Flink"
  memoire; total_mem
  ;;

# =====================================================================================
partie3)
  annuler_tout
  docker compose ps producer
  titre "3.3 Premiere lecture (10_lecture.sql)"
  ecrire_sql lecture "CREATE TEMPORARY TABLE dbg_lecture (patient_id STRING, kafka_partition INT,
  kafka_offset BIGINT, vital_type STRING, v DOUBLE, event_ts TIMESTAMP_LTZ(3), kafka_ts TIMESTAMP_LTZ(3))
  WITH ('connector' = 'print', 'print-identifier' = 'LEC');
INSERT INTO dbg_lecture $(req flink/sql/10_lecture.sql);"
  T=$(iso_utc)
  J=$(soumettre /opt/sql/00_tables.sql /opt/flink-data/lecture.sql) || exit 1
  echo "JobID lecture : $J"
  sleep 45
  fl list
  echo "--- consumer groups pendant que le job tourne"
  kg --list
  echo "--- consommateur S2"
  docker compose logs --tail 5 consumer
  sleep 15
  tm_logs "$T" > "$D/p3_lecture.txt"
  fl cancel "$J" >/dev/null
  head -5 "$D/p3_lecture.txt" | grep LEC
  AN lecture "$D/p3_lecture.txt"

  titre "3.4 Ecart temps evenementiel / traitement"
  ecrire_sql ecart "CREATE TEMPORARY TABLE dbg_ecart (patient_id STRING, ecart_bus_s INT, ecart_traitement_s INT)
  WITH ('connector' = 'print', 'print-identifier' = 'ECART');
INSERT INTO dbg_ecart SELECT patient_id, TIMESTAMPDIFF(SECOND, event_ts, kafka_ts),
  TIMESTAMPDIFF(SECOND, event_ts, proc_ts) FROM vitals_src;"
  T=$(iso_utc)
  J=$(soumettre /opt/sql/00_tables.sql /opt/flink-data/ecart.sql) || exit 1
  echo "JobID ecart : $J"
  sleep 30
  echo "--- producteur arrete 20 s ($(date +%H:%M:%S))"
  docker compose stop producer && sleep 20
  R=$(now_ms)
  docker compose start producer
  echo "--- producteur relance ($(date +%H:%M:%S))"
  sleep 30
  tm_logs "$T" > "$D/p3_ecart.txt"
  fl cancel "$J" >/dev/null
  AN ecart "$D/p3_ecart.txt" "$R"
  ;;

# =====================================================================================
partie4)
  annuler_tout
  titre "4.2 Fenetres SANS idle-timeout (3 minutes)"
  grep -v "idle-timeout" flink/sql/00_tables.sql > data/flink/00_sans_idle.sql
  chmod a+r data/flink/00_sans_idle.sql
  ecrire_sql fen0 "$(sql_fenetres FEN0)"
  T=$(iso_utc)
  J=$(soumettre /opt/flink-data/00_sans_idle.sql /opt/flink-data/fen0.sql) || exit 1
  echo "JobID : $J"
  sleep 60
  FR vertices "$J"
  echo "--- debit en sortie de chaque operateur (1 min)"
  FR metrics "$J" 'numRecordsOutPerSecond$'
  sleep 120
  echo "--- watermarks apres 3 minutes"
  FR watermarks "$J"
  FR metrics "$J" 'numRecordsOutPerSecond$'
  tm_logs "$T" > "$D/p4_sans_idle.txt"
  echo "Lignes de resultat apres 3 minutes : $(grep -c 'FEN0' "$D/p4_sans_idle.txt")"
  fl cancel "$J" >/dev/null

  titre "4.3 Meme requete AVEC idle-timeout ($(grep idle-timeout flink/sql/00_tables.sql))"
  ecrire_sql fen1 "$(sql_fenetres FEN1)"
  T=$(iso_utc); T0=$(now_ms)
  J=$(soumettre /opt/sql/00_tables.sql /opt/flink-data/fen1.sql) || exit 1
  echo "JobID : $J"
  sleep 150
  FR watermarks "$J"
  tm_logs "$T" > "$D/p4_idle.txt"
  AN fenetres "$D/p4_idle.txt" FEN1 "$T0"

  titre "4.5 Injection EN RETARD (RETARD_MS=120000, DUREE_S=30)"
  echo "--- avant"
  FR metrics "$J" 'numLateRecordsDropped'
  TL=$(now_ms)
  RETARD_MS=120000 DUREE_S=30 injecter
  sleep 20
  echo "--- apres"
  FR metrics "$J" 'numLateRecordsDropped'
  tm_logs "$T" > "$D/p4_retard.txt"
  AN patient "$D/p4_retard.txt" FEN1 P003 "$SEUIL_HAUT" "$TL"

  titre "4.5 Injection A L'HEURE (RETARD_MS=0, DUREE_S=90)"
  TI=$(now_ms)
  RETARD_MS=0 injecter
  sleep 20
  tm_logs "$T" > "$D/p4_injection.txt"
  AN patient "$D/p4_injection.txt" FEN1 P003 "$SEUIL_HAUT" "$TI"
  FR metrics "$J" 'numLateRecordsDropped'
  fl cancel "$J" >/dev/null
  ;;

# =====================================================================================
partie5)
  annuler_tout
  titre "5.1 Topic de sortie"
  kt --create --if-not-exists --topic vitals-alerts --partitions 3 --replication-factor 1
  kt --describe --topic vitals-alerts | head -2
  titre "5.3 Job d'alerte en mode detache"
  J=$(soumettre /opt/sql/00_tables.sql /opt/sql/30_alertes.sql) || exit 1
  echo "$J" > "$D/jobid_alertes.txt"
  echo "JobID du job d'alerte : $J"
  sleep 10
  fl list
  FR overview
  titre "5.4 Alertes pendant un episode de 120 s"
  docker compose exec -T kafka kafka-console-consumer --bootstrap-server localhost:9092 \
    --topic vitals-alerts --from-beginning \
    --property print.key=true --property print.partition=true --property print.timestamp=true \
    --timeout-ms 240000 > "$D/p5_alertes.txt" 2>&1 &
  CPID=$!
  sleep 5
  DUREE_S=120 injecter
  sleep 30
  kill "$CPID" 2>/dev/null
  head -3 "$D/p5_alertes.txt"
  AN alertes "$D/p5_alertes.txt" P003
  ;;

# =====================================================================================
partie6)
  J=$(cat "$D/jobid_alertes.txt")
  echo "Job d'alerte : $J ($(FR state "$J"))"
  titre "6.1 Latence de bout en bout (HR_CIBLE=138, DUREE_S=120)"
  docker compose exec -T kafka kafka-console-consumer --bootstrap-server localhost:9092 \
    --topic vitals-alerts --property print.key=true --property print.timestamp=true \
    --timeout-ms 240000 > "$D/p6_latence.txt" 2>&1 &
  CPID=$!
  sleep 5
  DUREE_S=120 HR_CIBLE=138 injecter | tee "$D/p6_injecteur.txt"
  sleep 30
  kill "$CPID" 2>/dev/null
  echo "t0_ms = $(grep -o 't0_ms=[0-9]*' "$D/p6_injecteur.txt" | head -1 | cut -d= -f2)"
  AN alertes "$D/p6_latence.txt" P003

  titre "6.2 Charge : etat nominal"
  ecrire_sql fen2 "$(sql_fenetres FEN2)"
  T=$(iso_utc)
  J2=$(soumettre /opt/sql/00_tables.sql /opt/flink-data/fen2.sql) || exit 1
  echo "Job de controle des fenetres : $J2"
  FR overview
  sleep 90
  mesures_charge() {
    echo "--- debit (job d'alerte)"; FR metrics "$J" 'numRecordsOutPerSecond$'
    echo "--- busy / backpressure (job d'alerte)"; FR metrics "$J" '^(busyTimeMsPerSecond|backPressuredTimeMsPerSecond)$'
    echo "--- lag $GROUPE_FLINK = $(somme_lag $GROUPE_FLINK)"; kg --describe --group $GROUPE_FLINK
    echo "--- lag vitals-persister = $(somme_lag vitals-persister)"
    docker stats --no-stream --format "{{.Name}} {{.MemUsage}}" vitals-flink-tm vitals-flink-jm
  }
  mesures_charge
  TC=$(iso_utc)
  titre "6.2 Charge : INTERVAL_S=0.1"
  docker compose stop producer
  INTERVAL_S=0.1 docker compose up -d producer
  sleep 5; docker compose logs --tail 3 producer
  sleep 120
  T3=$(iso_utc)
  sleep 60
  mesures_charge
  tm_logs "$T" "$TC" > "$D/p6_fen_nominal.txt"
  tm_logs "$T3" > "$D/p6_fen_charge.txt"
  echo "--- fenetres en nominal"; AN fenetres "$D/p6_fen_nominal.txt" FEN2
  echo "--- fenetres en charge"; AN fenetres "$D/p6_fen_charge.txt" FEN2
  fl cancel "$J2" >/dev/null

  titre "6.2 Le slot manquant : parallelisme 6"
  fl cancel "$J" >/dev/null
  { printf "SET 'parallelism.default' = '6';\n"; cat flink/sql/30_alertes.sql; } > data/flink/p6.sql
  chmod a+r data/flink/p6.sql
  T6=$(now)
  JP=$(soumettre /opt/sql/00_tables.sql /opt/flink-data/p6.sql) || exit 1
  echo "JobID parallelisme 6 : $JP"
  for i in $(seq 1 16); do echo "  t+$(ecart "$T6") s : $(FR state "$JP")"; sleep 5; done
  echo "--- onglet Exceptions"
  FR exceptions "$JP"
  fl cancel "$JP" >/dev/null

  titre "Retour a la normale : job en parallelisme 2, debit nominal"
  J=$(soumettre /opt/sql/00_tables.sql /opt/sql/30_alertes.sql) || exit 1
  echo "$J" > "$D/jobid_alertes.txt"
  echo "Nouveau JobID du job d'alerte : $J"
  unset INTERVAL_S
  docker compose stop producer && docker compose up -d producer
  sleep 10
  docker compose logs --tail 2 producer
  fl list
  FR overview
  ;;

# =====================================================================================
nettoyage)
  titre "Jobs avant annulation"
  fl list
  annuler_tout
  sleep 5
  echo "Jobs restants : $(FR running 2>/dev/null | wc -l | tr -d ' ')"
  titre "down SANS -v"
  docker compose down
  docker compose ps -a
  docker volume ls | grep -E "kafka-data|pg-data"
  echo "Conteneurs encore en vie : $(docker ps -q | wc -l | tr -d ' ')"
  docker ps --format '{{.Names}}'
  docker system df
  ;;

# =====================================================================================
archive)
  cd .. || exit 1
  rm -f s1-vitals-stream/S4_KORICH_Marwan.zip
  zip -qr s1-vitals-stream/S4_KORICH_Marwan.zip s1-vitals-stream \
    -x 's1-vitals-stream/.venv/*' 's1-vitals-stream/logs/*' 's1-vitals-stream/data/*' \
       's1-vitals-stream/*.zip' 's1-vitals-stream/captures_s2/*' '*.DS_Store' '*__pycache__*'
  unzip -l s1-vitals-stream/S4_KORICH_Marwan.zip | tail -1
  ;;

*) echo "Partie inconnue : $PARTIE"; exit 1 ;;
esac
