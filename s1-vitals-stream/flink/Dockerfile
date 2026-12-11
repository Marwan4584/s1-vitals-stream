# Image Flink figée + connecteur Kafka pour l'API Table/SQL
FROM flink:1.20.5-scala_2.12-java17

ARG CONNECTOR=3.4.0-1.20

# Le JAR atterrit dans /opt/flink/lib/ : chargé par le JobManager ET le TaskManager
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${CONNECTOR}/flink-sql-connector-kafka-${CONNECTOR}.jar \
    /opt/flink/lib/

# ADD depuis une URL crée le fichier en 0600 : illisible par l'utilisateur flink (uid 9999).
# Sans ce chmod -> "Could not find any factory for identifier 'kafka'" au premier CREATE TABLE.
RUN chmod 644 /opt/flink/lib/flink-sql-connector-kafka-${CONNECTOR}.jar
# Pas de USER : le point d'entrée officiel repasse déjà en utilisateur flink au démarrage.
