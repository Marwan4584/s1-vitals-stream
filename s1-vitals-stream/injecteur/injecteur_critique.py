"""Injecteur d'épisode critique — séance 4.

Publie, EN PLUS du producteur, un épisode de tachycardie sur un seul patient,
dans le même topic, avec la même clé et le même format que la séance 1.

Exemples :
    DUREE_S=120 python injecteur/injecteur_critique.py
    RETARD_MS=120000 DUREE_S=30 python injecteur/injecteur_critique.py
"""
import json
import os
import random
import time

from confluent_kafka import Producer

# (1) Configuration par l'environnement, avec défauts utilisables depuis l'hôte
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("VITALS_TOPIC", "mimic-vitals")
PATIENT = os.getenv("PATIENT_ID", "P003")
HR_CIBLE = float(os.getenv("HR_CIBLE", "136"))
DUREE_S = float(os.getenv("DUREE_S", "90"))
PERIODE_S = float(os.getenv("PERIODE_S", "0.5"))
RETARD_MS = int(os.getenv("RETARD_MS", "0"))

non_livres = 0


def rapport_livraison(err, msg):
    global non_livres
    if err is not None:
        non_livres += 1
        print(f"[ERREUR] livraison échouée : {err}")


# (2) Construction du producteur : même fiabilité ET même partitionneur qu'en séance 1
def creer_producteur() -> Producer:
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "vitals-injecteur-s4",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
        # Ligne décisive : même hachage que le client Java de Flink
        "partitioner": "murmur2_random",
    })


def main() -> None:
    producteur = creer_producteur()
    t0_ms = int(time.time() * 1000)
    print(f"t0_ms={t0_ms} patient={PATIENT} cible={HR_CIBLE} bpm "
          f"durée={DUREE_S}s période={PERIODE_S}s retard={RETARD_MS}ms")

    # (3) Boucle d'injection
    envoyes = 0
    fin = time.monotonic() + DUREE_S
    while time.monotonic() < fin:
        releve = {
            "patient_id": PATIENT,
            # On RETRANCHE le retard : au-delà de la tolérance du watermark,
            # le relevé tombe dans une fenêtre DÉJÀ FERMÉE.
            "event_time": int(time.time() * 1000) - RETARD_MS,
            "vital_type": "HR",
            "value": round(random.gauss(HR_CIBLE, 3.0), 1),
            "unit": "bpm",
        }
        producteur.produce(
            topic=TOPIC,
            key=PATIENT.encode("utf-8"),
            value=json.dumps(releve).encode("utf-8"),
            on_delivery=rapport_livraison,
        )
        producteur.poll(0)
        envoyes += 1
        time.sleep(PERIODE_S)

    # (4) Bilan
    restants = producteur.flush(10)
    print(f"envoyés={envoyes} non_livrés={non_livres + restants} t0_ms={t0_ms}")


if __name__ == "__main__":
    main()
