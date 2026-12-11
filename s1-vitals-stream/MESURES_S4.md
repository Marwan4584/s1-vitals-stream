# Mesures — séance 4

Traitement de flux avec Apache Flink : fenêtres glissantes par patient et alertes.
Toutes les valeurs viennent des sorties brutes de `captures_s4/` (une par partie), produites le 11/12/2026 par `s4.sh`.

## Adaptations à mon dossier

- Mon broker utilise l'image `confluentinc/cp-kafka:7.8.0`. Les outils s'appellent `kafka-topics`, `kafka-consumer-groups` et `kafka-console-consumer`, et non `/opt/kafka/bin/*.sh`. La console consumer de Kafka 3.8 prend `--property print.key=true` et non `--formatter-property`.
- **Pas d'Airflow dans mon dossier.** Mon `docker-compose.yml` ne contient aucun service Airflow, ni de dossier `dags/` : le livrable de la séance 3 n'est pas dans `s1-vitals-stream/`. Les lignes « Airflow » de la mesure 1 sont donc sans objet, et l'étape `docker compose stop airflow-*` n'a rien eu à arrêter.
- Les `SELECT` que l'énoncé fait coller dans le client interactif ont été soumis tels quels, lus dans `flink/sql/10_lecture.sql` et `20_fenetres.sql`, mais avec `INSERT INTO` une table `print` temporaire. Les lignes sortent alors horodatées dans les logs du TaskManager, ce qui permet de compter les lignes, les vagues et les délais au lieu de les lire à l'écran.
- Les métriques (débit, watermarks, `numLateRecordsDropped`, Busy et Backpressured) ont été lues par l'API REST de Flink (`outils/flink_rest.py`), qui alimente aussi l'interface web sur `localhost:8081`.

## Incidents rencontrés pendant la séance

1. **Topic `mimic-vitals` absent.** Le nettoyage de la séance 2 avait détruit les volumes : au premier lancement, `kafka-data` et `pg-data` ont été recréés vides. Le topic a été recréé à 6 partitions, puis le producteur et le consommateur ont été relancés. Au premier essai, mon script ne l'avait pas recréé, et le job Flink restait en `RESTARTING` sans rien lire : c'est exactement le piège annoncé par l'énoncé.
2. **Job d'alerte non soumis.** Dans `30_alertes.sql`, un commentaire `-- seuil bas` placé après le `;` final empêchait le client SQL de voir la fin de l'instruction. Le client l'a ignorée sans message d'erreur. Correction : plus rien après le `;`.
3. **Mise en veille du Mac** pendant la partie 4.3 : deux pauses de 944 s et 1 205 s entre deux vagues de fenêtres. Au réveil, Flink a émis d'un coup les fenêtres en attente (vagues de 83 et 72 lignes). Ces vagues sont écartées des mesures d'intervalle ; la ligne de base de la mesure 5 vient de la partie 6.2, mesurée sans interruption.

---

## Partie 1 — Remise en route

| Contrôle | Valeur relevée |
|---|---|
| Volumes kafka-data et pg-data présents, topic recréé ou non | volumes recréés vides (détruits en fin de séance 2) ; **topic recréé** à 6 partitions |
| Nombre de partitions de mimic-vitals | 6 |
| Consumer groups listés par le broker | `vitals-persister` |
| Nombre de lignes dans vitals_raw | 0 au premier démarrage (volume neuf) ; 421 puis 903 lignes, 12 patients, une minute après la recréation du topic |

### Mesure 1 — budget mémoire

| Grandeur | Valeur relevée |
|---|---|
| Mémoire allouée au moteur Docker | 4 108 828 672 octets = 3,83 Gio (sous les 6 Go recommandés) |
| Pile S1+S2+S3 complète, Airflow compris | sans objet : pas d'Airflow dans le dossier |
| Pile après stop des deux services Airflow | 518 Mio (kafka 415, postgres 32, consumer 48, producer 24) |
| Pile avec Flink | 1 780 Mio au démarrage (TM 597, JM 636, kafka 475), 1 951 Mio en charge de travail |

### Plages du simulateur (PLAGES dans producer/producer.py)

| Grandeur | Plage simulée |
|---|---|
| HR | 55 – 115 bpm (loi uniforme) |
| SPO2 | 90 – 100 % |
| ABP_SYS | 95 – 145 mmHg |

**Question 1.1.** Oui pour un relevé isolé : la plage simulée va jusqu'à 115, donc environ un relevé HR sur quatre dépasse 100 bpm (15/60 de la plage), mais jamais le seuil sévère de 130. Non pour la moyenne : une loi uniforme sur 55–115 a une moyenne de 85 et un écart-type de 60/√12 ≈ 17,3 bpm, et la moyenne de 20 relevés a un écart-type divisé par √20, soit ≈ 3,9 bpm. Atteindre 100 demanderait un écart de près de 4 écarts-types, ce qui n'arrive pratiquement jamais : la plus haute moyenne relevée sur une fenêtre complète est 98,3 bpm (mesure 5).

### Paramétrage des fenêtres

| Paramètre | Valeur | Justification |
|---|---|---|
| Largeur L | 60 s | assez longue pour qu'un pic isolé pèse peu (persistance), assez courte pour rester réactive |
| Pas P | 10 s | une évaluation toutes les 10 s pour seulement L/P = 6 copies de chaque relevé |
| Nombre minimal de relevés | 10 | environ la moitié des ~21 relevés HR d'une fenêtre complète : écarte les fenêtres incomplètes |

## Partie 2 — Flink dans le Compose

| Décision | Valeur | Contrainte |
|---|---|---|
| Port hôte en face de 8081 | 8081 | libre sur le poste |
| parallelism.default | 2 | ≤ slots et ≤ 6 partitions ; laisse 2 slots à un second job |
| taskmanager.numberOfTaskSlots | 4 | permet deux jobs de parallélisme 2 |
| `chmod` du JAR | 644 | `-rw-r--r-- root root 5602516 flink-sql-connector-kafka-3.4.0-1.20.jar` dans l'image |
| `command` | `jobmanager` / `taskmanager` | |
| `depends_on` du TaskManager | `condition: service_healthy` | |

### Mesure 2 — cluster Flink

| Grandeur | Valeur relevée |
|---|---|
| TaskManagers enregistrés | 1 |
| Total Task Slots | 4 |
| Slots disponibles après WordCount | 4 |
| Statut final WordCount | FINISHED (durée d'exécution 732 ms) |
| Délai up -d → JobManager healthy | 6,4 s |

**Question 2.1.** Un job de flux ne se termine pas et garde ses slots : avec un job de parallélisme 2, il ne resterait que 4 − 2 = 2 slots disponibles, comme relevé en partie 5 (`slots-available=2` pendant le job d'alerte). Le cluster peut donc faire tourner 2 jobs de flux de parallélisme 2 en même temps ; c'est ce qu'il a fait en 6.2 (job d'alerte et job de contrôle, `slots-available=0`), et un troisième attendrait puis échouerait en `NoResourceAvailableException`.

## Partie 3 — Lecture du flux

| Décision | Valeur |
|---|---|
| 'topic' | mimic-vitals |
| 'properties.bootstrap.servers' | kafka:9092 |
| 'properties.group.id' | flink-vitals-s4 |
| Précision TO_TIMESTAMP_LTZ | 3 |
| Métadonnée de kafka_ts | 'timestamp' |
| Tolérance du watermark | 5 s |
| 'json.ignore-parse-errors' | false |

**Question 3.1.** `false` fait échouer le job immédiatement sur un message mal formé : une erreur de DDL ou de schéma se voit tout de suite au lieu d'être cachée. `true` ignore la ligne fautive et continue : un seul message corrompu ne peut pas arrêter la surveillance des douze lits. Je garde `false` en TP, où l'on veut voir ses erreurs, et je prendrais `true` en production de réanimation, à condition de compter et de surveiller les lignes ignorées (métrique, ou topic de rejet), car interrompre toute la surveillance pour un message illisible est pire que de perdre ce message.

### Relevé de lecture

| Contrôle | Valeur relevée |
|---|---|
| Partitions distinctes observées dans kafka_partition | 5 (230 lignes HR en une minute) |
| Partition jamais observée | **la partition 2** |
| Consumer groups pendant le job | `vitals-persister`, `flink-vitals-s4` |
| Le consommateur S2 a-t-il décroché ? | non : il continue d'insérer des lots de 54 à 71 lignes, sans doublon |

Répartition observée : P0 = P005, P010, P012 ; P1 = P007 ; P2 = aucun patient ; P3 = P003, P008, P009 ; P4 = P002, P006, P011 ; P5 = P001, P004. C'est la même répartition murmur2 qu'en séance 2 (3, 1, 0, 3, 3, 2).

### Mesure 3 — temps événementiel / temps de traitement

| Grandeur | Valeur relevée |
|---|---|
| ecart_bus_s le plus fréquent | 0 (384 lignes sur 384) |
| ecart_traitement_s le plus fréquent | 0 (384 sur 384) |
| ecart_traitement_s max | 0 |
| ecart_traitement_s juste après redémarrage du producteur | 0 dès la première ligne (360 lignes sur 360) |

`TIMESTAMPDIFF(SECOND, …)` tronque à la seconde : les écarts sont tous inférieurs à une seconde. Le producteur, le broker et Flink tournent sur la même machine. Comportement observé à la reprise : **l'écart revient immédiatement à sa valeur nominale**. Pendant la coupure, c'est le producteur qui était arrêté : rien n'a été écrit dans le topic, il n'y a donc aucun arriéré à rattraper. Cela dépend du contenu du topic et de `scan.startup.mode`, pas de Flink : avec `earliest-offset`, ou si c'était le job qui avait été arrêté pendant que le producteur écrivait, on verrait un écart élevé qui décroît.

## Partie 4 — Fenêtres

### Mesure 4 — watermark bloqué

| Grandeur | Avant correction | Après correction |
|---|---|---|
| Lignes de résultat après 3 min | **0** | — |
| numRecordsOutPerSecond de la source | 12,4 puis 12,0 enr./s (6,2 et 6,0 par sous-tâche) | — |
| Watermark de chaque sous-tâche source | sous-tâche 0 : avance (14:37:08 UTC, retard 5 014 ms = tolérance) ; **sous-tâche 1 : aucun (Long.MIN_VALUE)** | — |
| Watermark global de l'opérateur de fenêtre | aucun (Long.MIN_VALUE) sur les deux sous-tâches de GlobalWindowAggregate | — |
| table.exec.source.idle-timeout | — | 10 s (10 fois l'intervalle de production de 1 s) |
| Délai avant la première ligne | — | 19,5 s |
| Intervalle entre deux vagues | — | 10,0 s (médiane 10,08 s) |
| Lignes par vague | — | 12 |

La sous-tâche 1 lit la partition 2, qui ne reçoit aucun patient. Son watermark ne décolle jamais de Long.MIN_VALUE, et comme le watermark de l'opérateur de fenêtre est le minimum de ses entrées, aucune fenêtre ne se ferme. Une fois l'idle-timeout posé, la même requête, sans une virgule de changée, émet une ligne par patient toutes les 10 s.

**Question 4.1.** Le nombre de lignes par vague est exactement 12, un par patient : aucun patient ne manque, car chacun émet un relevé HR toutes les ~3 s en moyenne. Les seules vagues plus grandes (83 et 72 lignes) ont suivi les mises en veille du Mac : au réveil, le watermark a sauté de plusieurs bornes d'un coup et toutes les fenêtres en attente ont été émises ensemble. Chaque relevé est compté dans plusieurs fenêtres parce qu'une fenêtre HOP de largeur L est recalculée tous les P : les fenêtres se recouvrent, et un relevé appartient à toutes celles dont l'intervalle contient son horodatage. Avec L = 60 s et P = 10 s, c'est exactement L/P = 6 fenêtres.

### Mesure 5 — ligne de base HR

Relevée en partie 6.2, débit nominal, 120 lignes sans interruption.

| Grandeur | Valeur relevée |
|---|---|
| hr_moyen min / max | 63,2 / 98,3 bpm |
| hr_max max | 114,9 bpm |
| nb_releves typique (fenêtre complète) | 21 (de 14 à 33) |
| nb_releves premières fenêtres | 2 à 9 |

En partie 4.3, des fenêtres de 1 à 3 relevés seulement (au réveil du Mac) ont atteint 111,5 bpm de moyenne : c'est exactement le bruit que le critère de représentativité doit écarter.

| Paramètre | Valeur | Justification |
|---|---|---|
| Seuil haut hr_moyen | 110 | 100 est la tachycardie clinique, mais la moyenne simulée plafonne à 98,3 : à 100, l'alerte serait inerte sur ce flux, et à 90 elle se déclencherait sur du bruit. 110 laisse ~12 bpm de marge au-dessus de la ligne de base et reste sous l'épisode injecté (136–138). |
| Seuil bas hr_moyen | 50 | bradycardie clinique < 50, très en dessous du minimum observé (63,2). |
| nb_releves minimal | 10 | environ la moitié des 21 relevés d'une fenêtre complète ; écarte les premières fenêtres (2 à 9 relevés) et celles de 1 à 3 relevés qui ont atteint 111,5. |

### Mesure 6 — événements en retard

| Grandeur | Valeur relevée |
|---|---|
| Relevés envoyés par l'injecteur (RETARD_MS=120000, DUREE_S=30) | 60 (0 non livré) |
| numLateRecordsDropped avant | 0 |
| numLateRecordsDropped après | **0** (puis 8 à la fin de l'injection à l'heure) |
| Alerte produite ? | non : la moyenne de P003 reste à 83,7–85,8 bpm, aucune fenêtre au-dessus de 110 |
| hr_moyen de P003 avant / au pic (RETARD_MS=0) | 84,5 / 130,6 bpm (131 relevés dans la fenêtre) |
| Délai entre le lancement de l'injecteur et la première fenêtre au-dessus du seuil haut | 23,6 s (hr_moyen = 119,8) |

Les 60 relevés en retard n'ont laissé aucune trace dans les fenêtres : ils ont bien été écartés. Le compteur `numLateRecordsDropped` de l'opérateur `GlobalWindowAggregate` est pourtant resté à 0. Le plan est en deux phases (`LocalWindowAggregate` → `GlobalWindowAggregate`) : selon toute vraisemblance, les retardataires ont été écartés dès la phase locale, qui ne publie pas ce compteur, et le compteur global ne voit pas ce rejet. Le rejet était donc réellement silencieux, ce qui renforce le propos de la section 4.5. Les 8 rejets comptés plus tard viennent de l'injection à l'heure ; je n'en ai pas établi l'origine exacte.

Montée de la moyenne pendant l'injection à l'heure, toutes les 10 s : 82,2 → 109,7 → 119,8 → 125,5 → 127,3 → 129,1 → 130,6.

**Question 4.2.** Première manière, sur le watermark : augmenter la tolérance (par exemple à 150 s pour couvrir un retard de 120 s), pour que les relevés en retard tombent encore dans une fenêtre ouverte. Cela coûte directement en latence, puisque chaque alerte attend désormais cette tolérance avant d'être émise, et en mémoire, puisque les fenêtres restent ouvertes plus longtemps. Seconde manière, sans toucher au watermark : ne pas jeter les retardataires mais les dériver vers une sortie latérale (un topic de relevés tardifs, ré-agrégés ou au moins signalés), ou accepter des mises à jour tardives des fenêtres déjà émises. Cela coûte en complexité : un second flux à consommer, et des alertes qui peuvent arriver ou être corrigées après coup.

## Partie 5 — Alertes

Topic `vitals-alerts` : **3 partitions**. Le débit d'alertes est 100 à 1 000 fois plus faible que celui des relevés, donc 3 partitions suffisent largement ; l'ordre par patient est garanti par la clé, pas par le nombre de partitions.

| Décision | Valeur |
|---|---|
| 'key.fields' | patient_id |
| 'sink.partitioner' | default (partitionneur du client Kafka Java : murmur2 sur la clé) |
| Partitionneur de l'injecteur | murmur2_random |

| Contrôle | Valeur relevée |
|---|---|
| JobID du job d'alerte | 3ab1a53c3333d4fcb779dd7aa0f272c0 |
| Statut flink list et slots disponibles | RUNNING ; 2 slots disponibles sur 4 |
| Clé affichée et partition atteinte | `P003` (chaîne brute, pas un objet JSON), partition 0 |
| Alertes d'un même patient dans la même partition ? | oui : les 14 alertes de P003 sont dans la partition 0 |
| severite observée | ALERTE (hr_moyen de 117,4 à 129,x, toujours sous 130 avec HR_CIBLE=136) |
| Nombre d'alertes pendant l'épisode de 120 s | 14 |

Exemple de message : `{"patient_id":"P003","window_start":"2026-12-11T15:18:00","window_end":"2026-12-11T15:19:00","vital_type":"HR","hr_moyen":117.4,"hr_max":142.4,"nb_releves":20,"dernier_event_ms":1797002339578,"severite":"ALERTE","emitted_at":"2026-12-11T15:19:06.232Z"}`

**Question 5.1.** Ce n'est pas un défaut du job : chaque fenêtre glissante qui dépasse le seuil est une observation vraie, et un épisode de 120 s couvre une douzaine de fenêtres décalées de 10 s, d'où 14 alertes. Pour qu'un humain ne reçoive qu'une notification par épisode, il faut une déduplication avec état par patient : ouvrir un épisode à la première alerte, ignorer les suivantes tant qu'il est actif, le fermer après un délai sans alerte (ou au retour sous un seuil plus bas, par hystérésis), et ne notifier qu'à l'ouverture, plus éventuellement au passage en CRITIQUE. Ce traitement a sa place en aval du topic `vitals-alerts`, dans le consommateur de notification : le topic doit garder toutes les observations pour l'export Prometheus (S5) et l'archivage (S6).

## Partie 6 — Latence et charge

### Mesure 7 — latence de bout en bout

| Grandeur | Valeur relevée |
|---|---|
| t0_ms affiché par l'injecteur | 1797002491482 |
| CreateTime de la première alerte de l'épisode (ms) | 1797002505586 |
| dernier_event_ms de cette alerte | 1797002499564 |
| Latence de détection = CreateTime − t0_ms | **14 104 ms** |
| Latence de traitement = CreateTime − dernier_event_ms | **6 022 ms** |
| Latence de traitement sur la dixième alerte de l'épisode | 5 974 ms |

L'épisode de la mesure 7 (HR_CIBLE=138) a démarré 37 s après la fin de celui de la partie 5. La toute première alerte lue (CreateTime − t0 = 4 056 ms, fenêtre 15:20:30–15:21:30) portait encore sur des relevés de l'épisode précédent : son `dernier_event_ms` est antérieur à t0. J'ai donc pris la première alerte dont la fenêtre contient des relevés du nouvel épisode. Pour la même raison, la moyenne partait déjà de 121 et la détection de 14,1 s est optimiste. Les deux mesures prises sur une ligne de base propre donnent : 12,3 s pour la première alerte de la partie 5, dont la fenêtre était encore partielle car le job venait de démarrer, et **23,6 s** pour la première fenêtre au-dessus de 110 en partie 4.5, qui est la valeur représentative d'un patient qui se dégrade depuis un état normal. La latence de traitement est stable : 5,7 à 6,2 s sur les alertes 2 à 13, dont 5 s de tolérance du watermark. Le passage en CRITIQUE a lieu à la 7e alerte (hr_moyen = 130,6).

**Question 6.1.** Latence de détection ≈ (1) le temps pour que la moyenne glissante franchisse le seuil + (2) l'attente de la prochaine borne de fin de fenêtre + (3) l'attente du watermark et le traitement. (1) : avec 2 relevés injectés par seconde à 136 contre ~0,33 relevé normal à 85, la moyenne d'une fenêtre de 60 s dépasse 110 quand environ la moitié de ses relevés sont injectés, soit après ~10 à 12 s d'épisode. (2) : entre 0 et P = 10 s, ~5 s en moyenne. (3) : la tolérance de 5 s, plus environ 1 s jusqu'au relevé suivant qui fait avancer le watermark, plus quelques dizaines de ms de calcul et d'écriture Kafka, soit les ~6 s mesurés. Total : ~11 + ~6 + ~6 ≈ 23 s, cohérent avec les 23,6 s de la partie 4.5. Le terme (2) peut se réduire sans rien dégrader de la détection, en diminuant P, au prix d'un état plus lourd (L/P copies de chaque relevé). Le terme (1) ne peut pas se réduire sans perdre la persistance : il faudrait raccourcir L ou baisser le seuil, et alors un pic isolé ferait basculer la moyenne.

### Mesure 8 — comportement en charge

| Grandeur | INTERVAL_S nominal (1 s) | INTERVAL_S = 0,1 |
|---|---|---|
| Débit en entrée du job (numRecordsOutPerSecond de la source) | 13,0 enr./s | métrique : 12,0 enr./s ; offsets : ≈ 115 enr./s |
| Busy (max) / Backpressured (max), chaîne source + agrégation locale | 1 / 0 ms/s | 7 / 0 ms/s |
| Busy (max) / Backpressured (max), opérateur de fenêtre global | 1 / 0 ms/s | 2 / 0 ms/s |
| nb_releves typique dans une fenêtre | 21 (14 à 33) | 193 (174 à 207) |
| Lag du consumer group du job Flink (flink-vitals-s4) | 12 | 216 |
| Lag de vitals-persister, pour comparaison | 35 | 120 |
| Mémoire du conteneur vitals-flink-tm | 761,7 Mio / 1,56 Gio | 805,1 Mio / 1,56 Gio |

La métrique de débit lue en charge est restée à 12 enr./s. Les autres relevés montrent pourtant que le facteur 10 est bien arrivé : les fenêtres contiennent 9 fois plus de relevés, et les offsets commités du groupe Flink ont avancé de 21 888 messages en ~190 s, soit ≈ 115 messages/s. Elle n'était manifestement pas à jour au moment de la lecture. Le job encaisse le facteur 10 sans difficulté : Busy au plus 7 ms par seconde (0,7 %), aucune contre-pression, lag stable à ~2 s de trafic (les offsets ne sont publiés qu'aux checkpoints, toutes les 30 s), et +43 Mio de mémoire seulement. Les fenêtres restent émises toutes les 10 s par vagues de 12, avec une moyenne beaucoup plus resserrée (82,7 à 87,1) puisqu'elle porte sur ~190 relevés.

### Le slot manquant (parallélisme 6)

| Grandeur | Valeur relevée |
|---|---|
| État du job pendant les 60 premières secondes | RESTARTING en permanence (relevé toutes les ~5 s pendant 100 s) |
| Délai avant la première erreur, et message exact | ~40 s après la soumission (16:29:55) : `org.apache.flink.runtime.jobmanager.scheduler.NoResourceAvailableException: Could not acquire the minimum required resources.` ; répétée à 16:30:10 et 16:30:35 |

Le job ne passe pas en FAILED : les checkpoints étant activés, la stratégie de redémarrage par défaut le relance indéfiniment, et il boucle en RESTARTING en relevant la même exception à chaque tentative. Le job resoumis en parallélisme 2 démarre aussitôt en RUNNING (`slots-available=2`), et le producteur est revenu à `intervalle=1.0s`.

**Question 6.2.** Première façon : passer `taskmanager.numberOfTaskSlots` à 6 sur le TaskManager existant. Cela ne crée aucun processus, mais les 1 400 Mo de la JVM sont alors partagés entre 6 slots au lieu de 4 : la mémoire gérée par slot tombe d'un tiers, et pour garder la même marge pour les fenêtres il faudrait relever `taskmanager.memory.process.size` et la limite du conteneur d'environ 50 %. Seconde façon : ajouter un TaskManager (`docker compose up -d --scale flink-taskmanager=2` après avoir retiré son `container_name`), ce qui donne 8 slots mais coûte un second processus de 1 400 Mo (limite de 1 600 Mo), soit ~0,8 Gio de plus que les 1,95 Gio déjà consommés, pour 3,83 Gio alloués à Docker : on passerait au ras du budget. C'est la seconde façon, ajouter des TaskManagers à la demande et automatiquement, qui relève de la séance 5, où c'est Kubernetes et non `docker compose` qui maintient et dimensionne les processus.

## Nettoyage

| Contrôle | Valeur relevée |
|---|---|
| Jobs Flink restants avant down | 1 (le job d'alerte), annulé ; 0 restant |
| Volumes kafka-data et pg-data après down | présents (`s1-vitals-stream_kafka-data`, `s1-vitals-stream_pg-data`) |
| Conteneurs encore en vie | 0 |

`docker system df` : 16 images (6,0 Go), 5 volumes locaux (83 Mo).

**Question 7.1.** (a) L'état des fenêtres en cours est perdu : il ne vivait qu'en mémoire du TaskManager (backend `hashmap`), et les fenêtres non encore fermées ne seront jamais émises. (b) Les offsets déjà publiés par le groupe `flink-vitals-s4` restent dans `__consumer_offsets`, mais ce n'est qu'un affichage : Flink ne s'en sert pas pour reprendre, il se fie à ses checkpoints, et un nouveau job en `latest-offset` repartira du flux vivant. (c) Les alertes déjà écrites dans `vitals-alerts` restent dans le topic, que Kafka conserve selon sa rétention et que le volume `kafka-data` préserve, puisque le down est fait sans `-v`. Avec `docker compose down` sans annuler le job, c'est la réponse (a) qui change : le job est interrompu sans être annulé, et l'état de ses fenêtres et ses offsets figurent dans son dernier checkpoint. Le job peut alors être repris depuis ce checkpoint, à condition que celui-ci soit conservé hors du conteneur (sinon il disparaît avec lui), au lieu de repartir de zéro.
