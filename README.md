
# Pedali Big Data

## Présentation

Pedali Big Data est une plateforme distribuée d'analyse
de données pour un service de mobilité partagée
(vélos et trottinettes en libre-service).

Ce projet est réalisé dans le cadre du module
Écosystème Big Data 2.

- Établissement : EMSI
- Niveau : 5ème année
- Année universitaire : 2026-2027

## Objectifs

- Collecter les événements des trajets avec Apache Kafka.
- Traiter les données historiques avec SparkCore et Spark SQL.
- Analyser les événements en quasi-temps réel.
- Mettre en place une architecture Bronze, Silver et Gold.
- Stocker les données avec MinIO, Parquet et Delta Lake.
- Analyser le réseau des stations avec GraphX et GraphFrames.
- Identifier les stations nécessitant un rééquilibrage.
- Visualiser les indicateurs dans un tableau de bord.

## Stack technique

| Technologie | Version cible |
|-------------|---------------|
| Apache Spark | 3.5.9 |
| PySpark | 3.5.9 |
| Python | 3.10 |
| Java | 17 |
| Scala | 2.12 |
| Apache Kafka | 3.9.1 |
| Delta Lake | 3.3.2 |
| GraphFrames | A valider |
| MinIO | A valider |
| JupyterLab | A valider |
| Docker Compose | 5.1.2 |
| Streamlit | A valider |

## Architecture

Producer Python -> Kafka -> Apache Spark -> MinIO

Couches du Data Lake :

- Bronze : données brutes.
- Silver : données nettoyées et enrichies.
- Gold : indicateurs métier et analyses de graphes.

## Structure du projet

- config/ : configurations.
- docker/ : images Docker personnalisées.
- data/ : référentiels.
- producer/ : génération des événements.
- notebooks/ : expérimentations PySpark.
- src/batch/ : traitements batch.
- src/streaming/ : traitements streaming.
- src/graphframes/ : analyses GraphFrames.
- graphx/ : analyses GraphX en Scala.
- dashboard/ : visualisation des indicateurs.
- scripts/ : scripts utilitaires.
- tests/ : tests et validation.
- docs/ : documentation et rapport.

## Avancement

- [x] Phase 0 : Préparation de l'environnement local.
- [x] Phase 1 : Infrastructure Docker.
- [x] Phase 2 : Génération des données.
- [x] Phase 3 : SparkCore et RDD.
- [x] Phase 4 : Spark SQL et DataFrames.
- [x] Phase 5 : Structured Streaming.
- [x] Phase 6 : Pipeline de production.
- [x] Phase 7 : GraphFrames.
- [ ] Phase 8 : GraphX.
- [ ] Phase 9 : Dashboard.
- [ ] Phase 10 : Tests et documentation.


## Lancement du projet

### Prérequis

- Docker Desktop
- Docker Compose
- Git

### Configuration

Copier le fichier `.env.example` vers `.env`.

Configurer le mot de passe MinIO et le token Jupyter.

### Construction et démarrage

```bash
docker compose build
docker compose up -d
docker compose ps
```

### Interfaces disponibles

| Service | URL |
|---------|-----|
| Spark Master | http://localhost:8080 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |
| Spark Application UI | http://localhost:4040 |
| MinIO Console | http://localhost:9001 |
| JupyterLab | http://localhost:8888 |

Kafka est accessible depuis Windows sur localhost:9092.

Créer le topic Kafka `trips` avec 3 partitions
et le bucket MinIO `lake` avant les traitements métier.

### Tests réalisés

- Cluster Spark : 2 Workers actifs et 4 coeurs.
- Kafka : création du topic trips avec 3 partitions.
- MinIO : création du bucket lake.
- SparkCore : calcul distribué RDD réussi.
- S3A : lecture et écriture Parquet réussies.
- Delta Lake : écriture, lecture et historique validés.
- GraphFrames : sommets, arêtes et degrés validés.
- Structured Streaming : intégration Kafka-Spark-MinIO.
- Checkpoint : reprise de 2 à 3 événements.
- Aucun doublon technique pendant le test de reprise.


## Generation des donnees Pedali

### Installation des dependances

```bash
python -m pip install -r producer/requirements.txt
```

### Generation du referentiel des stations

```bash
python producer/generate_stations.py
```

### Generation des donnees historiques

```bash
python producer/producer.py --mode file --n 50000
```

### Tests de qualite

```bash
python tests/test_data_quality.py
```

### Publication Kafka en temps reel

```bash
python producer/producer.py --mode kafka --rate 20
```

Utiliser Ctrl+C pour arreter le producteur.

### Importation dans MinIO

Sous Windows PowerShell :

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\upload_history.ps1
```

### Resultats de validation

| Indicateur | Resultat |
|---|---:|
| Stations | 400 |
| Villes | 4 |
| Capacite totale | 19667 |
| Evenements historiques | 50000 |
| Evenements uniques | 49024 |
| Doublons | 976 |
| Taux de doublons | 1.95 % |
| Retards injectes | 4.79 % |
| Evenements desordonnes | 2369 |
| Desordre maximal | 898 secondes |
| Trajets distincts | 16484 |
| Trajets termines uniques | 15115 |
| Chiffre d'affaires simule | 294120.35 MAD |
| Tests Data Quality | 11/11 |
| Messages du test Kafka | 1200 |
| Verification SHA-256 | SUCCESS |

### Scenarios metier simules

- Flux pendulaires du matin et du soir.
- Station deficitaire S-CAS-002.
- Boucle touristique a Marrakech.
- Vehicule V-EB-FAULT-001 en panne repetitive.
- Evenements tardifs jusqu'a 15 minutes.
- Doublons sur la cle trip_id et status.

Les donnees sont synthetiques et reproductibles
avec une seed fixe pour le mode historique.


## SparkCore et RDD

Notebook : notebooks/04_sparkcore_rdd.ipynb

### Traitements realises

- Chargement distribue depuis MinIO avec sc.textFile().
- Conversion des messages JSON avec map().
- Filtrage des trajets termines avec filter().
- Dedoublonnage par trip_id et status.
- Calcul du chiffre d'affaires avec reduceByKey().
- Calcul de la duree moyenne par ville et vehicule.
- Identification du Top 5 des stations.
- Analyse du Lineage avec toDebugString().
- Analyse du DAG, des Stages et du Shuffle.
- Demonstration de la Lazy Evaluation.
- Demonstration du recalcul des RDD.

### Resultats metier

| Indicateur | Resultat |
|---|---:|
| Evenements bruts | 50000 |
| Evenements uniques | 49024 |
| Doublons supprimes | 976 |
| Trajets termines uniques | 15115 |
| Chiffre d'affaires brut | 299609.77 MAD |
| Chiffre d'affaires nettoye | 294120.35 MAD |
| Surestimation due aux doublons | 5489.42 MAD |
| Taux de surestimation | 1.87 % |

### Chiffre d'affaires par ville

| Ville | Montant MAD |
|---|---:|
| Casablanca | 118596.49 |
| Rabat | 71688.82 |
| Marrakech | 58661.65 |
| Tanger | 45173.39 |

### Performances observees

| Traitement | Duree |
|---|---:|
| Lecture et comptage MinIO | 2.510 s |
| Chiffre d'affaires | 1.894 s |
| Duree moyenne | 0.562 s |
| Top 5 stations | 0.973 s |
| DAG complet sans cache explicite | 2.342 s |

### Analyse du DAG

- Job 18 : SUCCEEDED.
- 3 Stages : 31, 32 et 33.
- 12 Tasks executees avec succes.
- Premier Shuffle : 2.9 MiB.
- Deuxieme Shuffle : 808 octets.

Les temps d'execution sont des mesures experimentales
obtenues sur le cluster local.

### Export des resultats

data/results/rdd_results.json


## Spark SQL et DataFrames

Notebook : notebooks/05_spark_sql_dataframes.ipynb

### Traitements realises

- Definition des schemas explicites avec StructType.
- Chargement des donnees JSON depuis MinIO.
- Validation des champs obligatoires.
- Dedoublonnage par trip_id et status.
- Agregations avec DataFrames et Spark SQL.
- Comparaison automatique des resultats avec les RDD.
- Jointure Broadcast avec le referentiel des stations.
- Analyse des trajets par ville et type de zone.
- Classification des trajets avec trip_band.
- Comparaison Python UDF et fonctions natives.
- Ecriture Parquet Snappy partitionnee par ville.
- Analyse des plans Catalyst avec explain(True).
- Verification du Partition Pruning.
- Benchmark RDD vs DataFrame.

### Resultats de validation

| Indicateur | Resultat |
|---|---:|
| Evenements bruts | 50000 |
| Evenements uniques | 49024 |
| Doublons supprimes | 976 |
| Trajets termines uniques | 15115 |
| Stations | 400 |
| Chiffre d'affaires | 294120.35 MAD |
| Surestimation due aux doublons | 5489.42 MAD |
| Groupes ville / zone | 23 |
| Stations sans correspondance | 0 |
| Incoherences de ville | 0 |
| Erreurs de classification | 0 |
| Doublons dans Silver | 0 |

### Benchmark RDD vs DataFrame

| Traitement | RDD | DataFrame | Speedup |
|---|---:|---:|---:|
| Chiffre d'affaires | 0.332 s | 0.123 s | 2.69x |
| Duree moyenne | 0.286 s | 0.097 s | 2.96x |
| Top 5 stations | 0.254 s | 0.088 s | 2.88x |

Protocole experimental :

- 15115 trajets termines.
- 4 partitions initiales.
- 4 partitions de Shuffle configurees.
- Donnees mises en cache.
- Une execution de prechauffage.
- 5 repetitions mesurees par traitement.
- Mediane des temps d'execution.
- AQE desactive pendant le benchmark.
- Egalite des resultats verifiee.

### Benchmark UDF vs fonctions natives

| Methode | Temps median |
|---|---:|
| Python UDF | 0.431 s |
| Fonctions natives | 0.259 s |

- Speedup : 1.66x.
- Reduction du temps : 39.94 %.
- Classifications identiques : 49024/49024.

### Couche Silver historique

Chemin : s3a://lake/silver/trips_history/

- Format : Parquet.
- Compression : Snappy.
- Partitionnement : city.
- Evenements uniques : 49024.
- Nombre de colonnes : 18.
- Taille approximative : 1.31 MiB.
- Temps d'ecriture : 4.265 s.

### Optimisations Spark SQL observees

- BroadcastHashJoin.
- InMemoryTableScan.
- CASE WHEN pour la classification native.
- Partition Pruning sur les fichiers Parquet.

### Export des resultats

data/results/sql_benchmark_results.json

### Limites experimentales

Les performances sont mesurees sur le cluster local
avec des donnees synthetiques deja preparees et
mises en cache.

Elles ne representent pas les performances de bout
en bout du pipeline.

Le Dataset Scala fait uniquement l'objet d'une
comparaison theorique.


## Spark Structured Streaming

Notebook : notebooks/06_structured_streaming.ipynb

### Traitements realises

- Lecture continue des evenements Kafka.
- Parsing JSON avec from_json et schema explicite.
- Affichage des micro-batches en Append Mode.
- Surveillance des requetes avec Spark UI.
- Stockage des evenements bruts dans MinIO.
- Aggregations par ville et statut en Complete Mode.
- Analyse des offsets Kafka.
- Gestion des evenements tardifs avec Watermark.
- Checkpointing persistant dans MinIO.

### Resultats experimentaux

| Indicateur | Resultat |
|---|---:|
| Publications Kafka | 2 |
| Evenements par publication | 1200 |
| Evenements stockes dans Bronze | 2400 |
| Messages Kafka uniques | 2400 |
| Doublons techniques | 0 |
| Partitions Kafka | 3 |
| Groupes ville / statut | 20 |
| Evenements ENDED bruts | 734 |
| Retard maximal | 894 s |
| Retard moyen | 25.32 s |
| Evenements retardes de plus de 10 min | 52 |
| Lignes rejetees par le Watermark | 38 |

### Performances du premier test

- Debit cible du Producer : 20 evenements/s.
- Debit moyen final affiche : 19.20 evenements/s.
- Debit moyen de traitement Spark UI : 132.26 evenements/s.
- Micro-batches non vides : 13.

### Configuration Streaming

- Spark : 3.5.9.
- Kafka : 3.9.1.
- Topic : trips.
- Mode : Micro-batch.
- Trigger Console : 5 secondes.
- Trigger Bronze : 10 secondes.
- Trigger Aggregation : 10 secondes.
- Watermark : 10 minutes.
- Fenetre de demonstration : 1 minute.

### Stockage MinIO

Bronze :

s3a://lake/bronze/trips_raw/

Checkpoint Bronze :

s3a://lake/checkpoints/bronze/trips_raw/

### Export des resultats

data/results/streaming_results.json

### Limites

Les donnees Bronze conservent les doublons metier.

Les evenements tardifs mesures selon le timestamp
Kafka ne correspondent pas necessairement aux
lignes rejetees par le Watermark.

L'absence de doublons techniques ne constitue pas
encore une validation complete de la reprise
Exactly-once apres interruption.



## Pipeline Streaming avance - Bronze, Silver et Gold

Notebook : notebooks/07_streaming_pipeline.ipynb

### Traitements realises

- Architecture Medallion Bronze, Silver et Gold.
- Validation des regles metier.
- Dedoublonnage Stateful avec Watermark.
- Jointure Stream-Static avec 400 stations.
- Classification native trip_band.
- Stockage Silver en Parquet Snappy.
- Partitionnement par ville et date.
- Tumbling Window de 10 minutes.
- Sliding Window de 10 minutes avec un pas de 5 minutes.
- Session Window de 5 minutes d'inactivite.
- Ecriture transactionnelle Delta Lake.
- Historique des transactions et Time Travel.
- Reprise apres interruption avec checkpoints.
- Validation des offsets et test d'idempotence.

### Resultats avant le test de reprise

| Indicateur | Resultat |
|---|---:|
| Evenements Bronze | 2400 |
| Evenements Silver | 2337 |
| Doublons supprimes par le State Store | 40 |
| Rejets par le Watermark | 23 |
| Trajets termines Silver | 716 |
| Chiffre d'affaires Silver | 13622.73 MAD |
| Comparaisons Gold / Batch reussies | 3/3 |

### Test de reprise

| Indicateur | Resultat |
|---|---:|
| Nouveaux messages Kafka confirmes | 3600 |
| Messages en echec | 0 |
| Bronze apres reprise | 6000 |
| Silver apres reprise | 5866 |
| Nouveaux evenements Silver | 3529 |
| Offsets manquants | 0 |
| Doublons techniques Silver | 0 |
| Doublons metier Silver | 0 |
| Anciennes lignes Gold perdues | 0 |

### Evolution des tables Delta Lake

| Table | Avant reprise | Apres reprise |
|---|---:|---:|
| Tumbling | 7 | 16 |
| Sliding | 20 | 42 |
| Session | 1056 | 2109 |

Les trois tables sont passees de la version 1
a la version 3 pendant le test de reprise.

### Stockage MinIO

Bronze :
s3a://lake/bronze/trips_raw/

Silver :
s3a://lake/silver/trips_clean/

Gold :
s3a://lake/gold/kpi_city_10min/
s3a://lake/gold/kpi_fault_cancel_10min/
s3a://lake/gold/kpi_user_sessions/

Checkpoints :
s3a://lake/checkpoints/

### Garanties de traitement

La reprise controlee confirme l'absence de perte
de messages Kafka et de doublons techniques
dans les conditions du test.

Les rejets intentionnels par le Watermark
sont distingues des pertes techniques.

Les garanties dependent de la retention des
sources, de la persistance des checkpoints et
des mecanismes transactionnels des sinks.

### Limites

Le test porte sur une interruption controlee
et non sur toutes les situations de panne.

Les fenetres Gold encore ouvertes ne sont
pas immediatement materialisees.

### Export des resultats

data/results/pipeline_results.json



## Analyse de graphes avec GraphFrames

Notebook : notebooks/08_graphframes_analysis.ipynb

### Technologies

- Apache Spark 3.5.9
- Scala 2.12.18
- GraphFrames 0.12.3
- NetworkX
- Matplotlib
- MinIO / Parquet

### Construction du graphe

| Indicateur | Resultat |
|---|---:|
| Evenements historiques nettoyes | 49024 |
| Trajets termines | 15115 |
| Sommets | 400 |
| Aretes globales | 10791 |
| Aretes par periode | 11781 |
| Self-Loops | 299 |
| Trajets interstations | 14816 |
| Aretes orphelines | 0 |
| Aretes inter-villes | 0 |

### Analyse du reseau

- Degres entrants et sortants.
- Degres ponderes.
- Corridors de mobilite.
- Flux pendulaires.
- Motifs reciproques.
- Triangles orientes.
- PageRank avec 10 iterations et reset 0.15.
- Soldes nets par station et periode.

| Indicateur | Resultat |
|---|---:|
| Corridors frequents | 5 |
| Couples reciproques | 1729 |
| Triangles orientes | 32801 |
| Stations deficitaires | 160 |
| Stations excedentaires | 222 |
| Stations equilibrees | 18 |

### Scenarios metier valides

- Flux pendulaires du matin : 1145 contre 35.
- Flux pendulaires du soir : 1034 contre 62.
- Motif reciproque de Rabat : 287 trajets.
- Cycle touristique de Marrakech : 480 trajets.
- Force du cycle touristique : 145.
- Station S-CAS-002 : solde net de -833.

### Reequilibrage

Approche gloutonne basee sur les soldes
journaliers moyens, la capacite nominale
des stations et la distance de Haversine.

| Indicateur | Resultat |
|---|---:|
| Recommandations | 8 |
| Offre estimee | 80 |
| Demande estimee | 141 |
| Vehicules alloues | 64 |
| Deficit restant | 77 |
| Couverture | 45.39 % |

Les recommandations sont des estimations
issues des flux historiques simules.
Elles ne representent pas le stock reel.

### Export MinIO

Resultats analytiques Parquet :

s3a://lake/gold/graph_analysis/

Donnees communes pour GraphX :

s3a://lake/gold/graph_input/vertices/
s3a://lake/gold/graph_input/edges/

Les identifiants numeriques Long sont
generes de maniere deterministe.

### Rapport JSON

data/results/graphframes_results.json



### Arrêt de l'infrastructure

```bash
docker compose down
```

Les volumes persistants Kafka et MinIO sont conservés.


## Auteurs

Projet académique réalisé en binôme.
