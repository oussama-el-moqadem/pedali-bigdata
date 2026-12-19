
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
- [x] Phase 8 : GraphX.
- [x] Phase 9 : Dashboard.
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



---

## GraphX and Scala

**Status: Completed**

This phase implements distributed graph analytics using Apache Spark GraphX and Scala. The graph is constructed from the same historical mobility dataset previously processed with GraphFrames, ensuring consistent input data and comparable analytical results.

### Technical Environment

| Technology | Version / Configuration |
| --- | --- |
| Apache Spark | 3.5.9 |
| Scala | 2.12.18 |
| Java | 17.0.19 |
| GraphFrames | 0.12.3 |
| Hadoop | 3.3.4 |
| Cluster Manager | Spark Standalone |
| Spark Workers | 2 |
| Executor Cores | 4 |
| Object Storage | MinIO (S3-compatible) |
| Storage Format | Apache Parquet |

### Implemented Features

- Distributed graph construction with numerical vertex identifiers.
- Classical and weighted degree computation.
- Station imbalance analysis.
- PageRank with 10 iterations and a reset probability of 0.15.
- Weakly connected components.
- Directed and unweighted shortest paths.
- Independent BFS validation.
- GraphFrames versus GraphX numerical comparison.
- Controlled performance benchmark.
- Snapshot restoration and recovery.
- Partitioned Parquet export.
- JSON reporting and performance visualization.

### Graph Structure

| Indicator | Result |
| --- | ---: |
| Historical unique events | 49,024 |
| Completed trips | 15,115 |
| Vertices | 400 |
| Directed edges | 10,791 |
| Total edge weight | 14,816 |
| Excluded self-loop trips | 299 |
| Orphan vertices | 0 |

![GraphX Build Report](docs/screenshots/238-graphx-build-report.png)

### Station Balance Analysis

| Indicator | Result |
| --- | ---: |
| Deficit stations | 160 |
| Surplus stations | 222 |
| Balanced stations | 18 |
| Hay Hassani arrivals | 0 |
| Hay Hassani departures | 833 |
| Hay Hassani net balance | -833 |
| Global net balance | 0 |

The Hay Hassani scenario confirms a significant historical mobility imbalance. The negative net balance indicates cumulative departures exceeding arrivals, rather than an instantaneous negative vehicle inventory.

![GraphX Station Balance](docs/screenshots/310-graphx-station-balance-chart.png)

### PageRank Analysis

| Indicator | Result |
| --- | ---: |
| Ranked stations | 400 |
| Iterations | 10 |
| Reset probability | 0.15 |
| Invalid scores | 0 |
| Minimum score | 0.15 |
| Maximum score | 1.549318 |
| Average score | 1.0 |
| Top 10 overlap with GraphFrames | 100% |

PageRank identifies structurally important stations within the directed mobility network. It provides a centrality indicator that complements classical degrees and historical trip volumes.

![GraphX PageRank Report](docs/screenshots/259-graphx-pagerank-report.png)

### Network Connectivity

| Indicator | Result |
| --- | ---: |
| Weakly connected components | 4 |
| Isolated stations | 0 |
| Fragmented cities | 0 |
| Selected landmarks | 7 |
| Evaluated station-landmark pairs | 2,800 |
| Reachable pairs | 601 |
| Unreachable pairs | 2,199 |
| Same-city accessibility | 85.86% |
| Reachable cross-city pairs | 0 |
| BFS validation mismatches | 0 |

Each city forms an independent weakly connected component containing 100 stations.

| City | Component ID | Stations |
| --- | ---: | ---: |
| Casablanca | 1 | 100 |
| Marrakech | 101 | 100 |
| Rabat | 201 | 100 |
| Tanger | 301 | 100 |

![Connected Components](docs/screenshots/263-graphx-component-statistics.png)

Shortest-path distances represent the number of directed edges, not geographical distance or travel time.

The independent Breadth-First Search (BFS) implementation confirmed all 2,800 evaluated station-landmark pairs without any distance mismatch.

![Shortest Paths Report](docs/screenshots/280-graphx-shortest-paths-report.png)

### GraphFrames versus GraphX Validation

| Indicator | Result |
| --- | ---: |
| Compared stations | 400 |
| Metrics per station | 7 |
| Total metric checks | 2,800 |
| Metric mismatches | 0 |
| Compared edges | 10,791 |
| Missing edges | 0 |
| Edge weight mismatches | 0 |
| Maximum PageRank difference | 8.88e-16 |
| Numerical tolerance | 1e-8 |
| Metric match rate | 100% |

The following seven station metrics were compared:

- InDegree
- OutDegree
- Degree
- Arrivals
- Departures
- Net balance
- PageRank

All metrics were equivalent within the defined numerical tolerance.

![GraphFrames vs GraphX Validation](docs/screenshots/288-graphx-final-comparison-report.png)

### Performance Benchmark

Both libraries were evaluated using Scala, the same graph, four input edge partitions and the same Spark cluster resources.

One warm-up execution and five measured executions were performed for each algorithm and implementation, resulting in 20 measured executions.

Median execution time was selected as the primary performance indicator.

| Algorithm | GraphFrames | GraphX | GraphX Speedup | Time Reduction |
| --- | ---: | ---: | ---: | ---: |
| Degrees | 0.284 s | 0.071 s | 4.00x | 74.98% |
| PageRank | 1.453 s | 1.021 s | 1.42x | 29.70% |

GraphX achieved lower execution times for both evaluated algorithms while preserving numerical equivalence.

#### Median Execution Time

![GraphFrames vs GraphX Benchmark](docs/screenshots/306-graph-benchmark-comparison-chart.png)

#### GraphX Speedup

![GraphX Speedup](docs/screenshots/307-graph-benchmark-speedup-chart.png)

#### Degrees Performance Stability

![Degrees Performance Stability](docs/screenshots/308-graph-degrees-stability.png)

#### PageRank Performance Stability

![PageRank Performance Stability](docs/screenshots/309-graph-pagerank-stability.png)

> These results are specific to the Pedali dataset, the selected implementations and the experimental environment. They do not demonstrate universal GraphX superiority.

### Gold Layer Exports

The GraphX results are stored under:

`s3a://lake/gold/graphx_analysis/`

| Dataset | Rows | City Partitioning |
| --- | ---: | --- |
| degrees | 400 | Yes |
| pagerank | 400 | Yes |
| connected_components | 400 | Yes |
| shortest_paths | 2,800 | Yes |
| comparison | 400 | Yes |
| benchmark | 2 | No |
| **Total** | **4,402** | |

Data lake organization:

```text
gold/
└── graphx_analysis/
    ├── result=degrees/
    ├── result=pagerank/
    ├── result=connected_components/
    ├── result=shortest_paths/
    ├── result=comparison/
    └── result=benchmark/
```

All six datasets were successfully validated after writing and reading back the Parquet files.

No missing or unexpected rows were detected.

![GraphX Export Report](docs/screenshots/301-graphx-export-report.png)

### Scala Scripts

```text
graphx/
├── 01_graphx_setup.scala
├── 02_graphx_analysis.scala
├── 03_graphx_degrees.scala
├── 04_graphx_pagerank.scala
├── 05_graphx_connected_components.scala
├── 06_graphx_shortest_paths.scala
├── 07_graphx_comparison.scala
├── 08_graphx_benchmark.scala
└── 09_graphx_export.scala
```

### Reports and Visualizations

Generated JSON reports:

- `data/results/graphx_results.json`
- `data/results/graph_benchmark_raw.json`
- `data/results/graph_benchmark_results.json`

Generated visualizations:

- `graph_benchmark_comparison.png`
- `graph_benchmark_speedup.png`
- `graph_benchmark_degrees_stability.png`
- `graph_benchmark_pagerank_stability.png`
- `graphx_station_balance.png`

Visualization notebook:

`notebooks/09_graphx_visualization.ipynb`

### Validation Status

- [x] Scala and GraphX environment
- [x] Distributed graph construction
- [x] Classical and weighted degrees
- [x] Station imbalance analysis
- [x] PageRank
- [x] Connected components
- [x] Shortest paths and BFS validation
- [x] GraphFrames numerical comparison
- [x] Performance benchmark
- [x] Snapshot restoration
- [x] Parquet export and integrity validation
- [x] JSON reporting
- [x] Performance visualizations

### Final GraphX Report

![Final GraphX Report](docs/screenshots/305-graphx-final-report.png)

**PHASE 8 - GRAPHX: SUCCESS**

---

## Dashboard analytique Pedali - Streamlit

La phase 9 du projet consiste à mettre en place une interface
analytique centralisée permettant d'exploiter les résultats
des traitements Big Data réalisés avec Spark, Kafka, MinIO,
Delta Lake, GraphFrames et GraphX.

Le dashboard offre une vision métier et technique de la
mobilité urbaine dans quatre villes marocaines : Casablanca,
Rabat, Marrakech et Tanger.

### Technologies utilisées

| Technologie | Rôle |
|---|---|
| Python 3.11 | Environnement d'exécution du dashboard |
| Streamlit | Interface web interactive |
| Pandas | Manipulation des données analytiques |
| Plotly | Visualisations interactives |
| PyArrow | Lecture des datasets Parquet |
| MinIO | Accès au Data Lake |
| Delta Lake | Consultation des tables Gold et Time Travel |
| JSON | Exploitation des rapports expérimentaux |

### Architecture du dashboard

L'application adopte une architecture modulaire séparant
la configuration, les services d'accès aux données,
les traitements analytiques et les interfaces utilisateur.

```text
dashboard/
├── app.py
├── requirements.txt
├── .streamlit/
│   └── config.toml
├── components/
│   └── layout.py
├── config/
│   └── settings.py
├── services/
│   ├── minio_service.py
│   ├── parquet_service.py
│   ├── delta_service.py
│   ├── reports_service.py
│   ├── overview_service.py
│   ├── batch_service.py
│   ├── streaming_service.py
│   ├── station_service.py
│   ├── graph_service.py
│   ├── rebalancing_service.py
│   ├── benchmark_service.py
│   └── quality_service.py
├── views/
│   ├── overview.py
│   ├── batch_analytics.py
│   ├── streaming_analytics.py
│   ├── stations.py
│   ├── graph_analytics.py
│   ├── rebalancing.py
│   ├── benchmarks.py
│   └── data_quality.py
└── tests/
```

Cette séparation facilite la maintenance, la réutilisation
des services et la validation indépendante des différents
modules analytiques.

### Flux d'exploitation des données

```mermaid
flowchart LR
    A[Sources historiques] --> B[Spark Batch]
    C[Kafka] --> D[Spark Structured Streaming]
    B --> E[MinIO - Silver Parquet]
    D --> F[MinIO - Bronze]
    F --> G[MinIO - Silver Streaming]
    G --> H[MinIO - Gold Delta Lake]
    E --> I[GraphFrames et GraphX]
    I --> J[MinIO - Gold Graph Analytics]
    E --> K[Services Python]
    G --> K
    H --> K
    J --> K
    L[Rapports JSON] --> K
    K --> M[Dashboard Streamlit]
```

Le dashboard fonctionne principalement en lecture seule.
Il exploite les données déjà produites par le pipeline Spark
sans modifier les datasets du Data Lake.

### Installation et lancement

Depuis la racine du projet, démarrer l'infrastructure :

```bash
docker compose up -d
```

Activer l'environnement virtuel sous Windows PowerShell :

```powershell
.\.venv\Scripts\Activate.ps1
```

Installer les dépendances du dashboard :

```bash
python -m pip install -r dashboard/requirements.txt
```

Configurer les paramètres MinIO dans le fichier `.env`
à partir de `.env.example`.

Endpoint local du dashboard vers MinIO :

```dotenv
DASHBOARD_MINIO_ENDPOINT=http://127.0.0.1:9000
DASHBOARD_PORT=8501
```

Lancer l'application :

```bash
python -m streamlit run dashboard/app.py
```

URL d'accès :

http://127.0.0.1:8501

Les traitements historiques, Streaming et Graph Analytics
des phases précédentes doivent avoir été exécutés pour
disposer de l'ensemble des datasets nécessaires.

### Modules analytiques

| Module | Fonctionnalités principales |
|---|---|
| Vue d'ensemble | KPI globaux, comparaison des villes, mobilité |
| Batch Analytics | Analyse historique, revenus, véhicules, zones et activité temporelle |
| Streaming Analytics | Fenêtres Tumbling, Sliding, Session et Delta Time Travel |
| Stations et carte | Cartographie, capacité, activité et déséquilibre des stations |
| Graph Analytics | Réseau de mobilité, PageRank, motifs, corridors, composantes et chemins |
| Rééquilibrage | Identification des déficits et recommandations de transferts |
| Benchmarks | Comparaisons de performances Spark et analyse de stabilité |
| Data Quality | Contrôles d'intégrité, reprise, idempotence et export des audits |

### Vue d'ensemble

La page principale présente les indicateurs métier globaux
et permet de filtrer les données par ville.

| Indicateur | Résultat |
|---|---:|
| Événements historiques nettoyés | 49 024 |
| Trajets historiques terminés | 15 115 |
| Chiffre d'affaires historique | 294 120,35 MAD |
| Utilisateurs historiques distincts | 8 023 |
| Stations | 400 |
| Capacité totale | 19 667 |
| Villes couvertes | 4 |
| Événements Silver Streaming | 5 866 |

![Dashboard Global KPI](docs/screenshots/334-dashboard-global-kpi.png)

![City Comparison](docs/screenshots/335-dashboard-city-comparison.png)

Les indicateurs historiques et Streaming sont présentés
séparément afin de ne pas mélanger des populations issues
d'expériences différentes.

### Batch Analytics

Le module Batch Analytics exploite les données historiques
Silver stockées au format Parquet.

Il permet notamment :

- L'analyse du chiffre d'affaires par ville.
- La comparaison des différents types de véhicules.
- L'analyse des durées et distances moyennes.
- L'identification des stations les plus actives.
- L'analyse quotidienne et horaire de la mobilité.
- Le filtrage par ville, véhicule et période.
- L'export CSV des données analytiques.

![Batch Analytics](docs/screenshots/342-batch-city-vehicle.png)

### Streaming Analytics

Le module Streaming Analytics permet de consulter les
événements Silver et les agrégations Gold Delta Lake.

| Indicateur | Résultat expérimental |
|---|---:|
| Événements Bronze après reprise | 6 000 |
| Événements Silver après reprise | 5 866 |
| Trajets Streaming terminés | 1 821 |
| Revenu Streaming | 34 934,18 MAD |
| Lignes Tumbling | 16 |
| Lignes Sliding | 42 |
| Sessions utilisateurs | 2 109 |
| Version Delta Lake finale | 3 |

Les fonctionnalités comprennent la consultation de
l'historique des versions Delta Lake, le Time Travel
et l'actualisation des données.

![Streaming Analytics](docs/screenshots/354-streaming-silver-kpi.png)

![Delta Time Travel](docs/screenshots/363-streaming-delta-time-travel.png)

### Stations et cartographie

La plateforme dispose d'un référentiel de 400 stations,
réparties uniformément entre quatre villes marocaines.

| Indicateur | Résultat |
|---|---:|
| Stations actives | 400 |
| Stations en déficit | 160 |
| Stations en surplus | 222 |
| Stations équilibrées | 18 |
| Départs historiques | 15 115 |
| Arrivées historiques | 15 115 |
| Solde global | 0 |

La station S-CAS-002, située à Hay Hassani, constitue
un scénario métier simulé particulièrement significatif.

Elle présente 833 départs et aucune arrivée, soit
un déséquilibre historique de -833.

![Station Map](docs/screenshots/368-stations-morocco-map.png)

![Hay Hassani Analysis](docs/screenshots/376-stations-hay-hassani.png)

### Graph Analytics

Le dashboard exploite les résultats préalablement calculés
avec GraphFrames et GraphX.

| Indicateur | Résultat |
|---|---:|
| Sommets | 400 |
| Arêtes orientées | 10 791 |
| Trajets hors boucles | 14 816 |
| Trajets en boucle | 299 |
| Paires réciproques | 1 729 |
| Triangles orientés | 32 801 |
| Composantes connexes | 4 |
| Paires de chemins évaluées | 2 800 |
| Paires accessibles | 601 |
| Accessibilité intra-ville vers les landmarks | 85,86 % |
| Métriques GraphFrames/GraphX comparées | 2 800 |
| Différences détectées selon la tolérance | 0 |

![Mobility Network](docs/screenshots/382-dashboard-mobility-network.png)

![Graph Comparison](docs/screenshots/391-dashboard-graph-comparison.png)

Les résultats de plus courts chemins sont exprimés
en nombre de sauts dans le graphe et non en distance
routière ou en durée de déplacement.

### Rééquilibrage des véhicules

Le module de rééquilibrage exploite les déséquilibres
historiques afin de proposer des transferts de véhicules
entre stations excédentaires et déficitaires.

| Indicateur | Résultat |
|---|---:|
| Offre estimée | 80 véhicules |
| Demande estimée | 141 véhicules |
| Véhicules alloués | 64 |
| Offre non utilisée | 16 |
| Déficit résiduel | 77 |
| Taux de couverture | 45,39 % |
| Recommandations de transfert | 8 |
| Rotations de camion estimées | 8 |
| Distance moyenne de transfert | 3,37 km |

![Rebalancing KPI](docs/screenshots/394-dashboard-rebalancing-kpi.png)

![Transfer Map Casablanca](docs/screenshots/401-dashboard-transfer-map-casablanca.png)

Ces recommandations reposent sur les flux historiques
simulés et ne représentent pas un inventaire réel
des véhicules disponibles en temps réel.

### Benchmarks et performances

Le dashboard centralise les résultats des comparaisons
RDD/DataFrame, UDF/fonctions natives et GraphFrames/GraphX.

| Opération | Comparaison | Accélération observée |
|---|---|---:|
| Chiffre d'affaires par ville | RDD / DataFrame | 2,69x |
| Durée moyenne | RDD / DataFrame | 2,96x |
| Top 5 stations | RDD / DataFrame | 2,88x |
| Classification des trajets | UDF / Spark Native | 2,10x |
| Degrees | GraphFrames / GraphX | 4,00x |
| PageRank | GraphFrames / GraphX | 1,42x |

Au total, six comparaisons ont été réalisées avec
cinq répétitions par méthode, soit 60 mesures.

La meilleure accélération mesurée concerne le calcul
des degrés avec GraphX, avec une réduction du temps
d'exécution de 74,98 %.

![Benchmark Comparison](docs/screenshots/406-dashboard-benchmark-comparison.png)

![Benchmark Speedup](docs/screenshots/407-dashboard-benchmark-speedup.png)

Les résultats correspondent à l'environnement expérimental
du projet et ne constituent pas des garanties universelles
de performance.

### Data Quality

Le module Data Quality centralise la validation de
l'intégrité des différentes couches du Data Lake.

| Indicateur | Résultat |
|---|---:|
| Événements historiques bruts | 50 000 |
| Doublons historiques détectés | 976 |
| Taux de doublons avant nettoyage | 1,95 % |
| Événements historiques nettoyés | 49 024 |
| Doublons historiques résiduels | 0 |
| Doublons métier Streaming | 0 |
| Doublons techniques Streaming | 0 |
| Offsets Kafka manquants | 0 |
| Lignes rejetées par le watermark | 38 |
| Événements Kafka récupérés | 3 600 |
| Doublons supprimés lors de la reprise Silver | 71 |
| Lignes Gold perdues lors de la reprise | 0 |

Le registre qualité comprend 56 contrôles.

| Statut | Nombre |
|---|---:|
| PASS | 54 |
| WARN | 2 |
| FAIL | 0 |
| Conformité hors avertissements | 100 % |

Les deux avertissements attendus concernent :

- La présence de 976 doublons dans la source brute.
- Le rejet de 38 lignes par la politique watermark.

Ces avertissements documentent le comportement observé
lors des expériences de nettoyage et de Streaming.

![Data Quality KPI](docs/screenshots/415-dashboard-quality-kpi.png)

![Quality Audit](docs/screenshots/424-dashboard-quality-audit.png)

Le registre peut être filtré par couche, statut et
périmètre, puis exporté au format CSV.

### Validation technique

Chaque service analytique dispose de tests permettant
de vérifier l'accès aux données, la cohérence des KPI,
les agrégations et les fonctionnalités métier.

| Module de test | Tests réussis |
|---|---:|
| Data Access | 16/16 |
| Overview | 12/12 |
| Batch Analytics | 17/17 |
| Streaming Analytics | 18/18 |
| Stations Analytics | 14/14 |
| Graph Analytics | 18/18 |
| Rebalancing Analytics | 18/18 |
| Benchmark Analytics | 18/18 |
| Data Quality | 18/18 |
| **Total** | **149/149** |

Commandes de validation :

```bash
python -m dashboard.tests.test_environment
python -m dashboard.tests.test_data_access
python -m dashboard.tests.test_overview
python -m dashboard.tests.test_batch
python -m dashboard.tests.test_streaming
python -m dashboard.tests.test_stations
python -m dashboard.tests.test_graph
python -m dashboard.tests.test_rebalancing
python -m dashboard.tests.test_benchmark
python -m dashboard.tests.test_quality
```

Le test d'environnement constitue une vérification
préalable distincte des neuf modules de régression.

### Tests de régression finaux

Une campagne de régression finale a été exécutée
après l'intégration des huit interfaces analytiques.

```text
Modules tested : 9
Modules passed : 9
Modules failed : 0
```

![Final Regression Tests](docs/screenshots/427-dashboard-final-regression-tests.png)

### Limites

- Les données utilisées sont simulées à des fins académiques.
- Le dashboard nécessite la disponibilité du Data Lake MinIO.
- Les résultats expérimentaux JSON représentent des mesures
  enregistrées et non un monitoring continu en temps réel.
- Les fenêtres Gold finalisées dépendent notamment du watermark.
- Les recommandations de rééquilibrage sont des estimations
  fondées sur les flux historiques.
- Les mesures de performance dépendent de l'environnement
  matériel et logiciel utilisé.

### Statut de validation

- [x] Configuration de l'environnement Python
- [x] Connexion MinIO
- [x] Lecture Parquet
- [x] Lecture Delta Lake
- [x] Delta Time Travel
- [x] Exploitation des rapports JSON
- [x] Architecture modulaire Streamlit
- [x] Vue d'ensemble
- [x] Batch Analytics
- [x] Streaming Analytics
- [x] Stations et cartographie
- [x] Graph Analytics
- [x] Rééquilibrage
- [x] Benchmarks
- [x] Data Quality
- [x] Tests de régression des neuf modules

**PHASE 9 - DASHBOARD STREAMLIT: SUCCESS**

---


### Arrêt de l'infrastructure

```bash
docker compose down
```

Les volumes persistants Kafka et MinIO sont conservés.


## Auteurs

Projet académique réalisé en binôme.
