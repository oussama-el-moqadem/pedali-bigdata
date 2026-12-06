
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
- [ ] Phase 4 : Spark SQL et DataFrames.
- [ ] Phase 5 : Structured Streaming.
- [ ] Phase 6 : Pipeline de production.
- [ ] Phase 7 : GraphFrames.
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



### Arrêt de l'infrastructure

```bash
docker compose down
```

Les volumes persistants Kafka et MinIO sont conservés.


## Auteurs

Projet académique réalisé en binôme.
