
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
- [ ] Phase 1 : Infrastructure Docker.
- [ ] Phase 2 : Génération des données.
- [ ] Phase 3 : SparkCore et RDD.
- [ ] Phase 4 : Spark SQL et DataFrames.
- [ ] Phase 5 : Structured Streaming.
- [ ] Phase 6 : Pipeline de production.
- [ ] Phase 7 : GraphFrames.
- [ ] Phase 8 : GraphX.
- [ ] Phase 9 : Dashboard.
- [ ] Phase 10 : Tests et documentation.

## Lancement

Les instructions de lancement seront ajoutées
après la configuration de Docker Compose.

## Auteurs

Projet académique réalisé en binôme.
