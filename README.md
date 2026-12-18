# 🌍 AirWatch — Big Data Platform for Air Quality Monitoring and Prediction

## 1. Présentation du projet

**AirWatch** est une plateforme Big Data dédiée à la surveillance, à l'analyse et à la prévision de la qualité de l'air.

Le projet met en œuvre une architecture distribuée permettant de collecter, stocker et traiter des données environnementales provenant de plusieurs stations de surveillance. Il combine le traitement historique (Batch) et le traitement des flux en continu (Streaming), avec un modèle de Machine Learning pour prévoir la concentration de PM2.5.

Les résultats sont stockés dans PostgreSQL et exploités à travers des dashboards interactifs réalisés avec Grafana.

## 2. Problématique

Les stations de surveillance environnementale génèrent des volumes importants de données qui nécessitent des mécanismes adaptés de collecte, de stockage et de traitement.

**Comment concevoir une plateforme Big Data capable de traiter des données environnementales à grande échelle, d'analyser l'évolution de la pollution atmosphérique et de prévoir les concentrations de PM2.5 ?**

## 3. Objectifs

- Mettre en place une infrastructure Big Data distribuée et conteneurisée.
- Assurer l'ingestion des données avec Apache Kafka.
- Mettre en œuvre le stockage distribué avec Hadoop HDFS.
- Exploiter Apache Spark pour les traitements Batch et Streaming.
- Nettoyer et préparer les données environnementales.
- Développer et intégrer un modèle de Machine Learning pour la prévision de PM2.5.
- Centraliser les résultats dans PostgreSQL.
- Construire des dashboards de suivi et de visualisation avec Grafana.

## 4. Dataset

Le projet utilise le dataset **Beijing Multi-Site Air Quality Data**, disponible sur l'UCI Machine Learning Repository.

| Caractéristique | Description |
|---|---|
| Zone géographique | Pékin, Chine |
| Période | 2013–2017 |
| Nombre de stations | 12 |
| Nombre d'observations | 420 768 |
| Fréquence | Horaire |
| Variable cible | PM2.5 |

Les données comprennent les concentrations de PM2.5, PM10, SO2, NO2, CO et O3, ainsi que des variables météorologiques comme la température, la pression, l'humidité et la vitesse du vent.

Source : [UCI Machine Learning Repository — Beijing Multi-Site Air Quality Data](https://archive.ics.uci.edu/dataset/501/beijing+multi+site+air+quality+data)

## 5. Architecture globale

AirWatch repose sur deux voies de traitement complémentaires : une voie froide pour l'analyse historique et une voie chaude pour le traitement continu et la prédiction.

### 5.1. Vue générale

```mermaid
flowchart LR
    A["Dataset UCI<br/>12 stations"] --> B["Python Producer"]
    B --> C["Apache Kafka<br/>air-quality"]
    C --> D["Hadoop HDFS<br/>Archivage"]

    D --> E["Spark Batch"]
    E --> F["Nettoyage et<br/>préparation"]
    F --> G["PostgreSQL<br/>observations_clean<br/>pm25_features"]

    C --> H["Spark Structured<br/>Streaming"]
    I["Modèle ML<br/>stocké dans HDFS"] --> H
    H --> J["Prédiction PM2.5<br/>à t+1h"]
    J --> K["PostgreSQL<br/>predictions"]

    G --> L["Grafana"]
    K --> L
```

### 5.2. Voie froide — Cold Path (Batch)

La voie froide est dédiée à l'exploitation des données historiques.

1. Les données sont archivées dans Hadoop HDFS.
2. Apache Spark réalise les traitements Batch.
3. Les données sont nettoyées et préparées.
4. Les résultats analytiques sont stockés dans PostgreSQL, notamment dans les tables `observations_clean` et `pm25_features`.
5. Les résultats sont exploités dans les dashboards analytiques.

**Objectif :** analyser les données historiques et préparer les données nécessaires aux traitements analytiques.

### 5.3. Voie chaude — Hot Path (Streaming)

La voie chaude assure le traitement continu des événements.

1. Un producteur Python lit les fichiers CSV et publie les observations dans le topic Kafka `air-quality`.
2. Apache Spark Structured Streaming consomme les événements.
3. Le modèle de Machine Learning, stocké dans HDFS, est chargé pour réaliser les prédictions.
4. Le système prédit la concentration de PM2.5 à l'horizon d'une heure.
5. Les résultats sont enregistrés dans la table PostgreSQL `predictions`.
6. Grafana permet de suivre les prédictions et les indicateurs de performance du Streaming.

**Objectif :** traiter les flux de données et produire des prévisions de PM2.5.

## 6. Machine Learning

Un modèle de régression linéaire développé avec Spark ML est intégré dans le pipeline Streaming.

Il utilise les observations précédentes, les variables de pollution et les paramètres météorologiques pour prévoir la concentration de PM2.5 à l'heure suivante.

- Variable cible : PM2.5 à t+1h.
- Environnement : Apache Spark ML.
- Modèle : régression linéaire.
- Stockage du modèle : Hadoop HDFS.
- Intégration : Spark Structured Streaming.

## 7. Base de données et restitution

Les résultats des traitements Batch et Streaming sont centralisés dans une même base PostgreSQL nommée `airwatch`.

| Table | Rôle |
|---|---|
| `observations_clean` | Observations historiques nettoyées |
| `pm25_features` | Variables préparées pour les analyses et la modélisation |
| `predictions` | Valeurs réelles et prédictions générées par le Streaming |

**Grafana** est utilisé pour construire les dashboards de visualisation.

Les dashboards permettent notamment de suivre :
- Le volume de prédictions générées.
- Le nombre de stations représentées.
- Les délais de traitement.
- Les concentrations moyennes de PM2.5 prédites.
- Les comparaisons entre les valeurs réelles et prédites, lorsque les observations correspondantes sont disponibles.

Les captures et résultats des visualisations sont disponibles dans le dossier [`restitution/`](restitution/).

## 8. Technologies utilisées

| Technologie | Rôle |
|---|---|
| Python | Scripts d'ingestion et de préparation |
| Apache Kafka | Ingestion et gestion des flux |
| Hadoop HDFS | Stockage distribué et archivage |
| Apache Spark | Traitement Batch et Streaming |
| Spark ML | Modélisation et prédiction |
| PostgreSQL | Stockage des résultats |
| Grafana | Visualisation et monitoring |
| Pandas | Manipulation des données |
| Docker & Docker Compose | Conteneurisation et déploiement |

## 9. Organisation du projet

| Dossier | Contenu |
|---|---|
| `infra/` | Infrastructure Docker et configuration des services |
| `data/` | Fichiers CSV du dataset |
| `ingestion/` | Scripts Python d'ingestion et de replay |
| `storage/` | Archivage et stockage HDFS |
| `streaming/` | Traitement continu et prédictions |
| `restitution/` | Captures des dashboards et résultats |
| `docs/` | Documentation et schémas d'architecture |

## 10. Résultats et perspectives

Le projet a permis de mettre en place une chaîne de traitement combinant Batch et Streaming, d'intégrer un modèle prédictif dans le flux de données et de centraliser les résultats dans PostgreSQL.

Les perspectives d'amélioration comprennent :
- L'élargissement des tests à l'ensemble des observations et des stations.
- L'amélioration et la comparaison des modèles prédictifs.
- Le renforcement du suivi des performances du pipeline.
- L'enrichissement des dashboards analytiques et de monitoring.

---

**Projet académique Big Data — AirWatch**
