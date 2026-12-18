# 📊 AirWatch — Restitution des traitements et résultats

Ce dossier présente les résultats obtenus lors de la réalisation de la plateforme **AirWatch**, dédiée à l'analyse et à la prévision de la qualité de l'air.

La restitution est organisée autour des deux voies de traitement de l'architecture :

- **Voie froide (Cold Path)** : traitement Batch et analyse des données historiques.
- **Voie chaude (Hot Path)** : traitement Streaming et prédiction de la concentration de PM2.5.

Les résultats sont exploités à travers PostgreSQL et visualisés avec Grafana.

---

# 1. Voie froide — Batch Processing

## 1.1. Objectif

La voie froide permet d'exploiter les données historiques du dataset Beijing Multi-Site Air Quality Data afin d'effectuer des analyses statistiques et temporelles sur la qualité de l'air.

## 1.2. Traitement réalisé

Le traitement repose sur Apache Spark et comprend :

- Le nettoyage et la préparation des données.
- L'analyse des valeurs manquantes.
- Le calcul de statistiques descriptives.
- La détection et l'analyse des valeurs aberrantes.
- L'analyse des concentrations de PM2.5 par mois et par heure.
- L'analyse saisonnière de la pollution.
- Le calcul de statistiques par station.
- L'étude des corrélations entre les variables.
- La préparation des variables nécessaires à la modélisation.

## 1.3. Stockage des résultats

Les résultats analytiques sont organisés et stockés dans HDFS sous différents formats, notamment CSV et Parquet.

Les principaux résultats comprennent :

| Résultat | Description |
|---|---|
| `missing_values` | Analyse des valeurs manquantes |
| `descriptive_statistics` | Statistiques descriptives |
| `outlier_analysis` | Analyse des valeurs aberrantes |
| `monthly_pm25` | Évolution mensuelle de PM2.5 |
| `hourly_pm25` | Évolution horaire de PM2.5 |
| `seasonal_pm25` | Analyse saisonnière |
| `station_statistics` | Statistiques par station |
| `correlations` | Corrélations entre variables |
| `pm25_sample` | Échantillon des données PM2.5 |
| `temporal_gaps` | Analyse des interruptions temporelles |
| `features` | Données préparées pour la modélisation |

Les tables PostgreSQL `observations_clean` et `pm25_features` permettent également de retrouver les données historiques nettoyées et les variables préparées.

## 1.4. Captures et résultats

Les captures des traitements Batch et des résultats analytiques sont regroupées dans ce dossier.

---

# 2. Voie chaude — Streaming Processing

## 2.1. Objectif

La voie chaude assure le traitement continu des observations environnementales et permet de produire des prévisions de concentration de PM2.5 à l'horizon d'une heure.

## 2.2. Pipeline Streaming réalisé

Le pipeline mis en place suit les étapes suivantes :

1. Lecture des fichiers CSV par un producteur Python.
2. Publication des observations dans le topic Kafka `air-quality`.
3. Consommation des événements par Apache Spark Structured Streaming.
4. Chargement du modèle de régression linéaire depuis HDFS.
5. Préparation des variables nécessaires à la prédiction.
6. Prédiction de la concentration de PM2.5 à t+1h.
7. Enregistrement des résultats dans PostgreSQL.

Le modèle utilise les observations précédentes ainsi que des variables liées à la pollution et aux conditions météorologiques.

## 2.3. Modèle prédictif

Le modèle intégré au pipeline est un modèle de régression linéaire développé avec Spark ML.

Les métriques communiquées pour son évaluation sont :

| Métrique | Régression linéaire | Persistance |
|---|---:|---:|
| MAE | 9,87 | 10,11 |
| RMSE | 18,23 | 19,20 |

Ces résultats indiquent une amélioration par rapport au modèle de persistance sur le jeu d'évaluation utilisé.

## 2.4. Stockage des prédictions

Les résultats du Streaming sont enregistrés dans la table PostgreSQL `predictions`.

Cette table contient notamment :

- La station de surveillance.
- La date et l'heure de l'observation.
- La concentration réelle de PM2.5.
- La concentration prédite à t+1h.
- L'heure cible de la prédiction.
- L'heure de réception Kafka.
- L'heure de traitement.
- Le délai de traitement.
- L'identifiant du micro-batch Spark.

## 2.5. Résultats observés

Lors du test de replay des fichiers des stations, les résultats suivants ont été vérifiés dans PostgreSQL :

| Indicateur | Résultat observé |
|---|---:|
| Nombre de prédictions enregistrées | 574 |
| Nombre de stations représentées | 11 |
| Délai observé sur les derniers événements | Environ 2,9 à 3,1 secondes |

**Remarque :** ces résultats correspondent à un état de test du pipeline. La station Xicheng n'apparaissait pas encore dans les données enregistrées lors de cette vérification.

## 2.6. Dashboard Grafana

Un dashboard intitulé **AirWatch – Real-Time PM2.5 Prediction Monitoring** a été créé afin de suivre les résultats du Streaming.

Les visualisations réalisées comprennent :

- Le nombre total de prédictions générées.
- Le nombre de prédictions par station.
- Le délai moyen de traitement par station.
- La concentration moyenne de PM2.5 prédite par station.
- Les indicateurs de suivi des prédictions.

Les comparaisons entre valeurs réelles et prédites sont également envisagées, sous réserve de disposer des observations correspondantes.

---

# 3. Base de données PostgreSQL

Les deux voies de traitement exploitent la même base de données PostgreSQL : `airwatch`.

Les tables actuellement présentes sont :

| Table | Utilisation |
|---|---|
| `observations_clean` | Données historiques nettoyées |
| `pm25_features` | Variables préparées pour les analyses et la modélisation |
| `predictions` | Résultats du pipeline Streaming |

Cette organisation permet de centraliser les données préparées et les résultats prédictifs dans un même environnement.

---

# 4. Visualisation et monitoring

Grafana est utilisé pour exploiter les données stockées dans PostgreSQL et construire des tableaux de bord interactifs.

L'objectif est de faciliter :

- Le suivi des prédictions.
- La comparaison des stations.
- L'observation des délais de traitement.
- Le suivi des indicateurs de performance.
- L'analyse des résultats produits par le modèle.

---

# 5. Conclusion

La réalisation d'AirWatch a permis de mettre en place une architecture Big Data combinant deux approches complémentaires :

- Une voie froide dédiée au traitement et à l'analyse des données historiques.
- Une voie chaude dédiée au traitement des flux et à la prédiction de PM2.5.

L'intégration d'Apache Kafka, Hadoop HDFS, Apache Spark, Spark ML, PostgreSQL et Grafana permet de couvrir les principales étapes d'une chaîne de traitement Big Data, de l'ingestion des données jusqu'à leur exploitation analytique et prédictive.

**Projet académique Big Data — AirWatch**