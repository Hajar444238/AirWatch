# 🌍 AirWatch — Big Data Platform for Air Quality Monitoring and Prediction

<p align="center">
  <img src="docs/architecture/Architecture_projet.png" alt="AirWatch - Architecture globale du projet" width="100%">
</p>

<p align="center">
  <strong>Surveillance, analyse et prédiction de la qualité de l'air grâce aux technologies Big Data.</strong>
</p>

---

## 1. Présentation du projet

**AirWatch** est une plateforme Big Data dédiée à la surveillance, à l'analyse et à la prévision de la qualité de l'air.

Le projet repose sur une architecture distribuée permettant de collecter, stocker et traiter des données environnementales provenant de plusieurs stations de surveillance.

Il combine deux approches complémentaires :

- **Voie froide (Cold Path)** : traitement Batch des données historiques pour réaliser des analyses statistiques et temporelles.
- **Voie chaude (Hot Path)** : traitement Streaming des événements avec prédiction de la concentration de PM2.5 en temps réel.

Les résultats sont centralisés dans PostgreSQL et exploités à travers des tableaux de bord interactifs avec Grafana.

## 2. Problématique

Les stations de surveillance environnementale génèrent d'importants volumes de données qui nécessitent des mécanismes adaptés pour leur collecte, leur stockage et leur traitement.

Les approches traditionnelles peuvent présenter des limites face au volume, à la diversité et à la fréquence de ces informations.

**Comment concevoir une plateforme Big Data capable de traiter des données environnementales à grande échelle, d'analyser l'évolution de la pollution atmosphérique et de prévoir les concentrations de PM2.5 ?**

## 3. Objectifs du projet

- Concevoir une infrastructure Big Data distribuée et conteneurisée.
- Mettre en place une chaîne d'ingestion avec Apache Kafka.
- Assurer le stockage distribué des données avec Hadoop HDFS.
- Exploiter Apache Spark pour les traitements Batch et Streaming.
- Nettoyer, transformer et préparer les données environnementales.
- Développer et intégrer un modèle de Machine Learning pour prévoir la concentration de PM2.5.
- Centraliser les résultats dans une base PostgreSQL.
- Construire des dashboards interactifs avec Grafana pour suivre les analyses et les prédictions.

## 4. Dataset

Le projet utilise le dataset **Beijing Multi-Site Air Quality Data**, disponible sur l'UCI Machine Learning Repository.

Ce jeu de données contient des observations horaires collectées auprès de 12 stations de surveillance de la qualité de l'air à Pékin, entre 2013 et 2017.

| Caractéristique | Description |
|---|---|
| Zone géographique | Pékin, Chine |
| Période | 2013–2017 |
| Nombre de stations | 12 |
| Nombre d'observations | 420 768 |
| Fréquence | Horaire |
| Variable cible | PM2.5 |

Les données comprennent notamment les concentrations de PM2.5, PM10, SO2, NO2, CO et O3, ainsi que des variables météorologiques telles que la température, la pression atmosphérique, l'humidité et la vitesse du vent.

**Source :** [UCI Machine Learning Repository — Beijing Multi-Site Air Quality Data](https://archive.ics.uci.edu/dataset/501/beijing+multi+site+air+quality+data)

## 5. Architecture globale

AirWatch s'appuie sur une architecture organisée en plusieurs couches : ingestion, stockage, traitement, Machine Learning et restitution.

### 5.1. Vue générale des deux voies de traitement

```mermaid
flowchart TD
    A["Dataset UCI<br/>Beijing Air Quality"] --> B["Python Producer"]
    B --> C["Apache Kafka<br/>Topic : air-quality"]

    C --> D["Hadoop HDFS<br/>Archivage des données"]
    D --> E["VOIE FROIDE — BATCH"]
    E --> F["Apache Spark Batch"]
    F --> G["Nettoyage et préparation"]
    G --> H["PostgreSQL<br/>observations_clean<br/>pm25_features"]

    C --> I["VOIE CHAUDE — STREAMING"]
    I --> J["Spark Structured Streaming"]
    K["Modèle Spark ML<br/>stocké dans HDFS"] --> J
    J --> L["Prédiction PM2.5 à t+1h"]
    L --> M["PostgreSQL<br/>predictions"]

    H --> N["Grafana"]
    M --> N
```

### 5.2. Voie froide — Cold Path (Batch Processing)

La voie froide est consacrée au traitement et à l'analyse des données historiques.

Le traitement réalisé avec Apache Spark comprend notamment :

- Le nettoyage et la préparation des données.
- L'analyse des valeurs manquantes.
- Le calcul de statistiques descriptives.
- L'analyse des valeurs aberrantes.
- L'étude des concentrations de PM2.5 par station.
- L'analyse des évolutions temporelles et saisonnières.
- L'étude des corrélations entre les variables.
- La préparation des variables nécessaires à la modélisation.

Les données préparées et les résultats analytiques sont exploités dans l'environnement de stockage et de restitution du projet.

Les principales tables PostgreSQL associées à cette partie sont :

- `observations_clean` : observations historiques nettoyées.
- `pm25_features` : variables préparées pour les analyses et la modélisation.

### 5.3. Voie chaude — Hot Path (Streaming Processing)

La voie chaude permet de traiter les événements transmis en continu et de produire des prévisions de PM2.5.

Le pipeline réalisé suit les étapes suivantes :

1. Lecture des fichiers CSV par un producteur Python.
2. Publication des observations dans le topic Kafka `air-quality`.
3. Consommation des événements par Apache Spark Structured Streaming.
4. Chargement du modèle prédictif depuis Hadoop HDFS.
5. Préparation des variables nécessaires à la prédiction.
6. Prédiction de la concentration de PM2.5 à l'horizon d'une heure.
7. Enregistrement des résultats dans PostgreSQL.

La table `predictions` conserve notamment la station, l'heure de l'observation, la valeur réelle de PM2.5, la valeur prédite, l'heure cible et les informations de traitement.

## 6. Machine Learning — Prédiction de PM2.5

Un modèle de régression linéaire développé avec **Spark ML** est intégré au pipeline Streaming.

Il utilise les observations précédentes, les concentrations d'autres polluants et les variables météorologiques pour prévoir la concentration de PM2.5 à l'heure suivante.

**Caractéristiques du modèle :**

- Algorithme : régression linéaire.
- Environnement : Apache Spark ML.
- Variable cible : PM2.5 à t+1h.
- Stockage du modèle : Hadoop HDFS.
- Intégration : Spark Structured Streaming.

Les métriques communiquées pour l'évaluation du modèle sont :

| Métrique | Régression linéaire | Persistance |
|---|---:|---:|
| MAE | 9,87 | 10,11 |
| RMSE | 18,23 | 19,20 |

Ces résultats montrent une amélioration par rapport au modèle de persistance sur le jeu d'évaluation utilisé.

## 7. Base de données et restitution

Les résultats des deux voies de traitement sont centralisés dans une même base PostgreSQL nommée `airwatch`.

| Table | Rôle |
|---|---|
| `observations_clean` | Stockage des observations historiques nettoyées |
| `pm25_features` | Stockage des variables préparées |
| `predictions` | Stockage des résultats prédictifs du Streaming |

**Grafana** est utilisé pour construire les tableaux de bord de visualisation et de monitoring.

Les visualisations permettent notamment de suivre :

- Le nombre total de prédictions générées.
- Le nombre de stations représentées.
- Le délai moyen de traitement par station.
- La concentration moyenne de PM2.5 prédite par station.
- Les comparaisons entre les valeurs réelles et prédites lorsque les observations correspondantes sont disponibles.

Les captures des dashboards et les résultats détaillés sont disponibles dans le dossier [`restitution/`](restitution/README.md).

## 8. Résultats obtenus

Lors d'un test de replay des données dans le pipeline Streaming, les résultats suivants ont été vérifiés dans PostgreSQL :

| Indicateur | Résultat observé |
|---|---:|
| Prédictions enregistrées | 574 |
| Stations représentées | 11 |
| Délai observé sur les derniers événements | Environ 3 secondes |

Ces résultats correspondent à un état de test du pipeline. La station Xicheng n'était pas encore représentée dans les données enregistrées lors de cette vérification.

Ils confirment le fonctionnement de la chaîne d'ingestion, de traitement prédictif et d'enregistrement des résultats dans PostgreSQL.

## 9. Technologies utilisées

| Technologie | Rôle dans le projet |
|---|---|
| Python | Développement des scripts et ingestion des données |
| Apache Kafka | Ingestion et gestion des flux |
| Hadoop HDFS | Stockage distribué et archivage |
| Apache Spark | Traitement distribué Batch et Streaming |
| Spark ML | Développement et intégration du modèle prédictif |
| PostgreSQL | Stockage et consultation des résultats |
| Grafana | Visualisation et monitoring |
| Pandas | Manipulation et préparation des données |
| Docker & Docker Compose | Conteneurisation et déploiement de l'infrastructure |
| SQL | Interrogation et exploitation des données |

## 10. Organisation du projet

```text
AirWatch/
│
├── data/                  # Dataset et fichiers CSV
├── infra/                 # Infrastructure Docker et configuration
├── ingestion/             # Scripts Python et producteurs Kafka
├── storage/               # Archivage et stockage HDFS
├── streaming/             # Traitement continu et prédictions
├── docs/
│   └── architecture/
│       └── Architecture_projet.png
├── restitution/
│   ├── batch/             # Captures et résultats Batch
│   ├── streaming/         # Captures et résultats Streaming
│   └── README.md          # Documentation de restitution
│
└── README.md              # Documentation principale
```

## 11. Perspectives d'amélioration

Plusieurs évolutions peuvent être envisagées :

- Étendre les tests Streaming à l'ensemble des observations et des 12 stations.
- Améliorer et comparer différents modèles prédictifs.
- Renforcer le suivi des performances et de la latence du pipeline.
- Enrichir les dashboards avec de nouvelles visualisations.
- Améliorer la comparaison entre les valeurs réelles et les prévisions.

---

**Projet académique Big Data — AirWatch**
