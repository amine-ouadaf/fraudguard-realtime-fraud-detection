# FraudGuard : détection de fraude bancaire en temps réel

Projet de fin de module **BPMN et Big Data / Ingénierie des Données** (FSTM 2026/2027), sujet 1.

## 1. Contexte

Une banque mobile traite des millions de transactions. Une petite partie sont des fraudes : le fraudeur
prend le contrôle d'un compte, transfère tout l'argent vers un autre compte, puis le retire.
FraudGuard détecte ces fraudes au moment où elles se produisent et fournit à l'équipe conformité un
tableau de bord sur les montants bloqués et l'historique de risque des comptes.

**Membres du groupe :** _à compléter_

## 2. Architecture

```
            Partie Big Data                                     Partie Ingénierie des Données
┌──────────┐   ┌───────────────┐   ┌──────────────────────┐   ┌────────────┐   ┌──────────────┐   ┌──────────┐
│ PaySim   │──▶│ Kafka         │──▶│ Spark Structured     │──▶│ MongoDB    │──▶│ Talend (ETL) │──▶│ MySQL    │──▶ Power BI
│ CSV      │   │ topic         │   │ Streaming : règles + │   │ alertes    │   │ incrémental  │   │ entrepôt │
│ 6,3 M tx │   │ transactions  │   │ modèle MLlib (score) │   ├────────────┤   │ SCD type 2   │   └──────────┘
└────┬─────┘   └───────────────┘   └──────────────────────┘   │ HDFS       │──▶│              │
     │                                                        │ archive    │   └──────────────┘
     └──▶ HDFS (CSV brut ─▶ Parquet) ─▶ Spark batch : exploration + entraînement du modèle
```

## 3. Données

| | |
|---|---|
| Jeu de données | PaySim, « Synthetic Financial Datasets For Fraud Detection » |
| Source | <https://www.kaggle.com/datasets/ealaxi/paysim1> |
| Volume | environ 6,3 millions de transactions sur 744 heures (colonne `step`), CSV d'environ 470 Mo |
| Colonnes | `step`, `type`, `amount`, `nameOrig`, `oldbalanceOrg`, `newbalanceOrig`, `nameDest`, `oldbalanceDest`, `newbalanceDest`, `isFraud`, `isFlaggedFraud` |

> La colonne `isFraud` sert **uniquement à évaluer** les résultats, jamais à les produire.

## 4. Lancement

### Prérequis

- Docker Desktop (au moins 8 Go de RAM alloués)
- Talend Open Studio, Power BI Desktop (sur Windows, hors Docker)
- Le fichier PaySim `PS_20174392719_1491204439457_log.csv` téléchargé depuis Kaggle et placé dans `data/`

### Démarrer la plateforme

```powershell
Copy-Item .env.example .env     # une seule fois
docker compose up -d --build
```

Cette commande démarre HDFS, Kafka, Spark, MongoDB et MySQL, puis :
- `hdfs-init` crée `/fraudguard/{raw,parquet,archive,checkpoints,models}` et copie le CSV de `data/` dans `/fraudguard/raw/` ;
- `kafka-init` crée le topic `transactions` (3 partitions).

Suivre l'initialisation : `docker compose logs -f hdfs-init kafka-init`

### Lancer un job Spark

```powershell
docker compose exec spark-master spark-submit /opt/fraudguard/big-data/batch/<job>.py
```

Le premier `spark-submit` télécharge les connecteurs Kafka et MongoDB, qui sont ensuite gardés en cache.

### Rejouer les transactions dans Kafka

```powershell
docker compose --profile replay up producer
```

### Arrêter

```powershell
docker compose down        # garde les données (volumes)
docker compose down -v     # supprime aussi HDFS, MongoDB et MySQL
```

### Interfaces et ports

| Service | URL / adresse | Usage |
|---|---|---|
| HDFS (namenode) | <http://localhost:9870> | explorer les fichiers HDFS |
| Spark master | <http://localhost:8080> | état du cluster |
| Spark job en cours | <http://localhost:4040> | étapes, streaming |
| Kafka UI | <http://localhost:8085> | topics, messages |
| Mongo Express | <http://localhost:8083> | alertes (admin / admin) |
| phpMyAdmin | <http://localhost:8082> | entrepôt MySQL |
| Kafka (depuis l'hôte) | `localhost:9092` | |
| MongoDB | `mongodb://localhost:27017/fraudguard` | Talend |
| MySQL | `localhost:<MYSQL_PORT>` (3306 par défaut), base `fraudguard_dw` | Talend, Power BI |
| HDFS RPC | `hdfs://localhost:9000` | Talend |

### Accès à HDFS depuis Talend (Windows)

HDFS renvoie au client le nom d'hôte du datanode (`datanode`). Pour que Talend, lancé sous Windows, puisse
lire les blocs, ajoutez cette ligne dans `C:\Windows\System32\drivers\etc\hosts` (en administrateur) :

```
127.0.0.1 namenode datanode
```

### MySQL : Docker ou XAMPP

Le `docker-compose.yml` fournit un MySQL 8 équivalent à celui de XAMPP. Si vous préférez le MySQL de XAMPP,
mettez `MYSQL_PORT=3307` dans `.env` (pour éviter le conflit de port) ou ne démarrez pas le service `mysql`.

## 5. Résultats de la partie Big Data

_À compléter : chiffres de l'exploration (fraudes par type, déséquilibre des classes), comparaison
règles / modèle / règles + modèle (précision, rappel, matrice de confusion), latence mesurée des alertes._

## 6. Entrepôt de données

_À compléter : schéma en étoile, justification du grain (une ligne = une transaction), SCD type 2 sur la
dimension compte, dimension compte à rôles (émetteur / destinataire). Dictionnaire de données dans
`data-engineering/docs/`._

## 7. Tableau de bord Power BI

_À compléter : captures. Rôles RLS : analyste, direction._

## Structure du dépôt

```
.
├── docker-compose.yml
├── .env.example
├── data/                     # PaySim CSV (non versionné)
├── infra/                    # configuration des conteneurs
│   ├── hadoop/               # hadoop.env, init-hdfs.sh
│   ├── spark/                # Dockerfile, spark-defaults.conf
│   └── mongo/                # init-mongo.js
├── big-data/
│   ├── producer/             # producteur Kafka (rejeu PaySim)
│   ├── batch/                # exploration, conversion Parquet, entraînement MLlib
│   ├── streaming/            # jobs Spark Structured Streaming
│   └── results/              # métriques, captures d'écran
└── data-engineering/
    ├── sql/                  # création de l'entrepôt MySQL (exécuté au 1er démarrage)
    ├── talend/               # jobs Talend exportés
    ├── powerbi/              # fichier .pbix
    └── docs/                 # dictionnaire de données
```
