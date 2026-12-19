# FraudGuard : détection de fraude bancaire en temps réel

Projet de fin de module **BPMN et Big Data / Ingénierie des Données** (FSTM 2026/2027), sujet 1.

## 1. Contexte

Une banque mobile traite des millions de transactions. Une petite partie sont des fraudes : le fraudeur
prend le contrôle d'un compte, transfère tout l'argent vers un autre compte, puis le retire.
FraudGuard détecte ces fraudes au moment où elles se produisent et fournit à l'équipe conformité un
tableau de bord sur les montants bloqués et l'historique de risque des comptes.

**Membres du groupe :**

| Nom | GitHub |
|---|---|
| Amine Ouadaf | [@amine-ouadaf](https://github.com/amine-ouadaf) |
| Ayoub Bouykhnfane | [@ayoub1hub](https://github.com/ayoub1hub) |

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

| Ordre | Job | Rôle | Durée mesurée |
|---|---|---|---|
| 1 | `batch/01_csv_to_parquet.py` | CSV HDFS → Parquet `/fraudguard/parquet/transactions` (partitionné par `type`, ajout de `tx_id`) | ~5 min |
| 2 | `batch/02_exploration.py` | Chiffres d'exploration → `big-data/results/exploration/` | ~1,5 min |

Les connecteurs Kafka et MongoDB sont intégrés à l'image Spark : aucun téléchargement au lancement.

### Rejouer les transactions dans Kafka

`big-data/producer/producer.py` relit le CSV dans l'ordre et publie chaque transaction dans le topic
`transactions`, à 100 transactions par seconde.

```powershell
docker compose --profile replay up producer                                      # tout le fichier
docker compose run --rm -e START_STEP=600 -e MAX_MESSAGES=5000 producer          # une partie seulement
```

| Paramètre (variable d'environnement) | Défaut | Rôle |
|---|---|---|
| `PRODUCER_RATE` | 100 | transactions par seconde (0 = sans limite) |
| `START_STEP` | 1 | commencer au step indiqué (par exemple la période de test du modèle) |
| `START_TX_ID` | 1 | reprendre après un arrêt (la valeur est affichée à la fin du rejeu) |
| `MAX_MESSAGES` | 0 | nombre maximal de messages (0 = tout le fichier) |
| `SIM_START` | 2026-01-01T00:00:00+00:00 | date simulée du step 1 |

**Format d'un message :**
- **clé** : compte émetteur (`nameOrig`). Toutes les transactions d'un même compte vont dans la même
  partition, et sont donc lues dans l'ordre.
- **valeur** : JSON, par exemple
  ```json
  {"tx_id":3,"step":1,"type":"TRANSFER","amount":181.0,"nameOrig":"C1305486145","oldbalanceOrg":181.0,
   "newbalanceOrig":0.0,"nameDest":"C553264065","oldbalanceDest":0.0,"newbalanceDest":0.0,
   "event_time":"2026-01-01T00:00:00Z"}
  ```
- `tx_id` : rang de la transaction dans le CSV, identique à celui du Parquet.
- `event_time` : heure simulée, égale à `SIM_START` + (`step` − 1) heures. Elle sert aux fenêtres
  temporelles et au watermark du streaming.
- **horodatage Kafka** : heure réelle d'envoi, qui sert à mesurer la latence de détection.
- **`isFraud` et `isFlaggedFraud` ne sont pas envoyés.** Le streaming ne peut donc pas utiliser la
  vérité terrain. L'évaluation se fait après coup, par jointure sur `tx_id` avec le Parquet.

**Mesures :** 2 000 messages envoyés à 99,2 par seconde, tous livrés, sans erreur. Les `tx_id` vont
de 1 à 2 000 sans trou, et les messages sont répartis sur les 3 partitions. La reprise à `START_STEP=600`
commence bien au premier `tx_id` de ce step (6 259 030).

> Après un test, videz le topic avant une vraie démonstration :
> `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --delete --topic transactions`
> puis `docker compose up kafka-init`.

### Détection en streaming (étape 3)

Ouvrez deux terminaux PowerShell dans le dossier du projet. Dans le premier, démarrez le job Spark :

```powershell
docker compose exec spark-master spark-submit /opt/fraudguard/big-data/streaming/01_detect.py
```

Attendez le message `[stream] topic=...`, puis, dans le second terminal, rejouez un échantillon de la
période de test :

```powershell
docker compose run --rm -e START_STEP=501 -e MAX_MESSAGES=5000 producer
```

Le job utilise `latest` comme offset de départ par défaut : démarrez-le avant le producteur. Il charge
le modèle MLlib depuis HDFS et affiche les transactions signalées avec leur score de fraude et leurs
règles. Les règles directes couvrent le compte émetteur vidé, le plafond PaySim de 10 000 000 et les
transactions risquées entre 2 h et 6 h simulées. Une seconde sortie suit les rafales de `TRANSFER` et
`CASH_OUT` vers un même destinataire, avec une fenêtre d'une heure, un seuil initial de 5 transactions
et un watermark de 2 heures sur `event_time`. Les seuils peuvent être ajustés avec `BURST_THRESHOLD`,
`BURST_WINDOW` et `WATERMARK_DELAY`.

Arrêtez le job Spark avec `Ctrl+C` après la démonstration.

### Persister les résultats (étape 5)

Pour enregistrer en même temps les alertes et l'archive, arrêtez le job `01_detect.py`, puis démarrez
ce job dans le premier terminal :

```powershell
docker compose exec spark-master spark-submit /opt/fraudguard/big-data/streaming/02_persist.py
```

Après le message `[persist] topic=...`, rejouez des transactions dans un second terminal, comme dans
l'exemple précédent. Le job écrit les alertes de transaction dans MongoDB, collection `alerts`, avec
`tx_id`, comptes, règles, score, horodatages et latence d'écriture. Les alertes de rafale sont mises à
jour par fenêtre et identifiées par le destinataire et le début de fenêtre.

Toutes les transactions scorées sont archivées en Parquet sous
`/fraudguard/archive/transactions/`, dans un sous-dossier par micro-lot afin qu'une reprise du même
checkpoint n'ajoute pas une seconde copie du lot. Le statut courant est enregistré dans la collection
MongoDB `account_risk` : absence de document = normal, `surveillé` = signal détecté, `bloqué` = compte
émetteur vidé avec un score d'au moins 0,95. Un statut ne redescend pas automatiquement. Chaque
changement est ajouté à `category_history` avec l'`event_time` simulé de la transaction qui l'a
provoqué : c'est la source des versions SCD2 de l'entrepôt (section 6). Les latences
moyenne et maximale sont affichées par micro-lot dans le terminal Spark.

Pour une alerte de rafale, `score` correspond au score maximal des transactions de la fenêtre. Les
écritures MongoDB sont des upserts avec des identifiants stables; une reprise d'un micro-lot ne crée
donc pas de doublons.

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

### Alimentation de l'entrepôt avec Talend (Partie 2, étape 2)

Les quatre jobs Talend (`j00_reference`, `j10_comptes_scd2`, `j20_transactions`, `j99_master`) sont
dans `data-engineering/talend/FRAUDGUARD`. Le mode d'import, les paramètres et les vérifications sont
décrits dans [data-engineering/talend/README.md](data-engineering/talend/README.md).

### Accès à HDFS depuis Talend (Windows)

HDFS renvoie au client le nom d'hôte du datanode (`datanode`). Pour que Talend, lancé sous Windows, puisse
télécharger l'export par WebHDFS, ajoutez cette ligne dans `C:\Windows\System32\drivers\etc\hosts` (en administrateur) :

```
127.0.0.1 namenode datanode
```

### MySQL : Docker ou XAMPP

Le `docker-compose.yml` fournit un MySQL 8 équivalent à celui de XAMPP. Si vous préférez le MySQL de XAMPP,
mettez `MYSQL_PORT=3307` dans `.env` (pour éviter le conflit de port) ou ne démarrez pas le service `mysql`.

## 5. Résultats de la partie Big Data

### 5.1 Exploration

Chiffres produits par `big-data/batch/02_exploration.py` (détail complet :
[`big-data/results/exploration/summary.md`](big-data/results/exploration/summary.md)).

**Conversion en Parquet** : 6 362 620 lignes, 266 Mo au lieu de 470,7 Mo pour le CSV (−43 %).
PaySim n'ayant pas d'identifiant, chaque transaction reçoit `tx_id` = son rang dans le fichier
(1 à 6 362 620). Cet identifiant stable sert de clé pour le producteur Kafka et l'entrepôt.

**Déséquilibre des classes** : 8 213 fraudes sur 6 362 620 transactions, soit **0,129 %**
(1 fraude pour 774 transactions normales). Les fraudes représentent 1,05 % des montants.
Un modèle qui prédit toujours « normal » aurait donc 99,87 % d'exactitude : on évalue avec
la précision et le rappel.

| Type | Transactions | Fraudes | Taux de fraude |
|---|---:|---:|---:|
| CASH_OUT | 2 237 500 | 4 116 | 0,184 % |
| PAYMENT | 2 151 495 | 0 | 0 % |
| CASH_IN | 1 399 284 | 0 | 0 % |
| TRANSFER | 532 909 | 4 097 | 0,769 % |
| DEBIT | 41 432 | 0 | 0 % |

Les fraudes n'existent **que dans TRANSFER et CASH_OUT**, ce qui correspond au scénario décrit
(transfert vers un autre compte, puis retrait).

**Règle d'origine `isFlaggedFraud`** (TRANSFER > 200 000) : 16 fraudes détectées, 0 fausse alerte,
mais 8 197 fraudes manquées. Précision 100 %, **rappel 0,19 %** : c'est la base à battre.

**Comportement des soldes** (TRANSFER et CASH_OUT) :

| Comportement | Non-fraudes | Fraudes |
|---|---:|---:|
| Montant = solde total de l'émetteur (compte entièrement vidé) | 1 (0,00 %) | 8 034 (97,8 %) |
| Solde de l'émetteur à 0 après la transaction | 1 180 062 (42,7 %) | 8 012 (97,6 %) |
| Soldes du destinataire à 0 avant et après | 1 706 (0,06 %) | 4 076 (49,6 %) |

Le « compte entièrement vidé » est le signal le plus fort. Ce signal est presque parfait dans PaySim :
c'est une propriété du simulateur, et il faudra le dire lors de la comparaison des approches.

**Autres constats utiles pour les règles de détection :**
- **Montants** : médiane des fraudes 440 963 contre 171 019 pour les non-fraudes. Mais 43 % des
  TRANSFER/CASH_OUT normaux dépassent 200 000, donc le montant seul génère beaucoup de fausses alertes.
  Les fraudes sont plafonnées à 10 000 000 (287 fraudes à ce plafond).
- **Rafales** : un compte émetteur n'apparaît presque jamais deux fois (au plus 3 transactions).
  Une règle de rafale doit donc porter sur le **compte destinataire** (jusqu'à 113 transactions reçues).
- **Heure** : les fraudes sont réparties uniformément sur les 24 heures, alors que le trafic normal
  chute la nuit. Entre 2 h et 5 h, le taux de fraude atteint 10 à 22 %, contre moins de 0,1 % de 9 h à 19 h
  (en supposant que la simulation démarre à minuit, 1 step = 1 heure).
- **Période** : la colonne `step` va de 1 à 743 (et non 744 comme indiqué sur Kaggle).

### 5.2 Comparaison des approches de détection

L'évaluation porte sur les steps 501 à 743 (300 813 transactions, dont 2 652 fraudes). Le modèle,
une régression logistique pondérée produite par `big-data/batch/03_train_model.py`, a été entraîné
sur les steps 1 à 500 ; ses métriques détaillées sont dans
[`big-data/results/model/metrics.json`](big-data/results/model/metrics.json). La pondération des
classes modifie la calibration des probabilités : le seuil 0,5 est une base à ajuster. Les règles sont : compte vidé sur
`TRANSFER`/`CASH_OUT`, montant au plafond PaySim de 10 000 000, transaction risquée entre 2 h et 6 h
simulées, ou au moins cinq `TRANSFER`/`CASH_OUT` vers un même destinataire pendant la même heure.
`isFraud` est utilisé uniquement pour calculer les résultats; `isFlaggedFraud` n'est utilisé par
aucune approche. La combinaison déclenche une alerte si les règles **ou** le modèle signalent la
transaction.

| Approche | TP | FN | FP | TN | Précision | Rappel | F1 | Exactitude |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Règles seules | 2 645 | 7 | 528 | 297 633 | 83,36 % | 99,74 % | 90,82 % | 99,8221 % |
| Modèle seul | 2 644 | 8 | 2 | 298 159 | 99,92 % | 99,70 % | 99,81 % | 99,9967 % |
| Règles + modèle (OU) | 2 651 | 1 | 530 | 297 631 | 83,34 % | 99,96 % | 90,90 % | 99,8235 % |

TP = fraudes correctement détectées, FN = fraudes manquées, FP = fausses alertes et TN = transactions
normales correctement ignorées. Le modèle seul obtient la meilleure précision (2 fausses alertes).
La combinaison réduit les fraudes manquées à une, au prix de 530 fausses alertes; elle privilégie
donc le rappel. Les règles seules atteignent également un rappel élevé, mais génèrent 528 fausses
alertes.

![Comparaison des métriques et matrices de confusion](big-data/results/evaluation/comparison.png)

PaySim est un jeu synthétique. Le signal « montant égal au solde de l'émetteur » est presque propre
aux fraudes dans ces données; ces résultats ne garantissent pas la même performance sur des opérations
bancaires réelles. L'exactitude seule est peu informative avec une classe de fraude aussi rare.

Le calcul est reproductible avec [`04_evaluate_detection.py`](big-data/batch/04_evaluate_detection.py).
Les matrices et métriques détaillées sont conservées dans
[`metrics.json`](big-data/results/evaluation/metrics.json) et le rapport lisible dans
[`report.md`](big-data/results/evaluation/report.md).

### 5.3 Démonstration temps réel

Lors d'un rejeu de démonstration de 5 000 transactions (steps 501 à 514), Spark a archivé les **5 000**
transactions scorées dans HDFS et effectué **220 upserts d'alertes** dans MongoDB. Aucune rafale n'a
atteint le seuil de cinq transactions vers un même destinataire dans une fenêtre d'une heure.

La latence observée, calculée à partir de l'horodatage Kafka au moment de préparer l'upsert MongoDB,
est d'environ **10,12 s en moyenne pondérée** et **17,19 s au maximum**. Cette mesure correspond à
cet essai local et inclut le démarrage et le traitement par micro-lots; elle n'est pas une mesure de
capacité en production. Le détail est conservé dans
[`big-data/results/streaming/persistence_demo.json`](big-data/results/streaming/persistence_demo.json).

## 6. Entrepôt de données

Le grain de `fact_transaction` est **une ligne par transaction**, identifiée par `tx_id`. Ce grain
permet d’agréger les montants et les résultats de détection sans compter plusieurs fois une transaction.
Une transaction pouvant déclencher plusieurs règles, `bridge_transaction_rule` relie les règles aux
faits sans dupliquer ceux-ci.

La dimension `dim_account` suit les changements de risque en **SCD type 2** : chaque changement crée
une version avec `valid_from`, `valid_to`, `is_current` et `version_number`. Les faits référencent la
version qui était valable au moment de la transaction. Les dates de validité sont exprimées en temps
simulé, comme `dim_time.event_time`, et non en heure réelle : on compare ainsi deux dates du même
axe. Elles viennent de `account_risk.category_history`. Cette dimension joue deux rôles dans le fait :
émetteur (`sender_account_sk`) et destinataire (`recipient_account_sk`). `dim_time` associe le step
PaySim au jour et à l’heure simulés. Les types de transactions sont préchargés; les règles sont
référencées par leur code dans `dim_detection_rule`.

```mermaid
erDiagram
    DIM_TIME ||--o{ FACT_TRANSACTION : date
    DIM_TRANSACTION_TYPE ||--o{ FACT_TRANSACTION : type
    DIM_ACCOUNT ||--o{ FACT_TRANSACTION : emetteur
    DIM_ACCOUNT ||--o{ FACT_TRANSACTION : destinataire
    FACT_TRANSACTION ||--o{ BRIDGE_TRANSACTION_RULE : declenche
    DIM_DETECTION_RULE ||--o{ BRIDGE_TRANSACTION_RULE : regle
    DIM_TIME {
        int time_key PK
        datetime event_time
        int simulation_day
        tinyint hour_of_day
    }
    DIM_TRANSACTION_TYPE {
        smallint transaction_type_key PK
        varchar type_code
    }
    DIM_ACCOUNT {
        bigint account_sk PK
        varchar account_id
        enum risk_category
        datetime valid_from
        datetime valid_to
        boolean is_current
        int version_number
    }
    FACT_TRANSACTION {
        bigint tx_id PK
        int time_key FK
        smallint transaction_type_key FK
        bigint sender_account_sk FK
        bigint recipient_account_sk FK
        decimal amount
        boolean predicted_fraud
        decimal fraud_score
        boolean is_fraud
    }
    DIM_DETECTION_RULE {
        smallint rule_key PK
        varchar rule_code
        varchar rule_name
    }
    BRIDGE_TRANSACTION_RULE {
        bigint tx_id PK, FK
        smallint rule_key PK, FK
    }
```

Le script MySQL est [`data-engineering/sql/01_warehouse_schema.sql`](data-engineering/sql/01_warehouse_schema.sql).
Le dictionnaire détaillant chaque colonne est dans
[`data-engineering/docs/data_dictionary.md`](data-engineering/docs/data_dictionary.md).

## 7. Tableau de bord Power BI

Le rapport est livré sous deux formes dans [`data-engineering/powerbi/`](data-engineering/powerbi/) :
`fraudguard.pbix`, le fichier à ouvrir, et le projet `fraudguard.pbip` (dossiers `.Report` et
`.SemanticModel` en JSON et TMDL), qui rend chaque modification lisible dans Git.

Power BI Desktop lit l'entrepôt MySQL `localhost:3307`, base `fraudguard_dw`, en mode **Import** ;
le pilote [MySQL Connector/NET](https://dev.mysql.com/downloads/connector/net/) est requis. Le mot de
passe n'est pas enregistré dans le fichier : Power BI le demande au premier **Actualiser**. Le tableau
de bord est la couche décisionnelle : la détection elle-même se fait en temps réel dans Spark, et
l'entrepôt est alimenté par lots par Talend. Après un nouveau rejeu et un `j99_master`, il suffit
d'actualiser le rapport.

Les chiffres ci-dessous portent sur les 5 000 transactions rejouées depuis le step 501
(`MAX_MESSAGES=5000`). Sur ce petit échantillon, le modèle ne commet aucune erreur ; sur toute la
période de test, il manque 8 fraudes et produit 2 fausses alertes (section 5.2).

### Modèle et mesures

Les relations suivent le schéma en étoile de la section 6. `dim_account` est reliée au fait par
l'émetteur (relation active) ; la relation destinataire existe mais reste inactive.

| Mesure | Définition | Valeur |
|---|---|---:|
| Transactions | nombre de lignes de `fact_transaction` | 5 000 |
| Alertes du modèle | transactions avec `predicted_fraud` vrai | 148 |
| Montant bloqué | somme des montants des transactions signalées par la détection | 273 408 681,52 |
| Fraudes réelles (PaySim) | transactions avec `is_fraud` vrai, utilisé seulement pour évaluer | 148 |
| Taux de fraude | fraudes ÷ transactions | 2,96 % |
| Fausses alertes | alertes dont `is_fraud` est faux | 0 |
| Taux de fausses alertes | fausses alertes ÷ alertes | 0,00 % |
| Déclenchements de règles | lignes de `bridge_transaction_rule` ; une alerte peut en compter plusieurs | 415 |
| Comptes | comptes distincts dans leur version courante (SCD2) | 9 996 |

L'alerte est décidée par le score du modèle. Les règles ne l'expliquent qu'après coup : 148 alertes ont
produit 415 déclenchements (score 148, compte émetteur vidé 145, heure risquée 116, montant au
plafond 6).

### Pages

**Vue d'ensemble** : indicateurs clés, fraudes et alertes par type de transaction, déclenchements par
règle, comptes par catégorie de risque (138 bloqués, 302 surveillés, 9 556 normaux) et alertes par
heure simulée. Les heures de 9 h à 19 h sont vides car le rejeu de 5 000 transactions ne couvre que la
nuit du 21 au 22 janvier simulé.

![Vue d'ensemble](data-engineering/powerbi/captures/vue_ensemble.png)

**Alertes** : file de travail des analystes, triée par score décroissant, filtrable par catégorie de
risque de l'émetteur et par type de transaction.

![File de travail des analystes](data-engineering/powerbi/captures/alertes.png)

### Sécurité au niveau des lignes (RLS)

| Rôle | Filtre | Ce que voit le rôle |
|---|---|---|
| `direction` | aucun | tout : 5 000 transactions, 9 996 comptes |
| `analyste` | `dim_account[risk_category] IN { "surveillé", "bloqué" }` | 440 comptes à risque et leurs 220 transactions émises, dont les 148 alertes |

Le filtre porte sur `dim_account` et se propage au fait par la relation émetteur. Pour le tester dans
Power BI Desktop : **Modélisation > Afficher comme > analyste**. Après publication, chaque rôle est
associé à un groupe d'utilisateurs dans le service Power BI.

## Structure du dépôt

```
.
├── TASKS.md                  # feuille de route : fait / à faire
├── docker-compose.yml
├── .env.example
├── data/                     # PaySim CSV (non versionné)
├── infra/                    # configuration des conteneurs
│   ├── hadoop/               # hadoop.env, init-hdfs.sh
│   ├── spark/                # Dockerfile, spark-defaults.conf
│   └── mongo/                # init-mongo.js
├── big-data/
│   ├── producer/             # producteur Kafka (rejeu PaySim)
│   ├── batch/                # exploration, conversion Parquet, entraînement MLlib, export pour Talend
│   ├── streaming/            # détection, alertes MongoDB et archive HDFS
│   └── results/              # métriques, captures d'écran
└── data-engineering/
    ├── sql/                  # création de l'entrepôt MySQL (exécuté au 1er démarrage)
    ├── talend/               # projet Talend (FRAUDGUARD/) et requêtes SQL des jobs (sql/)
    ├── powerbi/              # rapport .pbix, projet .pbip et captures
    └── docs/                 # dictionnaire de données
```
