# FraudGuard : feuille de route

Suivi des tâches du projet, dans l'ordre où elles doivent être faites, d'après l'énoncé
« Projets de fin de module, BPMN et Big Data / Ingénierie des Données » (sujet 1).

Légende : `[x]` fait · `[ ]` à faire · **Dépend de** : tâches à terminer avant.
Mettre à jour ce fichier à chaque tâche terminée, dans le même commit que le travail.

---

## Vue d'ensemble

| # | Bloc | État |
|---|---|---|
| 0 | Mise en place (Docker, dépôt, données) | ✅ fait |
| 1 | Big Data : HDFS, Parquet, exploration | ✅ fait |
| 2 | Big Data : producteur Kafka | ✅ fait |
| 3 | Big Data : modèle MLlib | ✅ fait |
| 4 | Big Data : détection en streaming | ✅ fait |
| 5 | Big Data : alertes MongoDB et archive HDFS | ✅ fait |
| 6 | Big Data : évaluation et démonstration | ✅ fait |
| 7 | Ingénierie : conception de l'entrepôt | ⬜ à faire (peut commencer maintenant) |
| 8 | Ingénierie : alimentation Talend | ⬜ à faire |
| 9 | Ingénierie : tableau de bord Power BI | ⬜ à faire |
| 10 | Livrables finaux (README, vidéo, soutenance) | ⬜ à faire |

---

## 0. Mise en place ✅

- [x] Arborescence du dépôt conforme à l'annexe (`big-data/`, `data-engineering/`)
- [x] `docker-compose.yml` : toute la plateforme démarre en une commande (HDFS, Kafka, Spark, MongoDB, MySQL)
- [x] Dépôt GitHub public créé : https://github.com/amine-ouadaf/fraudguard-realtime-fraud-detection
- [x] Données PaySim téléchargées (Kaggle) et source citée dans le README
- [x] Ajouter les membres du groupe comme collaborateurs GitHub (invitation envoyée à `ayoub1hub`,
  droits d'écriture, en attente d'acceptation)
- [x] Renseigner les noms des membres dans le README (Amine Ouadaf, Ayoub Bouykhnfane)

## Partie 1 : Big Data

### 1. Chargement, conversion et exploration ✅ (énoncé, étape 1)

- [x] Charger le CSV dans HDFS (`/fraudguard/raw/`), service `hdfs-init`
- [x] Convertir en Parquet (`/fraudguard/parquet/transactions`) : `big-data/batch/01_csv_to_parquet.py`
- [x] Explorer avec Spark (nombre de transactions et de fraudes, répartition par type, soldes) :
  `big-data/batch/02_exploration.py` → `big-data/results/exploration/`
- [x] Chiffres reportés dans le README (section 5.1)

### 2. Producteur Kafka ✅ (énoncé, étape 2)

- [x] `big-data/producer/producer.py` : rejoue les transactions dans le topic `transactions`
- [x] Environ 100 transactions par seconde (mesuré : 99,2 à 99,9 par seconde)
- [x] Clé du message = compte émetteur
- [x] `isFraud` jamais envoyé (évaluation par jointure sur `tx_id`)
- [x] Reprise possible (`START_STEP`, `START_TX_ID`), documentée dans le README

### 3. Modèle de classification MLlib ✅ (énoncé, étape 4)

Placé avant le streaming, car le streaming applique ce modèle.
**Dépend de :** 1.

- [x] Coupure temporelle : entraînement steps 1 à 500, test steps 501 à 743
- [x] Construire les variables à partir des seuls champs disponibles dans le flux (pas `isFraud`, pas
  `isFlaggedFraud`) : type, montant, écarts de soldes, compte vidé, heure simulée...
- [x] Gérer le déséquilibre des classes par pondération inverse de la fréquence
- [x] Entraîner et évaluer une régression logistique pondérée sur la période de test (seuil initial 0,5)
- [x] Sauvegarder le modèle dans HDFS (`/fraudguard/models/fraudguard-logistic-regression`)
- [x] Enregistrer les métriques dans `big-data/results/model/metrics.json` et les résumer dans le README

### 4. Détection en streaming ✅ (énoncé, étape 3)

**Dépend de :** 2 et 3.

- [x] Job Spark Structured Streaming `big-data/streaming/01_detect.py` lisant `transactions`
- [x] Fenêtre d'une heure et watermark de deux heures sur `event_time`
- [x] Règles de détection appuyées sur l'exploration :
  - [x] compte entièrement vidé (montant = solde de l'émetteur, sur TRANSFER et CASH_OUT)
  - [x] rafale d'au moins cinq `TRANSFER`/`CASH_OUT` vers un même **compte destinataire** dans une fenêtre
    (un émetteur n'apparaît presque jamais deux fois dans PaySim)
  - [x] montant égal au plafond PaySim de 10 000 000
  - [x] transaction risquée la nuit (heures 2 à 5 simulées)
- [x] Appliquer le modèle de l'étape 3 au flux et afficher un score de risque

### 5. Sorties du streaming ✅ (énoncé, étape 5)

**Dépend de :** 4.

- [x] Écrire les alertes dans MongoDB (collection `alerts` : tx_id, compte, règle(s), score, horodatages)
- [x] Archiver **toutes** les transactions avec leur score dans HDFS (`/fraudguard/archive/`, Parquet)
- [x] Définir et tenir à jour la catégorie de risque des comptes (normal, surveillé, bloqué) : elle
  alimente la dimension compte en SCD type 2 (voir 7)
- [x] Mesurer la latence : horodatage Kafka (envoi) → écriture de l'alerte

### 6. Évaluation et démonstration ✅ (résultats à présenter)

**Dépend de :** 3, 4 et 5.

- [x] Comparaison chiffrée des règles seules, du modèle seul et des règles + modèle sur les steps
  501–743, avec précision, rappel et matrices de confusion dans `big-data/results/evaluation/`
- [x] Signaler que le signal « compte vidé » est une propriété du simulateur PaySim
- [x] Démonstration : alertes écrites en direct dans MongoDB, avec latence mesurée dans
  `big-data/results/streaming/persistence_demo.json`
- [x] Reporter les résultats dans le README (sections 5.2 et 5.3), avec les rapports et la
  visualisation `big-data/results/evaluation/comparison.png`

## Partie 2 : Ingénierie des Données

### 7. Conception de l'entrepôt ⬜ (énoncé, étape 1)

Peut commencer dès maintenant, en parallèle de la partie 1.

- [ ] Schéma en étoile, grain de la table de faits : **une ligne = une transaction** (clé naturelle `tx_id`)
- [ ] **SCD type 2** sur la dimension compte : catégorie de risque (normal, surveillé, bloqué), avec
  dates de début et de fin de validité et une version courante
- [ ] **Dimension à rôles** : la dimension compte joue le rôle d'émetteur et de destinataire
- [ ] Autres dimensions : temps (jour, heure simulée), type de transaction, règle de détection...
- [ ] Script de création MySQL dans `data-engineering/sql/` (exécuté au premier démarrage du conteneur)
- [ ] Dictionnaire de données (chaque table, chaque colonne) dans `data-engineering/docs/`
- [ ] Justifier le grain et dessiner le schéma dans le README (section 6)

### 8. Alimentation avec Talend ⬜ (énoncé, étape 2)

**Dépend de :** 5 et 7.

- [ ] Ajouter `127.0.0.1 namenode datanode` dans le fichier hosts de Windows (accès HDFS)
- [ ] Jobs Talend depuis MongoDB (alertes, catégories de risque) et depuis l'archive HDFS (transactions scorées)
- [ ] Chargement **incrémental** : relancer les jobs ne crée aucun doublon (clé `tx_id`)
- [ ] Gestion des **rejets** (lignes invalides écartées dans une table ou un fichier de rejets)
- [ ] **Journal** d'exécution (date, nombre de lignes lues, chargées, rejetées)
- [ ] Mise à jour SCD2 de la dimension compte (fermer l'ancienne version, ouvrir la nouvelle)
- [ ] Exporter les jobs dans `data-engineering/talend/`
- [ ] Résultat à montrer : l'historique SCD2 d'un compte passé de « normal » à « bloqué »

### 9. Tableau de bord Power BI ⬜ (énoncé, étape 3)

**Dépend de :** 8.

- [ ] Connexion à MySQL (`localhost:<MYSQL_PORT>`, base `fraudguard_dw`)
- [ ] Indicateurs attendus :
  - [ ] montant bloqué
  - [ ] nombre de fraudes et taux de fraude
  - [ ] fraudes par type de transaction
  - [ ] alertes par règle
  - [ ] taux de fausses alertes
  - [ ] répartition des comptes par catégorie de risque
- [ ] Sécurité au niveau des lignes (RLS) avec deux rôles : **analyste** et **direction**
- [ ] Fichier `.pbix` dans `data-engineering/powerbi/` et captures dans le README (section 7)

## 10. Livrables finaux ⬜

- [ ] README complet : contexte, membres, architecture, lancement, données, résultats chiffrés et
  captures, schéma de l'entrepôt, captures Power BI
- [ ] Chaque chiffre du README reproductible en relançant le projet
- [ ] Vidéo de démonstration de **3 minutes au maximum**
- [ ] Commits réguliers de **chaque** membre du groupe
- [ ] Chaque membre capable d'expliquer **n'importe quelle partie** du projet (soutenance individuelle)
- [ ] Dates de remise et de présentation : communiquées en séance (à noter ici)

---

## Règles de l'énoncé à respecter en permanence

- Données réelles et publiques, source citée dans le README.
- `isFraud` sert **uniquement à évaluer** les résultats, jamais à les produire.
- Les résultats annoncés sont mesurés et reproductibles.
- Le chargement de l'entrepôt est incrémental : aucun doublon en relançant les jobs Talend.

## Décisions à prendre en groupe

- [ ] Répartition des tâches entre les membres
- [ ] Coupure temporelle entraînement / test du modèle (tâche 3)
- [ ] Seuils des règles de détection (tâche 4)
- [ ] Règles de passage d'un compte de normal à surveillé, puis bloqué (tâches 5 et 7)
