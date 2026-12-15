# Dictionnaire de données — entrepôt FraudGuard

Base cible : `fraudguard_dw` (MySQL 8.0). Le schéma est défini dans
[`../sql/01_warehouse_schema.sql`](../sql/01_warehouse_schema.sql).

## `fact_transaction`

Grain : exactement une ligne par transaction, identifiée par `tx_id`. Les montants et soldes sont des mesures additives (sous réserve du sens métier); les clés étrangères pointent vers les dimensions.

| Colonne | Type | Signification |
|---|---|---|
| `tx_id` | BIGINT UNSIGNED | Identifiant naturel unique de l’événement; clé primaire et idempotence d’ingestion. |
| `time_key` | INT | Step PaySim de la transaction, clé de `dim_time`. |
| `transaction_type_key` | SMALLINT UNSIGNED | Type de transaction, clé de `dim_transaction_type`. |
| `sender_account_sk` | BIGINT UNSIGNED | Version SCD2 du compte émetteur, clé de `dim_account`. |
| `recipient_account_sk` | BIGINT UNSIGNED | Version SCD2 du compte destinataire, clé de `dim_account`. |
| `amount` | DECIMAL(20,2) | Montant transféré. |
| `sender_balance_before` | DECIMAL(20,2) NULL | Solde émetteur avant l’opération. |
| `sender_balance_after` | DECIMAL(20,2) NULL | Solde émetteur après l’opération. |
| `recipient_balance_before` | DECIMAL(20,2) NULL | Solde destinataire avant l’opération. |
| `recipient_balance_after` | DECIMAL(20,2) NULL | Solde destinataire après l’opération. |
| `predicted_fraud` | BOOLEAN | Résultat binaire du détecteur; vaut faux par défaut. |
| `fraud_score` | DECIMAL(9,6) NULL | Score de fraude produit par le modèle, si disponible. |
| `is_fraud` | BOOLEAN NULL | Vérité terrain PaySim; NULL si la valeur n’a pas été chargée ou n’est pas connue. |
| `detected_at` | DATETIME(3) NULL | Date et heure réelles de détection/enregistrement, si disponibles. |

## `dim_account` (SCD type 2)

Une nouvelle ligne est créée à chaque changement de catégorie de risque. Les faits gardent la clé substitut de la version en vigueur au moment de l’événement. La même dimension est utilisée dans deux rôles : émetteur et destinataire.

Les dates de validité sont en **temps simulé**, sur le même axe que les faits : `dim_time.event_time`. Elles proviennent de `account_risk.category_history` dans MongoDB, où le job de streaming note la catégorie et l’`event_time` de la transaction qui a provoqué chaque changement. Un fait de step `s` référence la version telle que `valid_from <= dim_time.event_time < valid_to` (ou `valid_to` NULL). La granularité est l’heure simulée : si un compte change deux fois dans la même heure, seule la dernière catégorie de l’heure donne une version.

| Colonne | Type | Signification |
|---|---|---|
| `account_sk` | BIGINT UNSIGNED | Clé substitut de version (clé primaire). |
| `account_id` | VARCHAR(64) | Identifiant naturel du compte PaySim. |
| `risk_category` | ENUM normal/surveillé/bloqué | Catégorie de risque pendant la période de validité. |
| `valid_from` | DATETIME | Heure simulée de début, incluse, de cette version. |
| `valid_to` | DATETIME NULL | Heure simulée de fin, exclue; NULL signifie que cette version est courante. |
| `is_current` | BOOLEAN | Indique la version courante du compte. |
| `version_number` | INT UNSIGNED | Numéro croissant de version par compte. |
| `current_account_id` | VARCHAR(64), générée | Copie `account_id` pour la version courante, NULL sinon; index unique pour garantir au plus une version courante par compte. |

## `dim_time`

Une ligne représente un step PaySim (une heure simulée). Le jour simulé commence à 1 et l’heure va de 0 à 23.

| Colonne | Type | Signification |
|---|---|---|
| `time_key` | INT | Step PaySim; clé primaire et clé référencée par les faits. |
| `event_time` | DATETIME | Début de l’heure simulée, `SIM_START + (step - 1)` heures, comme dans le flux Kafka; sert à choisir la version SCD2 du compte. |
| `simulation_day` | INT | Jour simulé calculé depuis le step. |
| `hour_of_day` | TINYINT UNSIGNED | Heure simulée dans la journée, de 0 à 23. |

## `dim_transaction_type`

| Colonne | Type | Signification |
|---|---|---|
| `transaction_type_key` | SMALLINT UNSIGNED | Clé substitut du type. |
| `type_code` | VARCHAR(32) | Code PaySim (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `description` | VARCHAR(255) NULL | Libellé lisible du type. |

## `dim_detection_rule`

| Colonne | Type | Signification |
|---|---|---|
| `rule_key` | SMALLINT UNSIGNED | Clé substitut de la règle. |
| `rule_code` | VARCHAR(64) | Code stable utilisé par le moteur de détection. |
| `rule_name` | VARCHAR(128) | Nom lisible de la règle. |
| `description` | VARCHAR(500) NULL | Explication de la règle. |
| `is_active` | BOOLEAN | Indique si la règle est actuellement utilisée. |

## `bridge_transaction_rule`

Table de liaison plusieurs-à-plusieurs entre les faits et les règles déclenchées. Une transaction peut n’avoir aucune règle, une seule ou plusieurs.

| Colonne | Type | Signification |
|---|---|---|
| `tx_id` | BIGINT UNSIGNED | Transaction concernée; référence `fact_transaction`. |
| `rule_key` | SMALLINT UNSIGNED | Règle déclenchée; référence `dim_detection_rule`. |

## Tables techniques de l’alimentation Talend

Créées par `data-engineering/sql/02_etl_tables.sql`. Elles ne servent pas à l’analyse.

| Table | Rôle |
|---|---|
| `etl_run_log` | Journal : une ligne par exécution de job, avec `job_name`, `started_at`, `ended_at`, `status` (`OK` ou `ERREUR`), `rows_read`, `rows_loaded`, `rows_rejected` et `message`. |
| `etl_reject` | Lignes écartées : job, clé source (`tx_id` ou `account_id`), motif (`reason`), contenu brut (`payload`) et date. |
| `etl_watermark` | Point de reprise d’une source : pour `mongo.account_risk`, le plus grand `last_seen` déjà lu. |
| `stg_account_change` | Transit : un changement de catégorie lu dans `account_risk.category_history`, dans l’ordre de lecture (`seq`). |
| `stg_transaction` | Transit : une transaction scorée lue dans l’archive HDFS, déjà validée et typée. |

Les tables `stg_*` sont vidées au début de chaque exécution du job qui les remplit.
