-- Schéma décisionnel FraudGuard (MySQL 8.0).
-- Idempotent : peut être lancé à l'initialisation ou appliqué à une base existante.
USE fraudguard_dw;

CREATE TABLE IF NOT EXISTS dim_time (
    time_key       INT NOT NULL COMMENT 'Step PaySim, une unité représente une heure simulée',
    event_time     DATETIME NOT NULL COMMENT 'Début de l’heure simulée : SIM_START + (step - 1) heures',
    simulation_day INT NOT NULL,
    hour_of_day    TINYINT UNSIGNED NOT NULL,
    PRIMARY KEY (time_key),
    UNIQUE KEY uq_dim_time_event_time (event_time),
    CONSTRAINT chk_dim_time_hour CHECK (hour_of_day BETWEEN 0 AND 23)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS dim_transaction_type (
    transaction_type_key SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT,
    type_code            VARCHAR(32) NOT NULL,
    description          VARCHAR(255) NULL,
    PRIMARY KEY (transaction_type_key),
    UNIQUE KEY uq_dim_transaction_type_code (type_code)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS dim_account (
    account_sk     BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    account_id     VARCHAR(64) NOT NULL COMMENT 'Identifiant naturel PaySim nameOrig/nameDest',
    risk_category  ENUM('normal', 'surveillé', 'bloqué') NOT NULL DEFAULT 'normal',
    valid_from     DATETIME NOT NULL COMMENT 'Heure simulée (event_time) du changement, même axe que dim_time',
    valid_to       DATETIME NULL COMMENT 'Heure simulée de fin, exclue; NULL pour la version en cours',
    is_current     BOOLEAN NOT NULL DEFAULT TRUE,
    version_number INT UNSIGNED NOT NULL DEFAULT 1,
    current_account_id VARCHAR(64) GENERATED ALWAYS AS (CASE WHEN is_current THEN account_id ELSE NULL END) STORED,
    PRIMARY KEY (account_sk),
    UNIQUE KEY uq_dim_account_version (account_id, version_number),
    UNIQUE KEY uq_dim_account_one_current (current_account_id),
    KEY ix_dim_account_current (account_id, is_current),
    KEY ix_dim_account_validity (account_id, valid_from, valid_to),
    CONSTRAINT chk_dim_account_validity CHECK (valid_to IS NULL OR valid_to > valid_from),
    CONSTRAINT chk_dim_account_current CHECK ((is_current = TRUE AND valid_to IS NULL) OR (is_current = FALSE AND valid_to IS NOT NULL))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS dim_detection_rule (
    rule_key    SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT,
    rule_code   VARCHAR(64) NOT NULL,
    rule_name   VARCHAR(128) NOT NULL,
    description VARCHAR(500) NULL,
    is_active   BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (rule_key),
    UNIQUE KEY uq_dim_detection_rule_code (rule_code)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fact_transaction (
    tx_id                   BIGINT UNSIGNED NOT NULL COMMENT 'Identifiant naturel unique de l’événement',
    time_key                INT NOT NULL,
    transaction_type_key    SMALLINT UNSIGNED NOT NULL,
    sender_account_sk       BIGINT UNSIGNED NOT NULL,
    recipient_account_sk    BIGINT UNSIGNED NOT NULL,
    amount                  DECIMAL(20,2) NOT NULL,
    sender_balance_before   DECIMAL(20,2) NULL,
    sender_balance_after    DECIMAL(20,2) NULL,
    recipient_balance_before DECIMAL(20,2) NULL,
    recipient_balance_after DECIMAL(20,2) NULL,
    predicted_fraud         BOOLEAN NOT NULL DEFAULT FALSE,
    fraud_score             DECIMAL(9,6) NULL,
    is_fraud                BOOLEAN NULL COMMENT 'Vérité terrain PaySim; NULL si inconnue/non chargée',
    detected_at             DATETIME(3) NULL,
    PRIMARY KEY (tx_id),
    KEY ix_fact_time_type (time_key, transaction_type_key),
    KEY ix_fact_sender (sender_account_sk, time_key),
    KEY ix_fact_recipient (recipient_account_sk, time_key),
    KEY ix_fact_predicted_fraud (predicted_fraud, time_key),
    CONSTRAINT chk_fact_amount CHECK (amount >= 0),
    CONSTRAINT fk_fact_time FOREIGN KEY (time_key) REFERENCES dim_time (time_key),
    CONSTRAINT fk_fact_type FOREIGN KEY (transaction_type_key) REFERENCES dim_transaction_type (transaction_type_key),
    CONSTRAINT fk_fact_sender FOREIGN KEY (sender_account_sk) REFERENCES dim_account (account_sk),
    CONSTRAINT fk_fact_recipient FOREIGN KEY (recipient_account_sk) REFERENCES dim_account (account_sk)
) ENGINE=InnoDB;

-- Une transaction peut déclencher plusieurs règles : la passerelle évite de
-- répéter la ligne de fait et donc de modifier son grain.
CREATE TABLE IF NOT EXISTS bridge_transaction_rule (
    tx_id   BIGINT UNSIGNED NOT NULL,
    rule_key SMALLINT UNSIGNED NOT NULL,
    PRIMARY KEY (tx_id, rule_key),
    KEY ix_bridge_rule_tx (rule_key, tx_id),
    CONSTRAINT fk_bridge_transaction FOREIGN KEY (tx_id) REFERENCES fact_transaction (tx_id) ON DELETE CASCADE,
    CONSTRAINT fk_bridge_rule FOREIGN KEY (rule_key) REFERENCES dim_detection_rule (rule_key)
) ENGINE=InnoDB;

INSERT INTO dim_transaction_type (type_code, description) VALUES
    ('CASH_IN', 'Dépôt d’argent'),
    ('CASH_OUT', 'Retrait d’argent'),
    ('DEBIT', 'Paiement par débit'),
    ('PAYMENT', 'Paiement'),
    ('TRANSFER', 'Transfert')
ON DUPLICATE KEY UPDATE description = VALUES(description);
