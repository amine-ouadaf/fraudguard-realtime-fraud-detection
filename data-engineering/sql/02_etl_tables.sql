-- Tables techniques de l'alimentation Talend (MySQL 8.0).
-- Idempotent : exécuté au premier démarrage du conteneur ou appliqué à une base existante.
USE fraudguard_dw;

-- Journal : une ligne par exécution de job.
CREATE TABLE IF NOT EXISTS etl_run_log (
    run_id        BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    job_name      VARCHAR(64) NOT NULL,
    started_at    DATETIME(3) NOT NULL,
    ended_at      DATETIME(3) NOT NULL,
    status        ENUM('OK', 'ERREUR') NOT NULL,
    rows_read     INT UNSIGNED NOT NULL DEFAULT 0,
    rows_loaded   INT UNSIGNED NOT NULL DEFAULT 0,
    rows_rejected INT UNSIGNED NOT NULL DEFAULT 0,
    message       VARCHAR(1000) NULL,
    PRIMARY KEY (run_id),
    KEY ix_etl_run_log_job (job_name, started_at)
) ENGINE=InnoDB;

-- Rejets : lignes écartées avec leur motif et leur contenu brut.
CREATE TABLE IF NOT EXISTS etl_reject (
    reject_id   BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    job_name    VARCHAR(64) NOT NULL,
    source_key  VARCHAR(128) NULL COMMENT 'tx_id ou account_id de la ligne rejetée',
    reason      VARCHAR(255) NOT NULL,
    payload     VARCHAR(2000) NULL,
    rejected_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (reject_id),
    KEY ix_etl_reject_job (job_name, rejected_at)
) ENGINE=InnoDB;

-- Point de reprise des sources sans clé croissante dans l'entrepôt (MongoDB).
CREATE TABLE IF NOT EXISTS etl_watermark (
    source          VARCHAR(64) NOT NULL,
    watermark_value VARCHAR(64) NOT NULL,
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (source)
) ENGINE=InnoDB;

-- Zone de transit des changements de catégorie lus dans account_risk.category_history.
-- seq garde l'ordre de lecture : deux changements d'un compte dans la même heure simulée
-- sont appliqués dans l'ordre où le streaming les a écrits.
CREATE TABLE IF NOT EXISTS stg_account_change (
    seq           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    account_id    VARCHAR(64) NOT NULL,
    risk_category VARCHAR(16) NOT NULL,
    since_text    VARCHAR(32) NOT NULL COMMENT 'event_time simulé, format ISO 8601 UTC',
    last_seen     VARCHAR(40) NULL,
    PRIMARY KEY (seq)
) ENGINE=InnoDB;

-- Zone de transit des transactions scorées lues dans l'archive HDFS.
CREATE TABLE IF NOT EXISTS stg_transaction (
    tx_id            BIGINT UNSIGNED NOT NULL,
    step             INT NOT NULL,
    type_code        VARCHAR(32) NOT NULL,
    amount           DECIMAL(20,2) NOT NULL,
    name_orig        VARCHAR(64) NOT NULL,
    old_balance_orig DECIMAL(20,2) NULL,
    new_balance_orig DECIMAL(20,2) NULL,
    name_dest        VARCHAR(64) NOT NULL,
    old_balance_dest DECIMAL(20,2) NULL,
    new_balance_dest DECIMAL(20,2) NULL,
    event_time_text  VARCHAR(32) NOT NULL COMMENT 'event_time simulé, format ISO 8601 UTC',
    fraud_score      DOUBLE NULL,
    predicted_fraud  TINYINT NOT NULL DEFAULT 0,
    rules            VARCHAR(255) NULL COMMENT 'codes de règles séparés par |',
    is_fraud         TINYINT NULL,
    PRIMARY KEY (tx_id)
) ENGINE=InnoDB;
