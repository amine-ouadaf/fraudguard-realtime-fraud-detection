-- j20_transactions : charge les transactions validées de stg_transaction dans l'entrepôt.
-- Chaque insertion ignore ce qui est déjà présent (clé tx_id) : relancer ne crée aucun doublon.

-- 1. Comptes jamais vus : version initiale « normal », valable depuis l'origine des temps.
INSERT INTO dim_account (account_id, risk_category, valid_from, valid_to, is_current, version_number)
SELECT a.account_id, 'normal', '1970-01-01 00:00:00', NULL, TRUE, 1
FROM (SELECT name_orig AS account_id FROM stg_transaction
      UNION SELECT name_dest FROM stg_transaction) AS a
WHERE NOT EXISTS (SELECT 1 FROM dim_account d WHERE d.account_id = a.account_id);

-- 2. Faits : chaque compte est rattaché à la version valable à l'heure simulée de la transaction.
INSERT INTO fact_transaction (
    tx_id, time_key, transaction_type_key, sender_account_sk, recipient_account_sk, amount,
    sender_balance_before, sender_balance_after, recipient_balance_before, recipient_balance_after,
    predicted_fraud, fraud_score, is_fraud, detected_at)
SELECT s.tx_id, s.step, t.transaction_type_key, sa.account_sk, ra.account_sk, s.amount,
       s.old_balance_orig, s.new_balance_orig, s.old_balance_dest, s.new_balance_dest,
       s.predicted_fraud = 1, ROUND(s.fraud_score, 6), s.is_fraud, NULL
FROM stg_transaction s
JOIN dim_time tm ON tm.time_key = s.step
JOIN dim_transaction_type t ON t.type_code = s.type_code
JOIN dim_account sa ON sa.account_id = s.name_orig
     AND tm.event_time >= sa.valid_from AND (sa.valid_to IS NULL OR tm.event_time < sa.valid_to)
JOIN dim_account ra ON ra.account_id = s.name_dest
     AND tm.event_time >= ra.valid_from AND (ra.valid_to IS NULL OR tm.event_time < ra.valid_to)
WHERE NOT EXISTS (SELECT 1 FROM fact_transaction f WHERE f.tx_id = s.tx_id);

-- 3. Règles déclenchées : « a|b » devient une ligne de passerelle par règle.
INSERT INTO bridge_transaction_rule (tx_id, rule_key)
SELECT s.tx_id, r.rule_key
FROM stg_transaction s,
     JSON_TABLE(CONCAT('["', REPLACE(s.rules, '|', '","'), '"]'), '$[*]'
                COLUMNS (rule_code VARCHAR(64) PATH '$')) AS j,
     dim_detection_rule r
WHERE r.rule_code = j.rule_code COLLATE utf8mb4_unicode_ci
  AND s.rules IS NOT NULL AND s.rules <> ''
  AND EXISTS (SELECT 1 FROM fact_transaction f WHERE f.tx_id = s.tx_id)
  AND NOT EXISTS (SELECT 1 FROM bridge_transaction_rule b
                  WHERE b.tx_id = s.tx_id AND b.rule_key = r.rule_key);

-- 4. Rejets SQL : ligne valide mais sans fait (aucune version de compte à cette heure).
INSERT INTO etl_reject (job_name, source_key, reason, payload)
SELECT 'j20_transactions', s.tx_id, 'aucune version de compte valable à event_time',
       CONCAT_WS(';', s.name_orig, s.name_dest, s.event_time_text)
FROM stg_transaction s
WHERE NOT EXISTS (SELECT 1 FROM fact_transaction f WHERE f.tx_id = s.tx_id);

-- 5. Journal.
INSERT INTO etl_run_log (job_name, started_at, ended_at, status, rows_read, rows_loaded, rows_rejected, message)
VALUES ('j20_transactions', @job_started, NOW(3), 'OK', ${rows_read},
        (SELECT COUNT(*) FROM fact_transaction) - @facts_before,
        (SELECT COUNT(*) FROM etl_reject WHERE job_name = 'j20_transactions' AND rejected_at >= @job_started),
        CONCAT('transactions exportées après tx_id = ', ${min_tx_id}));
