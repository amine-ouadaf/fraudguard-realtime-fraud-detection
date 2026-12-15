-- j00_reference : dimensions de référence (temps et règles). Rejouable sans doublon.
SET @job_started = NOW(3);
SET @rows_before = (SELECT COUNT(*) FROM dim_time) + (SELECT COUNT(*) FROM dim_detection_rule);

-- Un step PaySim = une heure simulée ; le step 1 commence à SIM_START (2026-01-01 00:00 UTC),
-- la même origine que le producteur Kafka.
INSERT INTO dim_time (time_key, event_time, simulation_day, hour_of_day)
WITH RECURSIVE steps (step) AS (
    SELECT 1 UNION ALL SELECT step + 1 FROM steps WHERE step < 743
)
SELECT step,
       TIMESTAMP('2026-01-01 00:00:00') + INTERVAL (step - 1) HOUR,
       (step - 1) DIV 24 + 1,
       (step - 1) MOD 24
FROM steps
WHERE NOT EXISTS (SELECT 1 FROM dim_time d WHERE d.time_key = steps.step);

-- Codes écrits par le job de streaming 02_persist.py.
INSERT INTO dim_detection_rule (rule_code, rule_name, description)
SELECT r.rule_code, r.rule_name, r.description
FROM (
    SELECT 'sender_account_emptied' AS rule_code, 'Compte émetteur vidé' AS rule_name,
           'TRANSFER ou CASH_OUT dont le montant vide exactement le solde de l''émetteur' AS description
    UNION ALL SELECT 'maximum_simulated_amount', 'Montant au plafond',
           'Montant égal au plafond PaySim de 10 000 000'
    UNION ALL SELECT 'risky_hour', 'Heure risquée',
           'TRANSFER ou CASH_OUT entre 2 h et 6 h simulées'
    UNION ALL SELECT 'model_risk', 'Score du modèle',
           'Probabilité de fraude du modèle MLlib supérieure ou égale à 0,5'
    UNION ALL SELECT 'recipient_burst', 'Rafale vers un destinataire',
           'Au moins 5 TRANSFER ou CASH_OUT vers le même destinataire en une heure simulée'
) AS r
WHERE NOT EXISTS (SELECT 1 FROM dim_detection_rule d WHERE d.rule_code = r.rule_code);

INSERT INTO etl_run_log (job_name, started_at, ended_at, status, rows_read, rows_loaded, rows_rejected, message)
VALUES ('j00_reference', @job_started, NOW(3), 'OK', 748,
        (SELECT COUNT(*) FROM dim_time) + (SELECT COUNT(*) FROM dim_detection_rule) - @rows_before, 0,
        '743 steps et 5 règles attendus');
