-- j10_comptes_scd2, fin : avance le point de reprise MongoDB et écrit le journal.
-- Le point de reprise n'avance qu'après l'application de tous les changements : si le job
-- échoue avant, la prochaine exécution relit les mêmes documents.
INSERT INTO etl_watermark (source, watermark_value) VALUES ('mongo.account_risk', '${watermark}')
ON DUPLICATE KEY UPDATE watermark_value = '${watermark}';

INSERT INTO etl_run_log (job_name, started_at, ended_at, status, rows_read, rows_loaded, rows_rejected, message)
VALUES ('j10_comptes_scd2', @job_started, NOW(3), 'OK', ${rows_read},
        (SELECT COUNT(*) FROM dim_account) - @versions_before,
        (SELECT COUNT(*) FROM etl_reject WHERE job_name = 'j10_comptes_scd2' AND rejected_at >= @job_started),
        CONCAT('documents MongoDB lus : ', ${documents_read}, ' ; reprise après last_seen = ${watermark}'));
