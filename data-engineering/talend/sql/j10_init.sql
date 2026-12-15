-- j10_comptes_scd2, début : mémorise l'état avant chargement et vide la zone de transit.
SET @job_started = NOW(3);
SET @versions_before = (SELECT COUNT(*) FROM dim_account);
DELETE FROM stg_account_change;
