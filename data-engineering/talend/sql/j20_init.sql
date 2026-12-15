-- j20_transactions, début : mémorise l'état avant chargement et vide la zone de transit.
SET @job_started = NOW(3);
SET @facts_before = (SELECT COUNT(*) FROM fact_transaction);
DELETE FROM stg_transaction;
