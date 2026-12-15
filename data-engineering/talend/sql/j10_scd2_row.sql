-- j10_comptes_scd2 : applique UN changement de catégorie (SCD type 2), exécuté pour chaque
-- ligne de stg_account_change dans l'ordre de seq. Chaque instruction est sans effet si le
-- changement a déjà été appliqué : relancer le job ne crée aucune version en double.
SET @since = STR_TO_DATE('${since}', '%Y-%m-%dT%H:%i:%sZ');

-- 1. Compte inconnu : version initiale « normal », valable depuis l'origine des temps.
INSERT INTO dim_account (account_id, risk_category, valid_from, valid_to, is_current, version_number)
SELECT '${account_id}', 'normal', '1970-01-01 00:00:00', NULL, TRUE, 1 FROM DUAL
WHERE NOT EXISTS (SELECT 1 FROM dim_account WHERE account_id = '${account_id}');

-- 2. Deuxième changement dans la même heure simulée : la version courante prend la nouvelle
--    catégorie (la granularité de l'historique est l'heure simulée).
UPDATE dim_account SET risk_category = '${category}'
WHERE account_id = '${account_id}' AND is_current = TRUE
  AND valid_from = @since AND risk_category <> '${category}';

-- 3. Fermer la version courante si la catégorie change à une heure plus récente.
UPDATE dim_account SET valid_to = @since, is_current = FALSE
WHERE account_id = '${account_id}' AND is_current = TRUE
  AND valid_from < @since AND risk_category <> '${category}';

-- 4. Ouvrir la nouvelle version, seulement si l'étape 3 vient de fermer la précédente.
INSERT INTO dim_account (account_id, risk_category, valid_from, valid_to, is_current, version_number)
SELECT '${account_id}', '${category}', @since, NULL, TRUE, MAX(version_number) + 1
FROM dim_account WHERE account_id = '${account_id}'
HAVING SUM(is_current) = 0;
