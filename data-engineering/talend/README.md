# Alimentation de l'entrepôt avec Talend

Projet Talend Open Studio for Data Integration 8.0.1 : `FRAUDGUARD/`. Il contient quatre jobs.

| Job | Source | Cible | Rôle |
|---|---|---|---|
| `j00_reference` | (calculé) | `dim_time`, `dim_detection_rule` | 743 heures simulées et 5 règles de détection |
| `j10_comptes_scd2` | MongoDB `account_risk` | `dim_account` | historique SCD2 des catégories de risque |
| `j20_transactions` | archive HDFS (Parquet) | `fact_transaction`, `bridge_transaction_rule` | transactions scorées |
| `j99_master` | | | lance j00, puis j10, puis j20 |

Les requêtes SQL des composants `tMysqlRow` sont aussi dans `sql/`, pour la lecture et les tests.
Dans ces fichiers, `${...}` désigne une valeur fournie par le job.

## Pourquoi ces composants

La version gratuite de Talend 8.0.1 n'a ni composants MongoDB ni composants HDFS. Les deux sources
sont donc lues autrement :

- **MongoDB** : un `tJavaFlex` utilise le driver Java officiel (5.0.1), chargé par trois
  `tLibraryLoad` (`mongodb-driver-sync`, `mongodb-driver-core`, `bson`).
- **HDFS** : l'archive est en Parquet, un format que Talend ne lit pas sans composants Big Data.
  1. Un `tSystem` lance `big-data/batch/05_export_archive_csv.py` dans le conteneur Spark. Ce script
     écrit les transactions non encore chargées dans `/fraudguard/export/transactions_pending.csv`.
  2. Un `tFileFetch` télécharge ce fichier par l'API REST WebHDFS.

## Fonctionnement

**Incrémental**
- `j10` reprend après le plus grand `last_seen` déjà lu. Ce point de reprise est conservé dans
  `etl_watermark`.
- `j20` n'exporte que les `tx_id` supérieurs au plus grand `tx_id` de `fact_transaction`.
- Toutes les insertions sont protégées par `NOT EXISTS`, donc relancer un job ne crée aucun doublon.

**Rejets**
- Chaque `tMap` calcule un motif de rejet : compte mal formé, catégorie inconnue, date invalide,
  `step` hors de 1..743, type inconnu, montant ou solde non numérique, etc.
- Les lignes rejetées vont dans `etl_reject`, avec le job, la clé source, le motif et la ligne d'origine.
- Seules les lignes valides passent par les tables de transit `stg_*`. Elles sont ensuite insérées
  dans les tables de l'entrepôt.

**Journal**
- Chaque job écrit une ligne dans `etl_run_log` : début, fin, lignes lues, chargées et rejetées.
- En cas d'erreur, un `tLogCatcher` écrit une ligne `ERREUR` avec le message.

**SCD2**
- Chaque entrée de `category_history` (catégorie et date simulée `since`) ferme la version courante
  du compte et en ouvre une nouvelle.
- Deux changements dans la même heure simulée gardent la dernière catégorie.
- Une transaction est rattachée à la version du compte valable à son `event_time`.

## Préparation (une seule fois)

1. **Fichier hosts de Windows**, en administrateur. WebHDFS redirige le téléchargement vers le
   datanode, donc ce nom doit être résolu depuis Windows. Dans
   `C:\Windows\System32\drivers\etc\hosts`, ajouter :

   ```
   127.0.0.1 namenode datanode
   ```

2. **Tables ETL**. Les scripts de `data-engineering/sql/` ne s'exécutent qu'à la création du volume
   MySQL. Si le volume existait déjà, les appliquer à la main. Ils sont montés dans le conteneur et
   peuvent être relancés sans risque :

   ```powershell
   docker compose exec mysql sh -c 'for f in /docker-entrypoint-initdb.d/*.sql; do mysql --default-character-set=utf8mb4 -uroot -p$MYSQL_ROOT_PASSWORD fraudguard_dw < $f; done'
   ```

3. **Driver MongoDB pour Talend**. Talend cherche les jars dans son propre dépôt Maven :
   `<Talend>/configuration/.m2/repository/org/mongodb/<artefact>/5.0.1/`, avec les artefacts
   `mongodb-driver-sync`, `mongodb-driver-core` et `bson`.
   - Les jars viennent de Maven Central (ou de `~/.m2` s'ils y sont déjà).
   - À côté de chaque jar, mettre un `.pom` minimal (groupId, artifactId, version, packaging `jar`,
     sans dépendances). Le `.pom` officiel déclare des dépendances (netty…) que le Maven hors ligne
     de Talend ne peut pas résoudre, ce qui fait échouer `j99_master` au moment de construire `j10`.
   - Si Talend signale un module manquant, l'installer depuis le jar avec la fenêtre « Modules ».

4. **Import**. Dans Talend : `File > Import Items`, puis choisir le dossier
   `data-engineering/talend/FRAUDGUARD` et cocher les quatre jobs.

## Exécution

1. Démarrer la plateforme (`docker compose up -d`) et vérifier que les étapes 3 et 5 ont rempli MongoDB
   et l'archive HDFS.
2. Ouvrir `j99_master` et le lancer (onglet Run). Talend demande `mysql_password` : c'est
   `MYSQL_PASSWORD` du fichier `.env`.
3. Les autres paramètres sont dans le contexte `Default` de chaque job.

| Paramètre | Valeur par défaut |
|---|---|
| `mysql_host` / `mysql_port` | `localhost` / `3307` (à aligner sur `MYSQL_PORT` de `.env`) |
| `mysql_db` / `mysql_user` | `fraudguard_dw` / `fraudguard` |
| `mongo_uri` / `mongo_db` | `mongodb://localhost:27017` / `fraudguard` |
| `webhdfs_url` | `http://localhost:9870/webhdfs/v1` |
| `project_dir` | dossier du dépôt (où se trouve `docker-compose.yml`) |
| `tmp_dir` | `C:/Temp/fraudguard` (fichier CSV téléchargé) |

`j99_master` transmet son contexte aux trois jobs.

## Vérifications

```sql
SELECT * FROM etl_run_log ORDER BY run_id DESC;
SELECT job_name, reason, COUNT(*) FROM etl_reject GROUP BY job_name, reason;
-- Historique SCD2 d'un compte passé de « normal » à « bloqué »
SELECT account_id, version_number, risk_category, valid_from, valid_to, is_current
FROM dim_account
WHERE account_id IN (SELECT account_id FROM dim_account WHERE risk_category = 'bloqué')
ORDER BY account_id, version_number
LIMIT 20;
```

Une deuxième exécution de `j99_master` doit donner 0 ligne chargée dans le journal.
