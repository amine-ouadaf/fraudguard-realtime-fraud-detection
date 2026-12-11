"""Étape 1a : conversion du CSV PaySim brut (HDFS) en Parquet.

- Lecture avec un schéma explicite (pas d'inférence) et arrêt à la première ligne invalide.
- Ajout de tx_id = numéro de la transaction dans le fichier (1 à 6 362 620). PaySim n'a pas
  d'identifiant ; celui-ci est stable d'une exécution à l'autre et sera réutilisé par le
  producteur Kafka et comme clé naturelle de la table de faits (chargement incrémental).
- Écriture en Parquet partitionné par type de transaction.

Lancement :
    docker compose exec spark-master spark-submit /opt/fraudguard/big-data/batch/01_csv_to_parquet.py
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F, types as T

RAW_PATH = "/fraudguard/raw/PS_20174392719_1491204439457_log.csv"
PARQUET_PATH = "/fraudguard/parquet/transactions"
EXPECTED_ROWS = 6_362_620  # nombre de transactions annoncé pour PaySim

SCHEMA = T.StructType([
    T.StructField("step", T.IntegerType(), False),          # heure de simulation (1 à 744)
    T.StructField("type", T.StringType(), False),           # PAYMENT, TRANSFER, CASH_OUT, CASH_IN, DEBIT
    T.StructField("amount", T.DoubleType(), False),
    T.StructField("nameOrig", T.StringType(), False),       # compte émetteur
    T.StructField("oldbalanceOrg", T.DoubleType(), False),
    T.StructField("newbalanceOrig", T.DoubleType(), False),
    T.StructField("nameDest", T.StringType(), False),       # compte destinataire
    T.StructField("oldbalanceDest", T.DoubleType(), False),
    T.StructField("newbalanceDest", T.DoubleType(), False),
    T.StructField("isFraud", T.IntegerType(), False),       # vérité terrain : évaluation uniquement
    T.StructField("isFlaggedFraud", T.IntegerType(), False),
])


def main() -> int:
    start = time.time()
    spark = SparkSession.builder.appName("fraudguard-01-csv-to-parquet").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.read.csv(RAW_PATH, header=True, schema=SCHEMA, mode="FAILFAST")

    # zipWithIndex numérote les lignes dans l'ordre du fichier (partition par partition).
    with_id = raw.rdd.zipWithIndex().map(lambda pair: (pair[1] + 1, *pair[0]))
    schema_with_id = T.StructType([T.StructField("tx_id", T.LongType(), False)] + SCHEMA.fields)
    df = spark.createDataFrame(with_id, schema_with_id)

    (df.write
       .mode("overwrite")
       .partitionBy("type")
       .option("compression", "snappy")
       .parquet(PARQUET_PATH))

    # Contrôles sur ce qui a été réellement écrit
    written = spark.read.parquet(PARQUET_PATH)
    checks = written.agg(
        F.count("*").alias("rows"),
        F.countDistinct("tx_id").alias("distinct_ids"),
        F.min("tx_id").alias("min_id"),
        F.max("tx_id").alias("max_id"),
        F.min("step").alias("min_step"),
        F.max("step").alias("max_step"),
    ).first()

    print(f"[parquet] {PARQUET_PATH}")
    print(f"[parquet] lignes={checks.rows:,} ids distincts={checks.distinct_ids:,} "
          f"tx_id {checks.min_id}..{checks.max_id} step {checks.min_step}..{checks.max_step}")
    written.groupBy("type").count().orderBy("type").show()

    ok = (checks.rows == EXPECTED_ROWS
          and checks.distinct_ids == EXPECTED_ROWS
          and checks.min_id == 1
          and checks.max_id == EXPECTED_ROWS)
    print(f"[parquet] contrôle {'OK' if ok else 'ÉCHEC'} "
          f"(attendu {EXPECTED_ROWS:,} lignes) en {time.time() - start:.0f} s")
    spark.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
