"""Export the scored transactions archive to one CSV file that Talend reads over WebHDFS.

Talend Open Studio for Data Integration has no Parquet reader, so this job turns the
archive written by streaming/02_persist.py into a single delimited file in HDFS. Only
transactions with tx_id greater than --min-tx-id are exported: Talend passes the
largest tx_id already loaded in the warehouse, which makes each run incremental.

isFraud is joined from the PaySim Parquet copy for evaluation in the warehouse only.

Called by the Talend job j20_transactions:
    docker compose exec -T spark-master spark-submit \
        /opt/fraudguard/big-data/batch/05_export_archive_csv.py --min-tx-id 6062000
"""
import argparse

from pyspark.sql import SparkSession, functions as F

ARCHIVE_PATH = "hdfs://namenode:9000/fraudguard/archive/transactions"
PARQUET_PATH = "hdfs://namenode:9000/fraudguard/parquet/transactions"
EXPORT_PATH = "/fraudguard/export/transactions_pending.csv"
COLUMNS = [
    "tx_id", "step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
    "nameDest", "oldbalanceDest", "newbalanceDest", "event_time", "fraud_score",
    "predicted_fraud", "rules", "is_fraud",
]


def hadoop_fs(spark):
    jvm = spark._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    return jvm, jvm.org.apache.hadoop.fs.FileSystem.get(
        jvm.java.net.URI("hdfs://namenode:9000"), conf
    )


def write_single_csv(spark, frame):
    """Write one CSV file with a fixed name; an empty export still has its header."""
    jvm, fs = hadoop_fs(spark)
    target = jvm.org.apache.hadoop.fs.Path(EXPORT_PATH)
    staging = jvm.org.apache.hadoop.fs.Path(EXPORT_PATH + ".tmp")
    fs.delete(staging, True)
    fs.delete(target, True)
    if frame.rdd.isEmpty():
        out = fs.create(target, True)
        out.write(bytearray(";".join(COLUMNS) + "\n", "utf-8"))
        out.close()
        return
    (frame.coalesce(1).write.mode("overwrite")
     .option("header", "true").option("sep", ";").option("quote", "")
     .option("emptyValue", "").option("nullValue", "")
     .csv(EXPORT_PATH + ".tmp"))
    part = [s.getPath() for s in fs.listStatus(staging) if s.getPath().getName().startswith("part-")]
    fs.rename(part[0], target)
    fs.delete(staging, True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--min-tx-id", type=int, default=0)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("fraudguard-07-export-archive-csv")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    archive = (
        spark.read.parquet(ARCHIVE_PATH)
        .filter(F.col("tx_id") > args.min_tx_id)
        # Rejouer le producteur peut archiver deux fois le même tx_id : un seul est exporté.
        .dropDuplicates(["tx_id"])
    )
    labels = spark.read.parquet(PARQUET_PATH).select("tx_id", F.col("isFraud").alias("is_fraud"))
    money = "decimal(20,2)"
    export = (
        archive.join(labels, "tx_id", "left")
        .select(
            "tx_id", "step", "type",
            F.col("amount").cast(money).alias("amount"), "nameOrig",
            F.col("oldbalanceOrg").cast(money).alias("oldbalanceOrg"),
            F.col("newbalanceOrig").cast(money).alias("newbalanceOrig"), "nameDest",
            F.col("oldbalanceDest").cast(money).alias("oldbalanceDest"),
            F.col("newbalanceDest").cast(money).alias("newbalanceDest"),
            "event_time",
            F.col("fraud_score").cast("decimal(9,6)").alias("fraud_score"),
            "predicted_fraud",
            F.concat_ws("|", "rules").alias("rules"),
            "is_fraud",
        )
        .orderBy("tx_id")
    )
    write_single_csv(spark, export)
    count = spark.read.option("header", "true").option("sep", ";").csv(
        "hdfs://namenode:9000" + EXPORT_PATH
    ).count()
    print(f"[export] min_tx_id={args.min_tx_id} rows={count} file=hdfs://namenode:9000{EXPORT_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
