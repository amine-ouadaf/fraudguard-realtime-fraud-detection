"""Run FraudGuard streaming detection and persist task 5 outputs.

This job applies the trained MLlib pipeline and the rules from 01_detect.py,
archives every scored transaction to HDFS in retry-safe micro-batch folders,
upserts alerts and account risk in MongoDB, and reports alert write latency.

Start the job before the Kafka producer:
    docker compose exec spark-master spark-submit /opt/fraudguard/big-data/streaming/02_persist.py
"""
import json
import os
import time
from datetime import datetime, timezone

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F, types as T

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "transactions")
KAFKA_STARTING_OFFSETS = os.environ.get("KAFKA_STARTING_OFFSETS", "latest")
MODEL_PATH = os.environ.get(
    "MODEL_PATH", "hdfs://namenode:9000/fraudguard/models/fraudguard-logistic-regression"
)
CHECKPOINT_ROOT = os.environ.get(
    "CHECKPOINT_ROOT", "hdfs://namenode:9000/fraudguard/checkpoints"
)
ARCHIVE_PATH = os.environ.get(
    "ARCHIVE_PATH", "hdfs://namenode:9000/fraudguard/archive/transactions"
)
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongodb:27017/fraudguard")
BURST_THRESHOLD = int(os.environ.get("BURST_THRESHOLD", "5"))
BURST_WINDOW = os.environ.get("BURST_WINDOW", "1 hour")
WATERMARK_DELAY = os.environ.get("WATERMARK_DELAY", "2 hours")
ALERT_SCORE_THRESHOLD = float(os.environ.get("ALERT_SCORE_THRESHOLD", "0.5"))
AMOUNT_CAP = 10_000_000.0
EPS = 0.01
RISKY_TYPES = ("TRANSFER", "CASH_OUT")

TRANSACTION_SCHEMA = T.StructType([
    T.StructField("tx_id", T.LongType()),
    T.StructField("step", T.IntegerType()),
    T.StructField("type", T.StringType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("nameOrig", T.StringType()),
    T.StructField("oldbalanceOrg", T.DoubleType()),
    T.StructField("newbalanceOrig", T.DoubleType()),
    T.StructField("nameDest", T.StringType()),
    T.StructField("oldbalanceDest", T.DoubleType()),
    T.StructField("newbalanceDest", T.DoubleType()),
    T.StructField("event_time", T.StringType()),
])


def read_transactions(spark):
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )
    decoded = kafka.select(
        F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("tx"),
        F.col("timestamp").alias("kafka_timestamp"),
    ).select("tx.*", "kafka_timestamp")
    return (
        decoded.withColumn("event_time_ts", F.to_timestamp("event_time"))
        .filter(F.col("tx_id").isNotNull() & F.col("event_time_ts").isNotNull())
    )


def add_model_features(df):
    """Keep feature definitions identical to batch/03_train_model.py."""
    amount = F.col("amount")
    old_sender = F.col("oldbalanceOrg")
    new_sender = F.col("newbalanceOrig")
    old_recipient = F.col("oldbalanceDest")
    new_recipient = F.col("newbalanceDest")
    return (
        df.withColumn("log_amount", F.log1p(F.greatest(amount, F.lit(0.0))))
        .withColumn("log_sender_balance", F.log1p(F.greatest(old_sender, F.lit(0.0))))
        .withColumn("log_recipient_balance", F.log1p(F.greatest(old_recipient, F.lit(0.0))))
        .withColumn(
            "sender_depleted",
            F.when((old_sender > EPS) & (new_sender <= EPS), 1.0).otherwise(0.0),
        )
        .withColumn(
            "amount_equals_sender_balance",
            F.when(F.abs(amount - old_sender) <= EPS, 1.0).otherwise(0.0),
        )
        .withColumn("sender_balance_was_zero", F.when(old_sender <= EPS, 1.0).otherwise(0.0))
        .withColumn(
            "recipient_balances_were_zero",
            F.when((old_recipient <= EPS) & (new_recipient <= EPS), 1.0).otherwise(0.0),
        )
        .withColumn(
            "sender_balance_error",
            F.abs(old_sender - amount - new_sender) / (old_sender + amount + F.lit(1.0)),
        )
        .withColumn(
            "recipient_balance_error",
            F.abs(old_recipient + amount - new_recipient)
            / (old_recipient + amount + F.lit(1.0)),
        )
        .withColumn("hour_of_day", F.pmod(F.col("step") - F.lit(1), F.lit(24)).cast("double"))
    )


def add_detection_fields(scored):
    risky = F.col("type").isin(*RISKY_TYPES)
    emptied = (
        risky
        & (F.abs(F.col("amount") - F.col("oldbalanceOrg")) <= EPS)
        & (F.col("newbalanceOrig") <= EPS)
    )
    night = risky & (F.col("hour_of_day") >= 2.0) & (F.col("hour_of_day") < 6.0)
    detected = scored.withColumn(
        "fraud_score", F.element_at(vector_to_array("probability"), 2)
    )
    return (
        detected.withColumn(
            "rules",
            F.filter(
                F.array(
                    F.when(emptied, F.lit("sender_account_emptied")),
                    F.when(F.col("amount") >= AMOUNT_CAP, F.lit("maximum_simulated_amount")),
                    F.when(night, F.lit("risky_hour")),
                    F.when(
                        F.col("fraud_score") >= ALERT_SCORE_THRESHOLD,
                        F.lit("model_risk"),
                    ),
                ),
                lambda rule: rule.isNotNull(),
            ),
        )
        .withColumn(
            "risk_category",
            F.when(
                F.array_contains("rules", "sender_account_emptied")
                & (F.col("fraud_score") >= 0.95),
                F.lit("bloqué"),
            ).when(F.size("rules") > 0, F.lit("surveillé")).otherwise(F.lit("normal")),
        )
        .withColumn("predicted_fraud", (F.col("fraud_score") >= ALERT_SCORE_THRESHOLD).cast("int"))
    )


def risk_update(UpdateOne, account_id, level, reason, now_iso, event_time):
    """Upsert risk state monotonically so later safe activity cannot downgrade it.

    Each category change is appended to category_history with the simulated
    event_time of the transaction that caused it: the warehouse builds the SCD2
    versions of dim_account on this same time axis as the facts.
    """
    if not account_id:
        return None
    changed = {"$ne": ["$category", "$_previous_category"]}
    pipeline = [
        {
            "$set": {
                "_previous_category": {"$ifNull": ["$category", "normal"]},
                "account_id": account_id,
                "risk_level": {"$max": [{"$ifNull": ["$risk_level", 0]}, int(level)]},
                "first_seen": {"$ifNull": ["$first_seen", now_iso]},
                "last_seen": now_iso,
                "reasons": {
                    "$setUnion": [
                        {"$ifNull": ["$reasons", []]},
                        {"$literal": [reason]},
                    ]
                },
            }
        },
        {
            "$set": {
                "category": {
                    "$switch": {
                        "branches": [
                            {"case": {"$gte": ["$risk_level", 2]}, "then": "bloqué"},
                            {"case": {"$gte": ["$risk_level", 1]}, "then": "surveillé"},
                        ],
                        "default": "normal",
                    }
                }
            }
        },
        {
            "$set": {
                "category_since": {
                    "$cond": [changed, {"$literal": event_time}, "$category_since"]
                },
                "category_history": {
                    "$cond": [
                        changed,
                        {
                            "$concatArrays": [
                                {"$ifNull": ["$category_history", []]},
                                [{"category": "$category", "since": {"$literal": event_time}}],
                            ]
                        },
                        "$category_history",
                    ]
                },
            }
        },
        {"$unset": "_previous_category"},
    ]
    return UpdateOne({"account_id": account_id}, pipeline, upsert=True)


def parse_kafka_time(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def write_alert_partition(json_rows):
    from pymongo import MongoClient, UpdateOne

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    db = client.get_default_database()
    alert_ops, risk_ops = [], []
    written, latency_sum, latency_max = 0, 0.0, 0.0

    def flush():
        if alert_ops:
            db.alerts.bulk_write(alert_ops, ordered=False)
            if risk_ops:
                bulk_write_retry(db.account_risk, risk_ops)
            alert_ops.clear()
            risk_ops.clear()

    try:
        for raw in json_rows:
            row = json.loads(raw)
            now = datetime.now(timezone.utc)
            now_iso = now.isoformat()
            kafka_value = row.get("kafka_timestamp")
            latency = None
            if kafka_value:
                latency = max(0.0, (now - parse_kafka_time(kafka_value)).total_seconds() * 1000)
                latency_sum += latency
                latency_max = max(latency_max, latency)

            tx_id = int(row["tx_id"])
            rules = row.get("rules") or []
            score = float(row.get("fraud_score") or 0.0)
            blocked = "sender_account_emptied" in rules and score >= 0.95
            category = "bloqué" if blocked else "surveillé"
            alert_doc = {
                "_id": f"tx:{tx_id}",
                "tx_id": tx_id,
                "account": row.get("nameOrig"),
                "nameOrig": row.get("nameOrig"),
                "nameDest": row.get("nameDest"),
                "type": row.get("type"),
                "amount": row.get("amount"),
                "rules": rules,
                "score": score,
                "predicted_fraud": int(row.get("predicted_fraud") or 0),
                "risk_category": category,
                "event_time": row.get("event_time"),
                "kafka_timestamp": kafka_value,
                "alert_written_at": now_iso,
                "detected_at": now_iso,
                "latency_ms": latency,
            }
            alert_values = {key: value for key, value in alert_doc.items() if key != "_id"}
            alert_ops.append(
                UpdateOne({"_id": alert_doc["_id"]}, {"$set": alert_values}, upsert=True)
            )
            event_time = row.get("event_time")
            sender_op = risk_update(
                UpdateOne, row.get("nameOrig"), 2 if blocked else 1, "|".join(rules), now_iso,
                event_time,
            )
            recipient_op = risk_update(
                UpdateOne, row.get("nameDest"), 1, "recipient_of_alert", now_iso, event_time
            )
            risk_ops.extend(op for op in (sender_op, recipient_op) if op is not None)
            written += 1
            if len(alert_ops) >= 500:
                flush()
        flush()
        yield written, latency_sum, latency_max
    finally:
        client.close()


def write_burst_partition(json_rows):
    from pymongo import MongoClient, UpdateOne

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    db = client.get_default_database()
    alert_ops, risk_ops = [], []
    written, latency_sum, latency_max = 0, 0.0, 0.0

    def flush():
        if alert_ops:
            db.alerts.bulk_write(alert_ops, ordered=False)
            if risk_ops:
                bulk_write_retry(db.account_risk, risk_ops)
            alert_ops.clear()
            risk_ops.clear()

    try:
        for raw in json_rows:
            row = json.loads(raw)
            now = datetime.now(timezone.utc)
            now_iso = now.isoformat()
            kafka_value = row.get("kafka_timestamp")
            latency = None
            if kafka_value:
                latency = max(0.0, (now - parse_kafka_time(kafka_value)).total_seconds() * 1000)
                latency_sum += latency
                latency_max = max(latency_max, latency)

            window = row["event_window"]
            start, end, destination = window["start"], window["end"], row["nameDest"]
            tx_ids = row.get("tx_ids") or []
            alert_id = f"burst:{start}:{destination}"
            alert_doc = {
                "_id": alert_id,
                "tx_id": int(tx_ids[0]) if tx_ids else None,
                "tx_ids": tx_ids,
                "account": destination,
                "nameDest": destination,
                "rules": ["recipient_burst"],
                "score": row.get("score"),
                "risk_category": "surveillé",
                "transaction_count": int(row["transaction_count"]),
                "window_start": start,
                "window_end": end,
                "kafka_timestamp": kafka_value,
                "alert_written_at": now_iso,
                "detected_at": now_iso,
                "latency_ms": latency,
            }
            alert_values = {key: value for key, value in alert_doc.items() if key != "_id"}
            alert_ops.append(UpdateOne({"_id": alert_id}, {"$set": alert_values}, upsert=True))
            risk_op = risk_update(
                UpdateOne, destination, 1, "recipient_burst", now_iso, row.get("event_time")
            )
            if risk_op is not None:
                risk_ops.append(risk_op)
            written += 1
            if len(alert_ops) >= 500:
                flush()
        flush()
        yield written, latency_sum, latency_max
    finally:
        client.close()


def summarize_partitions(partition_results):
    values = list(partition_results)
    count = sum(value[0] for value in values)
    total_ms = sum(value[1] for value in values)
    max_ms = max((value[2] for value in values), default=0.0)
    return count, total_ms, max_ms


def bulk_write_retry(collection, operations):
    """Retry idempotent risk upserts if concurrent partitions race on first insert."""
    from pymongo.errors import BulkWriteError

    for attempt in range(4):
        try:
            collection.bulk_write(operations, ordered=False)
            return
        except BulkWriteError as exc:
            errors = exc.details.get("writeErrors", []) if exc.details else []
            if not errors or any(error.get("code") != 11000 for error in errors) or attempt == 3:
                raise
            time.sleep(0.05 * (attempt + 1))


def ensure_mongo_indexes():
    from pymongo import MongoClient

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    client.admin.command("ping")
    db = client.get_default_database()
    db.alerts.create_index("tx_id", sparse=True)
    db.alerts.create_index("alert_written_at")
    db.alerts.create_index("rules")
    db.account_risk.create_index("account_id", unique=True)
    db.account_risk.create_index("category")
    client.close()


def hdfs_path_exists(spark, path_text):
    path = spark._jvm.org.apache.hadoop.fs.Path(path_text)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return fs.exists(path)


def persist_transaction_batch(batch, batch_id, spark):
    from pyspark import StorageLevel

    batch.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        row_count = batch.count()
        if row_count == 0:
            return

        archive_columns = [
            "tx_id", "step", "type", "amount", "nameOrig", "oldbalanceOrg",
            "newbalanceOrig", "nameDest", "oldbalanceDest", "newbalanceDest",
            "event_time", "event_time_ts", "kafka_timestamp", "fraud_score",
            "predicted_fraud", "rules", "risk_category",
        ]
        archive_path = f"{ARCHIVE_PATH}/batch_id={int(batch_id):020d}"
        # Spark écrit _SUCCESS en dernier : un dossier sans ce marqueur vient d'une écriture
        # interrompue et doit être réécrit, sinon le lot manquerait dans l'archive.
        if not hdfs_path_exists(spark, f"{archive_path}/_SUCCESS"):
            batch.select(*archive_columns).write.mode("overwrite").parquet(archive_path)

        alerts = batch.filter(F.size("rules") > 0).select(
            "tx_id", "nameOrig", "nameDest", "type", "amount", "rules",
            "fraud_score", "predicted_fraud", "event_time", "kafka_timestamp",
        )
        results = alerts.toJSON().mapPartitions(write_alert_partition).collect()
        alert_count, latency_sum, latency_max = summarize_partitions(results)
        average_latency = latency_sum / alert_count if alert_count else 0.0
        print(
            f"[persist] batch={batch_id} archived_transactions={row_count} "
            f"mongo_alerts_upserted={alert_count} latency_avg_ms={average_latency:.1f} "
            f"latency_max_ms={latency_max:.1f}"
        )
    finally:
        batch.unpersist()


def persist_burst_batch(batch, batch_id):
    selected = batch.select(
        "event_window", "nameDest", "transaction_count", "tx_ids", "kafka_timestamp", "score",
        "event_time",
    )
    results = selected.toJSON().mapPartitions(write_burst_partition).collect()
    burst_count, latency_sum, latency_max = summarize_partitions(results)
    average_latency = latency_sum / burst_count if burst_count else 0.0
    print(
        f"[persist] burst_batch={batch_id} mongo_burst_alerts_upserted={burst_count} "
        f"latency_avg_ms={average_latency:.1f} latency_max_ms={latency_max:.1f}"
    )


def start_transaction_sink(detected, spark):
    return (
        detected.writeStream.queryName("fraudguard-persist-transactions")
        .outputMode("append")
        .foreachBatch(lambda batch, batch_id: persist_transaction_batch(batch, batch_id, spark))
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/stream-persistence-v1")
        .start()
    )


def start_burst_sink(detected):
    return (
        detected.filter(F.col("type").isin(*RISKY_TYPES))
        .withWatermark("event_time_ts", WATERMARK_DELAY)
        .groupBy(
            F.window("event_time_ts", BURST_WINDOW).alias("event_window"),
            F.col("nameDest"),
        )
        .agg(
            F.count("*").alias("transaction_count"),
            F.collect_set("tx_id").alias("tx_ids"),
            F.max("kafka_timestamp").alias("kafka_timestamp"),
            F.max("fraud_score").alias("score"),
            # Heure simulée de la dernière transaction : moment où la rafale est constatée.
            F.max("event_time").alias("event_time"),
        )
        .filter(F.col("transaction_count") >= BURST_THRESHOLD)
        .writeStream.queryName("fraudguard-persist-recipient-bursts")
        .outputMode("update")
        .foreachBatch(persist_burst_batch)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/stream-bursts-persistence-v1")
        .start()
    )


def main():
    spark = (
        SparkSession.builder.appName("fraudguard-05-stream-persistence")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    ensure_mongo_indexes()

    transactions = read_transactions(spark)
    model = PipelineModel.load(MODEL_PATH)
    detected = add_detection_fields(model.transform(add_model_features(transactions)))
    print(
        f"[persist] topic={KAFKA_TOPIC} bootstrap={KAFKA_BOOTSTRAP} "
        f"startingOffsets={KAFKA_STARTING_OFFSETS} model={MODEL_PATH} "
        f"archive={ARCHIVE_PATH} mongo={MONGO_URI}"
    )
    print(
        f"[persist] model alert threshold={ALERT_SCORE_THRESHOLD}; account risk: "
        "normal is implicit when no account_risk document exists, surveillé on a signal, "
        "bloqué on an emptied sender with score >= 0.95"
    )
    print(
        f"[persist] recipient bursts >= {BURST_THRESHOLD} in {BURST_WINDOW}; "
        f"watermark={WATERMARK_DELAY}"
    )

    start_transaction_sink(detected, spark)
    start_burst_sink(detected)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
