"""Score Kafka transactions and emit streaming fraud-rule signals.

The direct rules are emitted as soon as their transaction is processed. A
separate event-time aggregation tracks recipient bursts in one-hour windows;
its state is bounded by a watermark. isFraud is deliberately absent from the
Kafka schema and from all detection logic.

Start the query before the producer:
    docker compose exec spark-master spark-submit /opt/fraudguard/big-data/streaming/01_detect.py
"""
import os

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
BURST_THRESHOLD = int(os.environ.get("BURST_THRESHOLD", "5"))
BURST_WINDOW = os.environ.get("BURST_WINDOW", "1 hour")
WATERMARK_DELAY = os.environ.get("WATERMARK_DELAY", "2 hours")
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


def add_model_features(df):
    """Build the same model inputs as batch/03_train_model.py."""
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
        .withColumn(
            "sender_balance_was_zero",
            F.when(old_sender <= EPS, 1.0).otherwise(0.0),
        )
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


def start_direct_rule_query(scored):
    risky = F.col("type").isin(*RISKY_TYPES)
    emptied = (
        risky
        & (F.abs(F.col("amount") - F.col("oldbalanceOrg")) <= EPS)
        & (F.col("newbalanceOrig") <= EPS)
    )
    amount_cap_hit = F.col("amount") >= AMOUNT_CAP
    night_transaction = (
        risky
        & (F.col("hour_of_day") >= 2.0)
        & (F.col("hour_of_day") < 6.0)
    )
    alerts = (
        scored.withColumn(
            "rules",
            F.filter(
                F.array(
                    F.when(emptied, F.lit("sender_account_emptied")),
                    F.when(amount_cap_hit, F.lit("maximum_simulated_amount")),
                    F.when(night_transaction, F.lit("risky_hour")),
                ),
                lambda rule: rule.isNotNull(),
            ),
        )
        .withColumn("fraud_score", F.element_at(vector_to_array("probability"), 2))
        .filter(F.size("rules") > 0)
        .select(
            "tx_id",
            "nameOrig",
            "nameDest",
            "type",
            "amount",
            "rules",
            "fraud_score",
            "event_time",
            "kafka_timestamp",
        )
    )
    return (
        alerts.writeStream.queryName("fraudguard-direct-rules")
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("numRows", "20")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/stream-direct-rules")
        .start()
    )


def start_recipient_burst_query(transactions):
    # Count risky payments by destination inside event-time windows. update mode
    # reports a signal as soon as the threshold is crossed; the watermark bounds
    # retained window state and allows old windows to be finalized.
    return (
        transactions.filter(F.col("type").isin(*RISKY_TYPES))
        .withWatermark("event_time_ts", WATERMARK_DELAY)
        .groupBy(
            F.window("event_time_ts", BURST_WINDOW).alias("event_window"),
            F.col("nameDest"),
        )
        .agg(F.count("*").alias("transaction_count"))
        .filter(F.col("transaction_count") >= BURST_THRESHOLD)
        .writeStream.queryName("fraudguard-recipient-bursts")
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("numRows", "20")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/stream-recipient-bursts")
        .start()
    )


def main() -> None:
    spark = (
        SparkSession.builder.appName("fraudguard-04-stream-detection")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    transactions = read_transactions(spark)
    model = PipelineModel.load(MODEL_PATH)
    scored = model.transform(add_model_features(transactions))

    print(
        f"[stream] topic={KAFKA_TOPIC} bootstrap={KAFKA_BOOTSTRAP} "
        f"startingOffsets={KAFKA_STARTING_OFFSETS} model={MODEL_PATH}"
    )
    print(
        f"[stream] règles directes: compte vidé, montant >= {AMOUNT_CAP:,.0f}, "
        "transaction risquée entre 02 h et 06 h"
    )
    print(
        f"[stream] rafale destinataire: >= {BURST_THRESHOLD} TRANSFER/CASH_OUT "
        f"par fenêtre de {BURST_WINDOW}, watermark={WATERMARK_DELAY}"
    )

    start_direct_rule_query(scored)
    start_recipient_burst_query(transactions)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
