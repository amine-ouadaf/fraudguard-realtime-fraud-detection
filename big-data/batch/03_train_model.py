"""Train and evaluate the FraudGuard MLlib model on a temporal PaySim split.

Training period: steps 1-500. Test period: steps 501-743.
Only features available in the Kafka transaction payload are used. The labels
are used to fit and evaluate the model but are never included as features.

Run inside the Spark container:
    docker compose exec spark-master spark-submit /opt/fraudguard/big-data/batch/03_train_model.py
"""
import json
import os
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

PARQUET_PATH = "/fraudguard/parquet/transactions"
MODEL_PATH = "hdfs://namenode:9000/fraudguard/models/fraudguard-logistic-regression"
RESULTS_DIR = os.environ.get(
    "RESULTS_DIR", "/opt/fraudguard/big-data/results/model"
)
TRAIN_MAX_STEP = 500
TEST_MIN_STEP = 501
TEST_MAX_STEP = 743
PREDICTION_THRESHOLD = 0.5
EPS = 0.01

NUMERIC_FEATURES = [
    "log_amount",
    "log_sender_balance",
    "log_recipient_balance",
    "sender_depleted",
    "amount_equals_sender_balance",
    "sender_balance_was_zero",
    "recipient_balances_were_zero",
    "sender_balance_error",
    "recipient_balance_error",
    "hour_of_day",
]


def prepare_features(df):
    """Derive numeric features from fields present in the Kafka message."""
    amount = F.col("amount")
    old_sender = F.col("oldbalanceOrg")
    new_sender = F.col("newbalanceOrig")
    old_recipient = F.col("oldbalanceDest")
    new_recipient = F.col("newbalanceDest")

    return (
        df.withColumn("label", F.col("isFraud").cast("double"))
        .withColumn("log_amount", F.log1p(F.greatest(amount, F.lit(0.0))))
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
        .select("label", "type", *NUMERIC_FEATURES)
    )


def main() -> int:
    started = time.time()
    os.makedirs(RESULTS_DIR, exist_ok=True)
    spark = SparkSession.builder.appName("fraudguard-03-train-mllib").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    source = spark.read.parquet(PARQUET_PATH)
    train_raw = source.filter(F.col("step").between(1, TRAIN_MAX_STEP))
    test_raw = source.filter(F.col("step").between(TEST_MIN_STEP, TEST_MAX_STEP))

    counts = train_raw.groupBy("isFraud").count().collect()
    class_counts = {int(row["isFraud"]): int(row["count"]) for row in counts}
    positives = class_counts.get(1, 0)
    negatives = class_counts.get(0, 0)
    if positives == 0 or negatives == 0:
        raise RuntimeError(f"Training split must contain both classes: {class_counts}")

    # Inverse-frequency weighting gives each class equal total training weight.
    positive_weight = (positives + negatives) / (2.0 * positives)
    negative_weight = (positives + negatives) / (2.0 * negatives)
    train = (
        prepare_features(train_raw)
        .withColumn(
            "class_weight",
            F.when(F.col("label") == 1.0, F.lit(positive_weight)).otherwise(
                F.lit(negative_weight)
            ),
        )
    )
    test = prepare_features(test_raw).cache()

    type_indexer = StringIndexer(
        inputCol="type", outputCol="type_index", handleInvalid="keep"
    )
    type_encoder = OneHotEncoder(inputCol="type_index", outputCol="type_vector")
    assembler = VectorAssembler(
        inputCols=NUMERIC_FEATURES + ["type_vector"],
        outputCol="unscaled_features",
        handleInvalid="error",
    )
    scaler = StandardScaler(
        inputCol="unscaled_features", outputCol="features", withMean=False, withStd=True
    )
    classifier = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        weightCol="class_weight",
        maxIter=100,
        regParam=0.01,
        elasticNetParam=0.0,
    )
    pipeline = Pipeline(stages=[type_indexer, type_encoder, assembler, scaler, classifier])

    print(
        f"[model] train steps=1..{TRAIN_MAX_STEP}: {positives + negatives:,} rows "
        f"({positives:,} frauds, {negatives:,} normal); "
        f"positive weight={positive_weight:.2f}"
    )
    fitted = pipeline.fit(train)
    predictions = fitted.transform(test).withColumn(
        "prediction_at_threshold",
        F.when(
            F.element_at(vector_to_array("probability"), 2) >= PREDICTION_THRESHOLD, 1
        ).otherwise(0),
    )

    cells = {
        (int(row["label"]), int(row["prediction_at_threshold"])): int(row["count"])
        for row in predictions.groupBy("label", "prediction_at_threshold").count().collect()
    }
    tp = cells.get((1, 1), 0)
    fn = cells.get((1, 0), 0)
    fp = cells.get((0, 1), 0)
    tn = cells.get((0, 0), 0)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    accuracy = (tp + tn) / (tp + tn + fp + fn) if tp + tn + fp + fn else 0.0

    metrics = {
        "model": "weighted_logistic_regression",
        "feature_columns": NUMERIC_FEATURES + ["type"],
        "label_column": "isFraud (training/evaluation only; excluded from features)",
        "split": {
            "train_steps": [1, TRAIN_MAX_STEP],
            "test_steps": [TEST_MIN_STEP, TEST_MAX_STEP],
            "train_rows": positives + negatives,
            "train_frauds": positives,
            "train_normal": negatives,
            "test_rows": tp + fn + fp + tn,
            "test_frauds": tp + fn,
        },
        "class_weights": {"fraud": positive_weight, "normal": negative_weight},
        "threshold": PREDICTION_THRESHOLD,
        "confusion_matrix": {"true_positive": tp, "false_negative": fn,
                              "false_positive": fp, "true_negative": tn},
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "accuracy": accuracy,
        "warning": (
            "Inverse-frequency weighting changes probability calibration. "
            "The 0.5 threshold is a baseline and should be tuned using a validation period."
        ),
    }

    fitted.write().overwrite().save(MODEL_PATH)
    result_path = os.path.join(RESULTS_DIR, "metrics.json")
    with open(result_path, "w", encoding="utf-8") as result_file:
        json.dump(metrics, result_file, indent=2, ensure_ascii=False)
        result_file.write("\n")

    print(f"[model] saved={MODEL_PATH}")
    print(f"[model] metrics={result_path}")
    print(json.dumps(metrics, indent=2, ensure_ascii=False))
    print(f"[model] terminé en {time.time() - started:.0f} s")
    test.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
