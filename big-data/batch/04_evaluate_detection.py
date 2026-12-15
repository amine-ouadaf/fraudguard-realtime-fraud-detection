"""Compare rules, the saved MLlib model, and their union on the temporal test set.

Labels are read only for the final confusion matrices. Neither the rule flags
nor the model inputs depend on isFraud or isFlaggedFraud.

Run in Docker:
    docker compose exec spark-master spark-submit /opt/fraudguard/big-data/batch/04_evaluate_detection.py
"""
import json
import os
import time

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

PARQUET_PATH = "/fraudguard/parquet/transactions"
MODEL_PATH = "hdfs://namenode:9000/fraudguard/models/fraudguard-logistic-regression"
RESULTS_DIR = os.environ.get(
    "RESULTS_DIR", "/opt/fraudguard/big-data/results/evaluation"
)
TEST_MIN_STEP = 501
TEST_MAX_STEP = 743
MODEL_THRESHOLD = 0.5
BURST_THRESHOLD = 5
AMOUNT_CAP = 10_000_000.0
EPS = 0.01
RISKY_TYPES = ("TRANSFER", "CASH_OUT")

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


def model_features(df):
    """Keep the exact feature definitions used by 03_train_model.py and streaming."""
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
        .select("tx_id", "label", "type", *NUMERIC_FEATURES)
    )


def confusion_metrics(df, prediction_col):
    cells = {
        (int(row["label"]), int(row[prediction_col])): int(row["count"])
        for row in df.groupBy("label", prediction_col).count().collect()
    }
    tp = cells.get((1, 1), 0)
    fn = cells.get((1, 0), 0)
    fp = cells.get((0, 1), 0)
    tn = cells.get((0, 0), 0)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    total = tp + fn + fp + tn
    return {
        "confusion_matrix": {
            "true_positive": tp,
            "false_negative": fn,
            "false_positive": fp,
            "true_negative": tn,
        },
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "accuracy": (tp + tn) / total if total else 0.0,
    }


def markdown_report(metrics):
    lines = [
        "# Évaluation des approches de détection",
        "",
        "Période testée : steps 501 à 743. `isFraud` est utilisé uniquement pour les métriques.",
        "Les règles ne consultent ni `isFraud` ni `isFlaggedFraud`.",
        "",
        f"Transactions : {metrics['test_rows']:,} · Fraudes : {metrics['test_frauds']:,}",
        "",
        "Règles : compte vidé, plafond 10 000 000, heures simulées 2–5 et au moins cinq",
        "`TRANSFER`/`CASH_OUT` vers le même destinataire dans la même heure.",
        f"Modèle : régression logistique pondérée, score seuil {MODEL_THRESHOLD:.2f}.",
        "Combinaison : alerte si la règle OU le modèle prédit une fraude.",
        "",
    ]
    labels = {
        "rules_only": "Règles seules",
        "model_only": "Modèle seul",
        "rules_plus_model": "Règles + modèle",
    }
    for key, title in labels.items():
        result = metrics["approaches"][key]
        cm = result["confusion_matrix"]
        lines.extend([
            f"## {title}",
            "",
            "| Mesure | Résultat |",
            "|---|---:|",
            f"| Précision | {result['precision'] * 100:.2f} % |",
            f"| Rappel | {result['recall'] * 100:.2f} % |",
            f"| F1 | {result['f1'] * 100:.2f} % |",
            f"| Exactitude | {result['accuracy'] * 100:.4f} % |",
            "",
            "| Matrice de confusion | Prédit fraude | Prédit normal |",
            "|---|---:|---:|",
            f"| Fraude réelle | {cm['true_positive']:,} | {cm['false_negative']:,} |",
            f"| Transaction normale | {cm['false_positive']:,} | {cm['true_negative']:,} |",
            "",
        ])
    lines.extend([
        "## Limite d'interprétation",
        "",
        "PaySim est synthétique. Le signal de compte vidé est presque propre aux fraudes dans ce jeu;",
        "les résultats ne garantissent pas la même performance sur des transactions réelles.",
        "",
    ])
    return "\n".join(lines)


def main():
    started = time.time()
    os.makedirs(RESULTS_DIR, exist_ok=True)
    spark = (
        SparkSession.builder.appName("fraudguard-06-evaluate-detection")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    source = spark.read.parquet(PARQUET_PATH)
    test_raw = (
        source.filter(F.col("step").between(TEST_MIN_STEP, TEST_MAX_STEP))
        .select(
            "tx_id", "step", "type", "amount", "nameOrig", "oldbalanceOrg",
            "newbalanceOrig", "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud",
        )
        .cache()
    )
    test_rows = test_raw.count()
    test_frauds = test_raw.filter(F.col("isFraud") == 1).count()

    risky = F.col("type").isin(*RISKY_TYPES)
    burst_keys = (
        test_raw.filter(risky)
        .groupBy("nameDest", "step")
        .count()
        .filter(F.col("count") >= BURST_THRESHOLD)
        .select("nameDest", "step")
        .withColumn("recipient_burst", F.lit(1))
    )
    rule_rows = (
        test_raw.join(burst_keys, ["nameDest", "step"], "left")
        .withColumn("recipient_burst", F.coalesce(F.col("recipient_burst"), F.lit(0)))
        .withColumn(
            "rules_prediction",
            F.when(
                (
                    risky
                    & (F.abs(F.col("amount") - F.col("oldbalanceOrg")) <= EPS)
                    & (F.col("newbalanceOrig") <= EPS)
                )
                | (F.col("amount") >= AMOUNT_CAP)
                | (
                    risky
                    & (F.pmod(F.col("step") - F.lit(1), F.lit(24)) >= 2)
                    & (F.pmod(F.col("step") - F.lit(1), F.lit(24)) < 6)
                )
                | (F.col("recipient_burst") == 1),
                1,
            ).otherwise(0),
        )
        .select("tx_id", F.col("isFraud").cast("int").alias("label"), "rules_prediction")
    )

    model = PipelineModel.load(MODEL_PATH)
    model_rows = (
        model.transform(model_features(test_raw))
        .withColumn(
            "model_prediction",
            F.when(
                F.element_at(vector_to_array("probability"), 2) >= MODEL_THRESHOLD, 1
            ).otherwise(0),
        )
        .select("tx_id", "model_prediction")
    )
    compared = (
        rule_rows.join(model_rows, "tx_id", "inner")
        .withColumn(
            "combined_prediction",
            F.when(
                (F.col("rules_prediction") == 1) | (F.col("model_prediction") == 1), 1
            ).otherwise(0),
        )
        .cache()
    )
    compared.count()

    metrics = {
        "test_steps": [TEST_MIN_STEP, TEST_MAX_STEP],
        "test_rows": test_rows,
        "test_frauds": test_frauds,
        "thresholds": {
            "model_probability": MODEL_THRESHOLD,
            "maximum_simulated_amount": AMOUNT_CAP,
            "recipient_burst_transactions_per_hour": BURST_THRESHOLD,
        },
        "rules": [
            "sender account emptied on TRANSFER/CASH_OUT",
            "amount reaches PaySim cap",
            "risky transaction at simulated hour 02-05",
            "at least five TRANSFER/CASH_OUT transactions to a destination in one event-time hour",
        ],
        "combination": "rules OR model",
        "approaches": {
            "rules_only": confusion_metrics(compared, "rules_prediction"),
            "model_only": confusion_metrics(compared, "model_prediction"),
            "rules_plus_model": confusion_metrics(compared, "combined_prediction"),
        },
        "caveat": (
            "PaySim is synthetic. The account-emptied signal is nearly exclusive to fraud in this "
            "dataset and the measured scores should not be generalized to real banking data."
        ),
    }
    json_path = os.path.join(RESULTS_DIR, "metrics.json")
    markdown_path = os.path.join(RESULTS_DIR, "report.md")
    with open(json_path, "w", encoding="utf-8") as out:
        json.dump(metrics, out, indent=2, ensure_ascii=False)
        out.write("\n")
    with open(markdown_path, "w", encoding="utf-8") as out:
        out.write(markdown_report(metrics))

    print(f"[evaluation] metrics={json_path}")
    print(f"[evaluation] report={markdown_path}")
    print(json.dumps(metrics, indent=2, ensure_ascii=False))
    print(f"[evaluation] terminé en {time.time() - started:.0f} s")
    compared.unpersist()
    test_raw.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
