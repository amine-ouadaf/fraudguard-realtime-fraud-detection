"""Étape 1b : exploration de PaySim à partir du Parquet.

Produit les chiffres demandés (fraudes par type, déséquilibre des classes, comportement des
soldes) et ceux qui guident les règles de détection du streaming (comptes vidés, montants,
activité par compte, heure). Résultats : big-data/results/exploration/ (CSV, JSON, Markdown).

Lancement :
    docker compose exec spark-master spark-submit /opt/fraudguard/big-data/batch/02_exploration.py
"""
import json
import os
import time

import pandas as pd
from pyspark.sql import SparkSession, functions as F

PARQUET_PATH = "/fraudguard/parquet/transactions"
RESULTS_DIR = os.environ.get("RESULTS_DIR", "/opt/fraudguard/big-data/results/exploration")
EPS = 0.01                  # tolérance pour comparer des soldes (1 centime)
FLAG_THRESHOLD = 200_000    # seuil de la règle d'origine isFlaggedFraud
AMOUNT_CAP = 10_000_000     # montant maximal d'une transaction dans PaySim
RISKY_TYPES = ["TRANSFER", "CASH_OUT"]



def balance_patterns() -> dict:
    """Comportements de soldes candidats pour les règles (mesurés sur TRANSFER et CASH_OUT).
    Construit après la création de la session Spark (exigence de PySpark pour F.col)."""
    amount, old_o, new_o = F.col("amount"), F.col("oldbalanceOrg"), F.col("newbalanceOrig")
    old_d, new_d = F.col("oldbalanceDest"), F.col("newbalanceDest")
    return {
        "compte_vide_apres": (new_o <= EPS) & (old_o > EPS),
        "montant_egal_solde_emetteur": F.abs(amount - old_o) <= EPS,
        "solde_emetteur_nul_avant": old_o <= EPS,
        "erreur_solde_emetteur": F.abs(old_o - amount - new_o) > EPS,
        "soldes_destinataire_nuls": (old_d <= EPS) & (new_d <= EPS),
        "erreur_solde_destinataire": F.abs(old_d + amount - new_d) > EPS,
    }


def pct(part, total):
    return round(100.0 * part / total, 4) if total else 0.0


def save_csv(pdf: pd.DataFrame, name: str) -> pd.DataFrame:
    pdf.to_csv(os.path.join(RESULTS_DIR, f"{name}.csv"), index=False)
    return pdf


def fmt(v) -> str:
    """Entiers et grands montants avec séparateur de milliers ; autres valeurs telles quelles."""
    if isinstance(v, int):
        return f"{v:,}".replace(",", " ")
    if isinstance(v, float) and abs(v) >= 1e6:
        return f"{v:,.2f}".replace(",", " ")
    return str(v)


def to_markdown(pdf: pd.DataFrame) -> str:
    cols = [str(c) for c in pdf.columns]
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for row in pdf.itertuples(index=False):
        lines.append("| " + " | ".join(fmt(v) for v in row) + " |")
    return "\n".join(lines)


def kv_table(d: dict) -> str:
    return "\n".join(["| indicateur | valeur |", "|---|---|"] + [f"| {k} | {fmt(v)} |" for k, v in d.items()])


def main() -> None:
    start = time.time()
    spark = SparkSession.builder.appName("fraudguard-02-exploration").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(RESULTS_DIR, exist_ok=True)

    fraud, amount = F.col("isFraud") == 1, F.col("amount")
    BALANCE_PATTERNS = balance_patterns()
    df = spark.read.parquet(PARQUET_PATH).cache()
    risky = df.filter(F.col("type").isin(RISKY_TYPES))

    # 1. Vue d'ensemble et déséquilibre des classes
    g = df.agg(
        F.count("*").alias("n"), F.sum("isFraud").alias("frauds"),
        F.sum("amount").alias("amount_total"),
        F.sum(F.when(fraud, amount).otherwise(0)).alias("amount_fraud"),
        F.min("step").alias("step_min"), F.max("step").alias("step_max"),
    ).first()
    overview = {
        "transactions": g.n, "fraudes": g.frauds, "non_fraudes": g.n - g.frauds,
        "taux_fraude_pct": pct(g.frauds, g.n),
        "ratio_non_fraudes_par_fraude": round((g.n - g.frauds) / g.frauds, 1),
        "montant_total": round(g.amount_total, 2), "montant_fraude": round(g.amount_fraud, 2),
        "part_montant_fraude_pct": pct(g.amount_fraud, g.amount_total),
        "step_min": g.step_min, "step_max": g.step_max,
    }

    # 2. Fraudes par type de transaction
    by_type = (df.groupBy("type").agg(
                   F.count("*").alias("transactions"), F.sum("isFraud").alias("fraudes"),
                   F.round(F.sum("amount"), 2).alias("montant_total"),
                   F.round(F.sum(F.when(fraud, amount).otherwise(0)), 2).alias("montant_fraude"))
               .orderBy(F.desc("transactions")).toPandas())
    by_type["taux_fraude_pct"] = (100 * by_type.fraudes / by_type.transactions).round(4)
    by_type["part_des_fraudes_pct"] = (100 * by_type.fraudes / g.frauds).round(2)
    save_csv(by_type, "fraudes_par_type")

    # 3. Règle d'origine isFlaggedFraud (montant > 200 000 sur TRANSFER) : base de comparaison
    cm = {(r.isFraud, r.isFlaggedFraud): r["count"]
          for r in df.groupBy("isFraud", "isFlaggedFraud").count().collect()}
    tp, fp = cm.get((1, 1), 0), cm.get((0, 1), 0)
    fn, tn = cm.get((1, 0), 0), cm.get((0, 0), 0)
    flagged = {"vrais_positifs": tp, "faux_positifs": fp, "faux_negatifs": fn, "vrais_negatifs": tn,
               "precision_pct": pct(tp, tp + fp), "rappel_pct": pct(tp, tp + fn)}

    # 4. Comportement des soldes (TRANSFER et CASH_OUT), fraude vs non-fraude
    bal = (risky.groupBy("isFraud")
                .agg(F.count("*").alias("transactions"),
                     *[F.round(100 * F.avg(c.cast("int")), 4).alias(k) for k, c in BALANCE_PATTERNS.items()],
                     *[F.sum(c.cast("int")).alias(f"n_{k}") for k, c in BALANCE_PATTERNS.items()])
                .orderBy("isFraud").toPandas().set_index("isFraud"))
    balances = pd.DataFrame({
        "comportement": list(BALANCE_PATTERNS),
        "non_fraudes": [int(bal.loc[0, f"n_{k}"]) for k in BALANCE_PATTERNS],
        "non_fraudes_pct": [float(bal.loc[0, k]) for k in BALANCE_PATTERNS],
        "fraudes": [int(bal.loc[1, f"n_{k}"]) for k in BALANCE_PATTERNS],
        "fraudes_pct": [float(bal.loc[1, k]) for k in BALANCE_PATTERNS],
    }).astype(object)
    save_csv(balances, "comportement_soldes")

    # 5. Montants (TRANSFER et CASH_OUT) : distribution, seuils et plafond
    amt = (risky.groupBy("isFraud").agg(
               F.count("*").alias("n"), F.round(F.avg("amount"), 2).alias("moyenne"),
               F.percentile_approx("amount", [0.25, 0.5, 0.75, 0.9, 0.99], 10000).alias("q"),
               F.round(F.max("amount"), 2).alias("max"),
               F.sum((amount > FLAG_THRESHOLD).cast("int")).alias("n_sup_200k"),
               F.sum((amount >= AMOUNT_CAP - EPS).cast("int")).alias("n_plafond_10M"))
           .orderBy("isFraud").collect())
    amounts = save_csv(pd.DataFrame([{
        "classe": "fraude" if r.isFraud else "non_fraude", "transactions": r.n, "moyenne": r.moyenne,
        "p25": round(r.q[0], 2), "mediane": round(r.q[1], 2), "p75": round(r.q[2], 2),
        "p90": round(r.q[3], 2), "p99": round(r.q[4], 2), "max": r.max,
        "pct_sup_200k": pct(r.n_sup_200k, r.n), "n_plafond_10M": r.n_plafond_10M,
    } for r in amt]), "montants")

    # 6. Activité par compte : une "rafale" sur un même compte est-elle observable ?
    orig = df.groupBy("nameOrig").agg(F.count("*").alias("n"))
    o = orig.agg(F.count("*").alias("comptes"), F.max("n").alias("max_tx"),
                 F.sum((F.col("n") > 1).cast("int")).alias("multi")).first()
    dest = df.groupBy("nameDest").agg(F.count("*").alias("n"), F.sum("isFraud").alias("f"))
    d = dest.agg(F.count("*").alias("comptes"), F.max("n").alias("max_tx"),
                 F.round(F.avg("n"), 2).alias("moy_tx"),
                 F.sum((F.col("n") > 1).cast("int")).alias("multi"),
                 F.sum((F.col("f") > 0).cast("int")).alias("avec_fraude"),
                 F.sum((F.col("f") > 1).cast("int")).alias("plusieurs_fraudes")).first()
    accounts = {
        "emetteurs_distincts": o.comptes, "emetteurs_plus_d_une_tx": o.multi, "emetteur_max_tx": o.max_tx,
        "destinataires_distincts": d.comptes, "destinataires_plus_d_une_tx": d.multi,
        "destinataire_max_tx": d.max_tx, "destinataire_moy_tx": d.moy_tx,
        "destinataires_ayant_recu_une_fraude": d.avec_fraude,
        "destinataires_ayant_recu_plusieurs_fraudes": d.plusieurs_fraudes,
        "fraudes_vers_marchands_M": df.filter(fraud & F.col("nameDest").startswith("M")).count(),
    }

    # 7. Dimension temporelle : 1 step = 1 heure (hypothèse : la simulation démarre à minuit)
    hourly = (df.withColumn("heure", (F.col("step") - 1) % 24).groupBy("heure")
                .agg(F.count("*").alias("transactions"), F.sum("isFraud").alias("fraudes"))
                .orderBy("heure").toPandas())
    hourly["taux_fraude_pct"] = (100 * hourly.fraudes / hourly.transactions).round(4)
    save_csv(hourly, "fraudes_par_heure")
    daily = (df.withColumn("jour", F.floor((F.col("step") - 1) / 24) + 1).groupBy("jour")
               .agg(F.count("*").alias("transactions"), F.sum("isFraud").alias("fraudes"))
               .orderBy("jour").toPandas())
    save_csv(daily, "fraudes_par_jour")

    summary = {"vue_ensemble": overview, "regle_isFlaggedFraud": flagged, "comptes": accounts,
               "duree_s": round(time.time() - start)}
    with open(os.path.join(RESULTS_DIR, "summary.json"), "w", encoding="utf-8") as fh:
        json.dump(summary, fh, ensure_ascii=False, indent=2)

    md = [
        "# Exploration PaySim", "", "Généré par `big-data/batch/02_exploration.py`.", "",
        "## Vue d'ensemble", "", kv_table(overview), "",
        "## Fraudes par type", "", to_markdown(by_type), "",
        "## Règle d'origine isFlaggedFraud", "", to_markdown(pd.DataFrame([flagged])), "",
        "## Comportement des soldes (TRANSFER et CASH_OUT, en % des transactions)", "",
        to_markdown(balances), "",
        "## Montants (TRANSFER et CASH_OUT)", "", to_markdown(amounts), "",
        "## Activité par compte", "", kv_table(accounts), "",
        "## Fraudes par heure de la journée", "", to_markdown(hourly), "",
    ]
    with open(os.path.join(RESULTS_DIR, "summary.md"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(md))

    print("\n".join(md))
    print(f"[exploration] résultats dans {RESULTS_DIR} ({summary['duree_s']} s)")
    spark.stop()


if __name__ == "__main__":
    main()
