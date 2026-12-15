"""Render evaluation metrics and confusion matrices from metrics.json."""
import json
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.colors import LogNorm

ROOT = Path(__file__).resolve().parent
with (ROOT / "metrics.json").open(encoding="utf-8") as file:
    result = json.load(file)

approach_keys = ["rules_only", "model_only", "rules_plus_model"]
approach_names = ["Rules", "Model", "Rules + model"]
measure_keys = ["precision", "recall", "f1"]
measure_names = ["Precision", "Recall", "F1"]
colors = ["#3977b8", "#2b9b83", "#e1943c"]

fig = plt.figure(figsize=(13, 8.2), layout="constrained")
grid = fig.add_gridspec(2, 3, height_ratios=[0.9, 1.3])
ax_metrics = fig.add_subplot(grid[0, :])
x = list(range(len(approach_keys)))
width = 0.22
for index, (metric, label, color) in enumerate(zip(measure_keys, measure_names, colors)):
    values = [result["approaches"][key][metric] * 100 for key in approach_keys]
    offsets = [position + (index - 1) * width for position in x]
    bars = ax_metrics.bar(offsets, values, width, label=label, color=color)
    ax_metrics.bar_label(bars, fmt="%.2f%%", padding=3, fontsize=9)
ax_metrics.set_xticks(x, approach_names)
ax_metrics.set_ylim(0, 130)
ax_metrics.set_ylabel("Score (%)")
ax_metrics.set_title(
    f"Performance sur les steps {result['test_steps'][0]}–{result['test_steps'][1]} "
    f"({result['test_rows']:,} transactions, {result['test_frauds']:,} fraudes)"
)
ax_metrics.grid(axis="y", alpha=0.25)
ax_metrics.text(
    0.94,
    0.98,
    "Bleu : précision   ·   Vert : rappel   ·   Orange : F1",
    transform=ax_metrics.transAxes,
    ha="right",
    va="top",
    fontsize=10,
    bbox={"facecolor": "white", "edgecolor": "none", "alpha": 0.8, "pad": 3},
)

for position, (key, name) in enumerate(zip(approach_keys, approach_names)):
    ax = fig.add_subplot(grid[1, position])
    confusion = result["approaches"][key]["confusion_matrix"]
    matrix = [
        [confusion["true_positive"], confusion["false_negative"]],
        [confusion["false_positive"], confusion["true_negative"]],
    ]
    image = ax.imshow(matrix, cmap="Blues", norm=LogNorm(vmin=1, vmax=max(max(row) for row in matrix)))
    ax.set_title(name)
    ax.set_xticks([0, 1], ["Fraud", "Normal"])
    ax.set_yticks([0, 1], ["Fraud", "Normal"])
    ax.set_xlabel("Prédit")
    if position == 0:
        ax.set_ylabel("Réel")
    for row in range(2):
        for column in range(2):
            ax.text(column, row, f"{matrix[row][column]:,}", ha="center", va="center",
                    color="white" if matrix[row][column] > max(max(r) for r in matrix) / 3 else "#172b4d",
                    fontsize=10, fontweight="bold")
    fig.colorbar(image, ax=ax, fraction=0.046, pad=0.04, label="Transactions (échelle log)")

fig.suptitle("FraudGuard — comparaison des détecteurs", fontsize=16, fontweight="bold")
fig.savefig(ROOT / "comparison.png", dpi=180, facecolor="white")
