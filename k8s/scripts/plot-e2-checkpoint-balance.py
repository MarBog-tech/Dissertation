from pathlib import Path
import pandas as pd
import matplotlib.pyplot as plt

# ------------------------------------------------------------
# Configuration
# ------------------------------------------------------------

csv_path = Path("experiment-results/E2-detailed/E2-figure2.csv")
output_path = Path("experiment-results/E2-detailed/Fig2_checkpoint_balance.png")

# Options:
#   "replay"  -> right Y axis = number of replayed events
#   "gc_heap" -> right Y axis = maximum GC Heap, MB
secondary_metric = "replay"

# ------------------------------------------------------------
# Load and normalize data
# ------------------------------------------------------------

df = pd.read_csv(csv_path)

required_columns = [
    "checkpoint_interval_seconds",
    "recovery_time_mean_s",
    "recovery_time_std_s",
    "replayed_events_mean",
    "replayed_events_std",
    "gc_heap_max_mean_mb",
    "gc_heap_max_std_mb",
]

missing_columns = [c for c in required_columns if c not in df.columns]
if missing_columns:
    raise ValueError(f"Missing required columns in CSV: {missing_columns}")

# Convert all relevant columns to numeric values.
# Empty strings and invalid values become NaN.
for column in required_columns:
    df[column] = pd.to_numeric(df[column], errors="coerce")

# Sort by checkpoint interval.
df = df.sort_values("checkpoint_interval_seconds")

# Remove rows without the main metric.
df = df.dropna(subset=["checkpoint_interval_seconds", "recovery_time_mean_s"])

# Replace missing standard deviations with 0.
# This is valid when only one repetition exists or when std could not be computed.
df["recovery_time_std_s"] = df["recovery_time_std_s"].fillna(0)
df["replayed_events_std"] = df["replayed_events_std"].fillna(0)
df["gc_heap_max_std_mb"] = df["gc_heap_max_std_mb"].fillna(0)

# ------------------------------------------------------------
# Prepare axes
# ------------------------------------------------------------

x = list(range(len(df)))
x_labels = [f"{int(v)} с" for v in df["checkpoint_interval_seconds"]]

fig, ax1 = plt.subplots(figsize=(10, 6))

# ------------------------------------------------------------
# Left axis: recovery time
# ------------------------------------------------------------

ax1.bar(
    x,
    df["recovery_time_mean_s"],
    yerr=df["recovery_time_std_s"],
    capsize=4,
    label="Час прикладного відновлення"
)

ax1.set_xlabel("Інтервал фіксації")
ax1.set_ylabel("Час прикладного відновлення, с")
ax1.set_xticks(x)
ax1.set_xticklabels(x_labels)

ax1.set_title(
    "Рис. 2. Залежність часу відновлення та обсягу повторного програвання\n"
    "від інтервалу фіксації"
)

# ------------------------------------------------------------
# Right axis: replay events or GC heap
# ------------------------------------------------------------

ax2 = ax1.twinx()

if secondary_metric == "gc_heap":
    y = df["gc_heap_max_mean_mb"]
    yerr = df["gc_heap_max_std_mb"]
    ylabel = "Максимальний GC Heap, MB"
    label = "Максимальний GC Heap"
else:
    y = df["replayed_events_mean"]
    yerr = df["replayed_events_std"]
    ylabel = "Кількість подій для replay"
    label = "Кількість подій для replay"

# Remove rows where the secondary metric is absent.
# This prevents matplotlib from failing on NaN-only columns.
valid_secondary = y.notna()

ax2.errorbar(
    [x[i] for i in range(len(x)) if valid_secondary.iloc[i]],
    y[valid_secondary],
    yerr=yerr[valid_secondary],
    marker="o",
    linewidth=2,
    capsize=4,
    label=label
)

ax2.set_ylabel(ylabel)

# ------------------------------------------------------------
# Grid and export
# ------------------------------------------------------------

ax1.grid(axis="y", linestyle="--", alpha=0.4)

fig.tight_layout()
fig.savefig(output_path, dpi=300, bbox_inches="tight")

print(f"Saved figure to: {output_path}")
plt.show()