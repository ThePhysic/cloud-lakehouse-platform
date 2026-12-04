"""Render the README charts and repository preview from recorded evidence."""

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from build_evidence import REPORTS, evidence

INK = "#10313b"
TEAL = "#147a70"
BASE = "#5c7282"
PAPER = "#f4f8f8"


def comparison(ax, title, labels, values, format_value):
    ax.set_title(title, loc="left", fontsize=12, color=INK, weight="bold")
    bars = ax.barh(labels, values, color=[BASE, TEAL, "#678b9a"][: len(values)], height=0.52)
    ax.bar_label(bars, labels=[format_value(value) for value in values], padding=7, color=INK)
    ax.invert_yaxis()
    ax.set_xlim(0, max(values) * 1.48)
    ax.set_xticks([])
    ax.tick_params(axis="y", length=0, labelcolor=INK)
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.set_facecolor(PAPER)


def figures(data):
    spark = data["spark"]
    formats = data["formats"]
    join = spark["trials"]["customer_join"]
    scan = spark["trials"]["date_scan"]
    fig, axes = plt.subplots(2, 2, figsize=(11, 5.8), facecolor=PAPER, dpi=150)
    fig.subplots_adjust(left=0.23, right=0.95, top=0.74, bottom=0.17, wspace=0.55, hspace=1.2)
    fig.text(0.05, 0.9, "Spark query performance", size=23, color=INK, weight="bold")
    fig.text(
        0.05,
        0.82,
        f"{spark['rows']:,} synthetic shipments · Spark {spark['spark']} · two local threads",
        color=BASE,
    )
    for row, trial, title, labels, metric, formatter in (
        (
            0,
            join,
            "Customer join, median",
            ["Sort-merge", "Broadcast"],
            "median_seconds",
            lambda v: f"{v:.4f} s",
        ),
        (
            1,
            scan,
            "Day filter, median",
            ["Unpartitioned", "Date-partitioned"],
            "median_seconds",
            lambda v: f"{v:.4f} s",
        ),
    ):
        comparison(
            axes[row, 0], title, labels, [item[metric] for item in trial.values()], formatter
        )
    comparison(
        axes[0, 1],
        "Shuffle bytes written",
        ["Sort-merge", "Broadcast"],
        [item["shuffle_bytes"] for item in join.values()],
        lambda v: f"{v:,} B",
    )
    comparison(
        axes[1, 1],
        "Selected Parquet file bytes",
        ["Unpartitioned", "Date-partitioned"],
        [item["selected_file_bytes"] for item in scan.values()],
        lambda v: f"{v:,} B",
    )
    fig.text(
        0.05,
        0.075,
        "Three measured trials per variant after warm-up. Matched result digests.",
        color=BASE,
    )
    fig.text(
        0.05,
        0.043,
        "Selected file sizes describe candidate files. Shuffle counters are from the first measured trial.",
        color=BASE,
    )
    fig.savefig(REPORTS / "spark-performance.png")
    plt.close(fig)

    layout = data["layout"]
    compact = data["compaction"]
    fig, axes = plt.subplots(3, 1, figsize=(9, 7.5), facecolor=PAPER, dpi=150)
    fig.subplots_adjust(left=0.27, right=0.9, top=0.79, bottom=0.13, hspace=1.05)
    fig.text(0.07, 0.925, "File formats and layout", size=23, color=INK, weight="bold")
    fig.text(
        0.07,
        0.875,
        "Independent local experiments with identical results within each workload",
        color=BASE,
    )
    comparison(
        axes[0],
        f"Spark · {formats['rows']:,} rows · median query time",
        ["Gzip CSV", "Snappy Parquet"],
        [item["median_seconds"] for item in formats["results"].values()],
        lambda v: f"{v:.4f} s",
    )
    comparison(
        axes[1],
        f"DuckDB · {layout['rows']:,} rows · stored bytes",
        ["CSV", "Zstd Parquet", "Partitioned Parquet"],
        [item["stored_bytes"] for item in layout["results"].values()],
        lambda v: f"{v:,} B",
    )
    comparison(
        axes[2],
        f"Delta Lake · {compact['rows']:,} rows · Parquet file count",
        ["Before compaction", "After compaction"],
        [compact[k]["files"] for k in ("before", "after")],
        lambda v: str(v),
    )
    fig.text(
        0.07,
        0.065,
        "Spark query timing uses three runs after warm-up. DuckDB storage figures count on-disk bytes.",
        color=BASE,
    )
    fig.text(
        0.07,
        0.035,
        "Delta compaction retained 37 route totals and the earlier version through time travel.",
        color=BASE,
    )
    fig.savefig(REPORTS / "storage-layout.png")
    plt.close(fig)


def social(data):
    fig = plt.figure(figsize=(12.8, 6.4), dpi=100, facecolor="#101a20")
    fig.text(0.065, 0.82, "CLOUD LAKEHOUSE PLATFORM", color="#88e1cb", size=18, weight="bold")
    fig.text(
        0.065, 0.46, "One cent stopped\nthe freight close.", color="#edf4f3", size=49, weight="bold"
    )
    fig.text(
        0.067,
        0.34,
        "PostgreSQL   /   Kafka   /   Spark + Delta   /   dbt   /   Power BI",
        color="#adbec3",
        size=17,
    )
    fig.text(
        0.067,
        0.16,
        f"{data['parity']['invoices']} invoice balances matched",
        color="#88e1cb",
        size=21,
        weight="bold",
    )
    fig.text(
        0.56,
        0.16,
        f"{data['cdc']['current_records']:,} records reconstructed",
        color="#88e1cb",
        size=21,
        weight="bold",
    )
    fig.savefig(REPORTS / "social-preview.png")
    plt.close(fig)


if __name__ == "__main__":
    recorded = evidence()
    figures(recorded["performance"])
    social(recorded)
