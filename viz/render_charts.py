"""Render the two required charts from Athena CSV downloads."""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

BANDS = ["4.5–<5", "5–<6", "≥6"]
COLORS = ["#4C78A8", "#F2CF5B", "#E45756"]


def render_magnitude_mix(csv_path: Path, output_path: Path) -> None:
    data = pd.read_csv(csv_path)
    required = {
        "event_year",
        "magnitude_band",
        "event_count",
        "annual_total",
        "percentage",
    }
    if not required.issubset(data.columns):
        raise ValueError(f"{csv_path} is missing columns: {sorted(required - set(data.columns))}")
    percentages = (
        data.pivot(index="event_year", columns="magnitude_band", values="percentage")
        .reindex(columns=BANDS)
        .fillna(0.0)
        .sort_index()
    )
    sums = percentages.sum(axis=1)
    if not np.allclose(sums.to_numpy(), 100.0, atol=0.05):
        raise ValueError(f"Annual percentages do not sum to 100: {sums.to_dict()}")
    totals = data.groupby("event_year")["annual_total"].max().reindex(percentages.index)

    plt.style.use("seaborn-v0_8-whitegrid")
    fig, axis = plt.subplots(figsize=(11, 6.5))
    bottom = np.zeros(len(percentages))
    x = np.arange(len(percentages))
    for band, color in zip(BANDS, COLORS):
        values = percentages[band].to_numpy()
        axis.bar(x, values, bottom=bottom, label=band, color=color, width=0.78)
        bottom += values
    axis.set_xticks(
        x,
        [f"{year}\nn={int(totals.loc[year]):,}" for year in percentages.index],
    )
    axis.set_ylim(0, 100)
    axis.set_ylabel("Share of events with reported magnitude (%)")
    axis.set_xlabel("UTC event year and annual denominator")
    axis.set_title("Recorded earthquake magnitude mix by year (M4.5+, global)")
    axis.legend(title="Magnitude band", ncols=3, loc="upper center", bbox_to_anchor=(0.5, 1.13))
    fig.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close(fig)


def render_heatmap(csv_path: Path, output_path: Path) -> None:
    data = pd.read_csv(csv_path)
    required = {"longitude_lower", "latitude_lower", "event_count"}
    if not required.issubset(data.columns):
        raise ValueError(f"{csv_path} is missing columns: {sorted(required - set(data.columns))}")
    longitude_bins = np.arange(-180.0, 180.0, 5.0)
    latitude_bins = np.arange(-90.0, 90.0, 5.0)
    grid = (
        data.pivot_table(
            index="latitude_lower",
            columns="longitude_lower",
            values="event_count",
            aggfunc="sum",
            fill_value=0,
        )
        .reindex(index=latitude_bins, columns=longitude_bins, fill_value=0)
        .astype(float)
    )

    plt.style.use("seaborn-v0_8-white")
    fig, axis = plt.subplots(figsize=(13, 6.5))
    image = axis.imshow(
        grid.to_numpy(),
        origin="lower",
        aspect="auto",
        extent=(-180, 180, -90, 90),
        cmap="magma",
        interpolation="nearest",
    )
    axis.set_xticks(np.arange(-180, 181, 30))
    axis.set_yticks(np.arange(-90, 91, 30))
    axis.set_xlabel("Longitude (5° cells)")
    axis.set_ylabel("Latitude (5° cells)")
    axis.set_title("Recorded earthquake count by 5° × 5° cell (M4.5+, global)")
    colorbar = fig.colorbar(image, ax=axis, pad=0.02)
    colorbar.set_label("Recorded events")
    fig.text(
        0.5,
        0.01,
        "Cells have equal angular width but unequal physical area by latitude.",
        ha="center",
        fontsize=9,
    )
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--magnitude-csv", type=Path, required=True)
    parser.add_argument("--heatmap-csv", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, default=Path("viz/output"))
    args = parser.parse_args()
    render_magnitude_mix(
        args.magnitude_csv, args.output_dir / "annual_magnitude_mix.png"
    )
    render_heatmap(
        args.heatmap_csv, args.output_dir / "geographic_heatmap_5deg.png"
    )
    print(f"Wrote charts to {args.output_dir.resolve()}")


if __name__ == "__main__":
    main()
