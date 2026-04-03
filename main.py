"""
Olympic Data Pipeline — entry point.

Local execution mirrors the Medallion architecture proposed for Azure:

  Bronze  →  ADLS Gen2 raw Parquet    (here: data/bronze/)
  Silver  →  ADLS Gen2 clean Parquet  (here: data/silver/)
  Gold    →  Unity Catalog Delta       (here: data/gold/)

Run:
    python main.py
"""

from pathlib import Path

import pandas as pd

from pipeline.bronze import to_bronze
from pipeline.extract import load_athlete_events, load_noc_regions
from pipeline.gold import (
    build_dim_athlete_scd2,
    build_dim_country,
    build_dim_edition,
    build_dim_event,
    build_fact_result,
)
from pipeline.load import save_table
from pipeline.silver import to_silver_athlete_events, to_silver_noc_regions

# ── Paths ──────────────────────────────────────────────────────────────────────
BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR.parent  # CSVs live one level up
BRONZE_DIR = BASE_DIR / "data" / "bronze"
SILVER_DIR = BASE_DIR / "data" / "silver"
GOLD_DIR = BASE_DIR / "data" / "gold"


def _print_scd2_examples(dim_athlete: pd.DataFrame) -> None:
    """Print athletes who changed NOC — proof that SCD2 is working."""

    def has_multiple_records(g: pd.DataFrame) -> bool:
        return bool(len(g) > 1)

    multi: pd.DataFrame = dim_athlete.groupby("athlete_id").filter(
        has_multiple_records
    )
    unique_athletes = int(multi["athlete_id"].nunique())
    print(f"\n  Athletes with NOC changes (SCD2 records): {unique_athletes}")
    if unique_athletes > 0:
        print(multi.head(8).to_string(index=False))


def run_pipeline() -> None:
    print("=" * 60)
    print("  Olympic Data Pipeline — Medallion Architecture")
    print("=" * 60)

    # ── EXTRACT ──────────────────────────────────────────────────────────────
    print("\n[Extract] Loading source CSVs ...")
    raw_athletes: pd.DataFrame = load_athlete_events(DATA_DIR / "athlete_events.csv")
    raw_noc: pd.DataFrame = load_noc_regions(DATA_DIR / "noc_regions.csv")
    print(f"  athlete_events : {len(raw_athletes):>8,} rows")
    print(f"  noc_regions    : {len(raw_noc):>8,} rows")

    # ── BRONZE ────────────────────────────────────────────────────────────────
    print("\n[Bronze] Persisting raw data (no transformations) ...")
    to_bronze(raw_athletes, BRONZE_DIR / "athlete_events.parquet")
    to_bronze(raw_noc, BRONZE_DIR / "noc_regions.parquet")

    # ── SILVER ────────────────────────────────────────────────────────────────
    print("\n[Silver] Cleaning and validating ...")
    silver_athletes: pd.DataFrame = to_silver_athlete_events(
        raw_athletes, SILVER_DIR / "athlete_events.parquet"
    )
    silver_noc: pd.DataFrame = to_silver_noc_regions(
        raw_noc, SILVER_DIR / "noc_regions.parquet"
    )

    # ── GOLD — Star Schema ────────────────────────────────────────────────────
    print("\n[Gold] Building star schema ...")
    dim_edition: pd.DataFrame = build_dim_edition(silver_athletes)
    dim_event: pd.DataFrame = build_dim_event(silver_athletes)
    dim_country: pd.DataFrame = build_dim_country(silver_noc)
    dim_athlete: pd.DataFrame = build_dim_athlete_scd2(silver_athletes)
    fact_result: pd.DataFrame = build_fact_result(
        silver_athletes, dim_athlete, dim_event, dim_edition, dim_country
    )

    save_table(dim_edition, GOLD_DIR / "dim_edition.parquet")
    save_table(dim_event, GOLD_DIR / "dim_event.parquet")
    save_table(dim_country, GOLD_DIR / "dim_country.parquet")
    save_table(dim_athlete, GOLD_DIR / "dim_athlete.parquet")
    save_table(fact_result, GOLD_DIR / "fact_result.parquet")

    # ── Summary ───────────────────────────────────────────────────────────────
    print("\n" + "=" * 60)
    print("  Pipeline complete — Gold layer summary:")
    print(f"  dim_edition   : {len(dim_edition):>6,} rows")
    print(f"  dim_event     : {len(dim_event):>6,} rows")
    print(f"  dim_country   : {len(dim_country):>6,} rows")
    print(f"  dim_athlete   : {len(dim_athlete):>6,} rows  (SCD2 — includes historical NOC records)")
    print(f"  fact_result   : {len(fact_result):>6,} rows")
    _print_scd2_examples(dim_athlete)
    print("=" * 60)


if __name__ == "__main__":
    run_pipeline()
