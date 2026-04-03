"""Load layer: persist Gold-layer tables to Parquet."""

from pathlib import Path

import pandas as pd


def save_table(df: pd.DataFrame, path: Path) -> None:
    """Write a Gold-layer DataFrame to Parquet.

    In Azure this maps to writing a managed Delta table in Unity Catalog.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False, engine="pyarrow")
    print(f"[Gold]   {len(df):>8,} rows  →  {path.name}")
