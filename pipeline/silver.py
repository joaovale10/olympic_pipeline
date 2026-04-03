"""Silver layer: clean, validate and standardise Bronze data."""

from pathlib import Path

import pandas as pd

from pipeline.models import VALID_MEDALS


def to_silver_athlete_events(df: pd.DataFrame, output_path: Path) -> pd.DataFrame:
    """Clean and validate athlete events for the Silver layer.

    Transformations applied:
    - Normalise NOC and Sex to uppercase trimmed strings.
    - Replace invalid Medal values with NaN (only Gold/Silver/Bronze allowed).
    - Drop rows missing critical identifiers (ID, Name, NOC, Year, Sport, Event).
    - Cast ID and Year to int.
    """
    result = df.copy()

    result["NOC"] = result["NOC"].astype(str).str.strip().str.upper()
    result["Sex"] = result["Sex"].astype(str).str.strip().str.upper()
    result["Medal"] = result["Medal"].where(result["Medal"].isin(VALID_MEDALS))

    result = result.dropna(subset=["ID", "Name", "NOC", "Year", "Sport", "Event"])
    result["ID"] = result["ID"].astype(int)
    result["Year"] = result["Year"].astype(int)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    result.to_parquet(output_path, index=False, engine="pyarrow")
    print(f"[Silver] {len(result):>8,} rows  →  {output_path.name}")
    return result


def to_silver_noc_regions(df: pd.DataFrame, output_path: Path) -> pd.DataFrame:
    """Clean NOC regions for the Silver layer.

    Transformations applied:
    - Normalise NOC to uppercase trimmed strings.
    - Drop rows with a missing NOC or region.
    """
    result = df.copy()
    result["NOC"] = result["NOC"].astype(str).str.strip().str.upper()
    result = result.dropna(subset=["NOC", "region"])

    output_path.parent.mkdir(parents=True, exist_ok=True)
    result.to_parquet(output_path, index=False, engine="pyarrow")
    print(f"[Silver] {len(result):>8,} rows  →  {output_path.name}")
    return result
