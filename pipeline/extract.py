"""Extract layer: read raw CSV sources into DataFrames."""

from pathlib import Path

import pandas as pd

from pipeline.models import ATHLETE_EVENTS_COLUMNS, NOC_REGIONS_COLUMNS


def load_athlete_events(path: Path) -> pd.DataFrame:
    """Load raw athlete_events.csv and return a DataFrame with expected columns."""
    df: pd.DataFrame = pd.read_csv(
        path,
        na_values=["NA", ""],
        keep_default_na=True,
    )
    missing = set(ATHLETE_EVENTS_COLUMNS) - set(df.columns.tolist())
    if missing:
        raise ValueError(f"Missing columns in athlete_events: {missing}")
    return df[ATHLETE_EVENTS_COLUMNS].copy()


def load_noc_regions(path: Path) -> pd.DataFrame:
    """Load raw noc_regions.csv and return a DataFrame with expected columns."""
    df: pd.DataFrame = pd.read_csv(
        path,
        na_values=["NA", ""],
        keep_default_na=True,
    )
    missing = set(NOC_REGIONS_COLUMNS) - set(df.columns.tolist())
    if missing:
        raise ValueError(f"Missing columns in noc_regions: {missing}")
    return df[NOC_REGIONS_COLUMNS].copy()
