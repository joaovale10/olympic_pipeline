"""Bronze layer: persist raw DataFrames as Parquet with zero transformations."""

from pathlib import Path

import pandas as pd


def to_bronze(df: pd.DataFrame, output_path: Path) -> pd.DataFrame:
    """Write a raw DataFrame to the Bronze layer as Parquet.

    No transformations are applied — this layer mirrors the source exactly.
    In Azure this would write to ADLS Gen2 in Delta/Parquet format.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(output_path, index=False, engine="pyarrow")
    print(f"[Bronze] {len(df):>8,} rows  →  {output_path.name}")
    return df
