"""
Gold layer: build the star schema from Silver data.

Star Schema
───────────
  fact_result  (central fact table)
    ├── dim_athlete   (SCD Type 2 on NOC — nationality can change)
    ├── dim_event     (sport + event details)
    ├── dim_edition   (Olympic Games edition)
    └── dim_country   (NOC → region mapping)

SCD Classification per dimension field
───────────────────────────────────────
dim_athlete
  athlete_id    SCD 0  Natural key. Immutable — assigned once, never changes.
  name          SCD 1  Typo corrections overwrite the previous value.
  sex           SCD 0  Immutable for analytical purposes.
  noc           SCD 2  An athlete can represent a different country across
                       editions (e.g. URS → EUN → RUS after 1991).
                       A new row is inserted for each consecutive NOC change,
                       preserving the full history.
  valid_from    SCD 2  First year competing under this NOC.
  valid_to      SCD 2  Last year competing under this NOC (None = still active).
  is_current    SCD 2  True for the athletes most recent NOC record.

dim_event
  sport         SCD 1  Organisational renames overwrite; no history required.
  event         SCD 1  Same rationale as sport.
  gender_cat    SCD 0  Derived from the event name; fixed at creation.

dim_edition
  All fields    SCD 0  An Olympic edition is a historical fact; nothing changes.

dim_country
  noc_code      SCD 0  IOC-assigned code; immutable.
  country_name  SCD 1  Official name changes (e.g. renames) overwrite.
  notes         SCD 1  Informational; overwrite.
"""

import pandas as pd


# ── Dimension builders ────────────────────────────────────────────────────────


def build_dim_edition(df: pd.DataFrame) -> pd.DataFrame:
    """Dimension: one row per Olympic Games edition.

    All fields are SCD 0 — an edition is a historical fact.
    """
    dim: pd.DataFrame = (
        df[["Games", "Year", "Season", "City"]]
        .drop_duplicates()
        .sort_values("Year")
        .reset_index(drop=True)
    )
    dim.insert(0, "edition_key", range(1, len(dim) + 1))
    return dim


def build_dim_event(df: pd.DataFrame) -> pd.DataFrame:
    """Dimension: one row per unique sport/event combination.

    gender_category is derived at build time (SCD 0).
    sport and event_name are SCD 1.
    """
    dim: pd.DataFrame = (
        df[["Sport", "Event"]]
        .drop_duplicates()
        .sort_values(["Sport", "Event"])
        .reset_index(drop=True)
    )
    dim["gender_category"] = dim["Event"].apply(_parse_gender_category)
    dim.insert(0, "event_key", range(1, len(dim) + 1))
    return dim


def _parse_gender_category(event_name: str) -> str:
    """Infer gender category from the event name string."""
    lower = event_name.lower()
    if "women" in lower:
        return "Women"
    if "men" in lower:
        return "Men"
    return "Mixed"


def build_dim_country(noc_df: pd.DataFrame) -> pd.DataFrame:
    """Dimension: NOC code → country name mapping.

    noc_code is SCD 0; country_name and notes are SCD 1.
    """
    dim = noc_df.copy().reset_index(drop=True)
    dim = dim.rename(columns={"region": "country_name"})
    dim.insert(0, "country_key", range(1, len(dim) + 1))
    return dim[["country_key", "NOC", "country_name", "notes"]]


def build_dim_athlete_scd2(df: pd.DataFrame) -> pd.DataFrame:
    """Build dim_athlete with **SCD Type 2** on the NOC (nationality) field.

    Algorithm
    ---------
    1. Reduce the source to one row per (athlete_id, edition_year) — an athlete
       competes for exactly one NOC per Games.
    2. Sort chronologically and scan for consecutive NOC changes.
    3. Each uninterrupted run of the same NOC produces one dimension row:
         valid_from = first year of the run
         valid_to   = last year of the run  (None for the most recent run)
         is_current = True only for the latest run

    This correctly handles athletes who changed nationality and later returned
    (e.g. A→B→A creates three separate historical records).

    Example — athlete who competed as URS (1988) then RUS (1996, 2000):
      athlete_key | athlete_id | noc | valid_from | valid_to | is_current
      ───────────────────────────────────────────────────────────────────
            1     |     X      | URS |    1988    |   1988   |   False
            2     |     X      | RUS |    1996    |   None   |   True
    """
    # One row per (athlete_id, year) — resolves multi-event participation
    per_edition: pd.DataFrame = (
        df.groupby(["ID", "Year"])
        .agg(Name=("Name", "last"), Sex=("Sex", "last"), NOC=("NOC", "last"))
        .reset_index()
        .sort_values(["ID", "Year"])
        .reset_index(drop=True)
    )

    records: list[dict[str, object]] = []
    surrogate_key = 1

    for _, group in per_edition.groupby("ID", sort=True):
        g: pd.DataFrame = group.sort_values("Year").reset_index(drop=True)
        n = len(g)
        i = 0

        while i < n:
            current_noc = str(g.iloc[i]["NOC"])
            valid_from = int(g.iloc[i]["Year"])  # type: ignore[arg-type]

            # Advance while NOC stays the same (consecutive run)
            j = i
            while j < n - 1 and str(g.iloc[j + 1]["NOC"]) == current_noc:
                j += 1

            is_current = j == n - 1
            # valid_to = year the NEXT run starts (standard Kimball SCD2 convention).
            # e.g. competed as POR in 2000, then FRA from 2004 → POR valid_to = 2004
            valid_to: int | None = (
                None if is_current else int(g.iloc[j + 1]["Year"])  # type: ignore[arg-type]
            )

            records.append(
                {
                    "athlete_key": surrogate_key,
                    "athlete_id": int(g.iloc[i]["ID"]),  # type: ignore[arg-type]
                    "name": str(g.iloc[i]["Name"]),
                    "sex": str(g.iloc[i]["Sex"]),
                    "noc": current_noc,
                    "valid_from": valid_from,
                    "valid_to": valid_to,
                    "is_current": is_current,
                }
            )
            surrogate_key += 1
            i = j + 1

    return pd.DataFrame(records)


# ── Fact table builder ────────────────────────────────────────────────────────


def build_fact_result(
    df: pd.DataFrame,
    dim_athlete: pd.DataFrame,
    dim_event: pd.DataFrame,
    dim_edition: pd.DataFrame,
    dim_country: pd.DataFrame,
) -> pd.DataFrame:
    """Central fact table: one row per athlete–event–edition result.

    Foreign keys are resolved by joining on natural keys.
    The athlete surrogate key uses the SCD2 dimension joined on (athlete_id, noc),
    since the source row already carries the NOC the athlete competed under.
    """
    fact: pd.DataFrame = df.copy()

    # Resolve edition_key
    fact = fact.merge(
        dim_edition[["edition_key", "Games"]], on="Games", how="left"
    )

    # Resolve event_key
    fact = fact.merge(
        dim_event[["event_key", "Event"]], on="Event", how="left"
    )

    # Resolve country_key
    fact = fact.merge(
        dim_country[["country_key", "NOC"]], on="NOC", how="left"
    )

    # Resolve athlete_key via SCD2 dimension (join on athlete_id + noc)
    athlete_lookup: pd.DataFrame = dim_athlete[
        ["athlete_key", "athlete_id", "noc"]
    ].rename(columns={"athlete_id": "ID", "noc": "NOC"})
    fact = fact.merge(athlete_lookup, on=["ID", "NOC"], how="left")

    # Build the final fact table
    result: pd.DataFrame = fact[
        [
            "athlete_key",
            "event_key",
            "edition_key",
            "country_key",
            "Medal",
            "Age",
            "Height",
            "Weight",
        ]
    ].copy()

    result = result.rename(
        columns={
            "Medal": "medal",
            "Age": "age",
            "Height": "height",
            "Weight": "weight",
        }
    )
    result.insert(0, "result_key", range(1, len(result) + 1))
    return result
