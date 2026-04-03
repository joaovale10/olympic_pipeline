"""
Schema definitions for the Olympic data pipeline.

SCD type classification for each dimension field:
  SCD 0  — Immutable: value never changes after record creation.
  SCD 1  — Overwrite: latest value replaces previous (no history kept).
  SCD 2  — History: new row inserted for each change; previous row closed.
"""

from dataclasses import dataclass


@dataclass
class RawAthleteEvent:
    """Row schema for raw athlete_events.csv."""

    id: int
    name: str
    sex: str
    age: float | None
    height: float | None
    weight: float | None
    team: str
    noc: str
    games: str
    year: int
    season: str
    city: str
    sport: str
    event: str
    medal: str | None


@dataclass
class RawNocRegion:
    """Row schema for noc_regions.csv."""

    noc: str
    region: str
    notes: str | None


# ── Column name constants ──────────────────────────────────────────────────────

ATHLETE_EVENTS_COLUMNS: list[str] = [
    "ID",
    "Name",
    "Sex",
    "Age",
    "Height",
    "Weight",
    "Team",
    "NOC",
    "Games",
    "Year",
    "Season",
    "City",
    "Sport",
    "Event",
    "Medal",
]

NOC_REGIONS_COLUMNS: list[str] = ["NOC", "region", "notes"]

VALID_MEDALS: set[str] = {"Gold", "Silver", "Bronze"}
