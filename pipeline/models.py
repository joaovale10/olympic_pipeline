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
