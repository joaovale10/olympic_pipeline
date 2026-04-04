"""Unit tests for the SCD Type 2 logic in the Gold layer."""

import pandas as pd

from pipeline.gold import build_dim_athlete_scd2


def _make_athletes(rows: list[dict[str, object]]) -> pd.DataFrame:
    """Helper: create a Silver-like DataFrame from dictionaries."""
    return pd.DataFrame(rows)


class TestSCD2SingleNOC:
    """Athlete who never changed nationality — single dimension row."""

    def test_single_noc_produces_one_row(self) -> None:
        df = _make_athletes(
            [
                {"ID": 1, "Name": "Ana Silva", "Sex": "F", "NOC": "POR", "Year": 2008,
                 "Sport": "Swimming", "Event": "100m Freestyle", "Medal": None},
                {"ID": 1, "Name": "Ana Silva", "Sex": "F", "NOC": "POR", "Year": 2012,
                 "Sport": "Swimming", "Event": "100m Freestyle", "Medal": "Gold"},
            ]
        )
        dim = build_dim_athlete_scd2(df)
        assert len(dim) == 1

    def test_single_noc_is_current_true(self) -> None:
        df = _make_athletes(
            [
                {"ID": 1, "Name": "Ana Silva", "Sex": "F", "NOC": "POR", "Year": 2008,
                 "Sport": "Swimming", "Event": "100m Freestyle", "Medal": None},
            ]
        )
        dim = build_dim_athlete_scd2(df)
        assert dim.iloc[0]["is_current"] == True  # noqa: E712

    def test_single_noc_valid_to_is_none(self) -> None:
        df = _make_athletes(
            [
                {"ID": 1, "Name": "Ana Silva", "Sex": "F", "NOC": "POR", "Year": 2008,
                 "Sport": "Swimming", "Event": "100m Freestyle", "Medal": None},
            ]
        )
        dim = build_dim_athlete_scd2(df)
        assert pd.isna(dim.iloc[0]["valid_to"])


class TestSCD2NOCChange:
    """Athlete who changed nationality — multiple dimension rows."""

    def test_noc_change_produces_two_rows(self) -> None:
        df = _make_athletes(
            [
                {"ID": 10, "Name": "Ivan Petrov", "Sex": "M", "NOC": "URS", "Year": 1988,
                 "Sport": "Wrestling", "Event": "Freestyle 74kg", "Medal": "Gold"},
                {"ID": 10, "Name": "Ivan Petrov", "Sex": "M", "NOC": "RUS", "Year": 1996,
                 "Sport": "Wrestling", "Event": "Freestyle 74kg", "Medal": "Silver"},
                {"ID": 10, "Name": "Ivan Petrov", "Sex": "M", "NOC": "RUS", "Year": 2000,
                 "Sport": "Wrestling", "Event": "Freestyle 74kg", "Medal": None},
            ]
        )
        dim = build_dim_athlete_scd2(df)
        assert len(dim) == 2

    def test_noc_change_old_record_closed(self) -> None:
        df = _make_athletes(
            [
                {"ID": 10, "Name": "Ivan Petrov", "Sex": "M", "NOC": "URS", "Year": 1988,
                 "Sport": "Wrestling", "Event": "Freestyle 74kg", "Medal": "Gold"},
                {"ID": 10, "Name": "Ivan Petrov", "Sex": "M", "NOC": "RUS", "Year": 1996,
                 "Sport": "Wrestling", "Event": "Freestyle 74kg", "Medal": None},
            ]
        )
        dim = build_dim_athlete_scd2(df)
        old = dim[dim["noc"] == "URS"].iloc[0]
        assert old["is_current"] == False  # noqa: E712
        assert old["valid_from"] == 1988
        assert old["valid_to"] == 1996  # Kimball: year the next record starts

    def test_noc_change_new_record_current(self) -> None:
        df = _make_athletes(
            [
                {"ID": 10, "Name": "Ivan Petrov", "Sex": "M", "NOC": "URS", "Year": 1988,
                 "Sport": "Wrestling", "Event": "Freestyle 74kg", "Medal": "Gold"},
                {"ID": 10, "Name": "Ivan Petrov", "Sex": "M", "NOC": "RUS", "Year": 1996,
                 "Sport": "Wrestling", "Event": "Freestyle 74kg", "Medal": None},
            ]
        )
        dim = build_dim_athlete_scd2(df)
        current = dim[dim["noc"] == "RUS"].iloc[0]
        assert current["is_current"] == True  # noqa: E712
        assert pd.isna(current["valid_to"])


class TestSCD2Bounceback:
    """Athlete who changed NOC and then returned (A → B → A)."""

    def test_bounceback_produces_three_rows(self) -> None:
        df = _make_athletes(
            [
                {"ID": 99, "Name": "Maria Toth", "Sex": "F", "NOC": "HUN", "Year": 2000,
                 "Sport": "Fencing", "Event": "Épée Individual", "Medal": None},
                {"ID": 99, "Name": "Maria Toth", "Sex": "F", "NOC": "AUT", "Year": 2004,
                 "Sport": "Fencing", "Event": "Épée Individual", "Medal": "Bronze"},
                {"ID": 99, "Name": "Maria Toth", "Sex": "F", "NOC": "HUN", "Year": 2008,
                 "Sport": "Fencing", "Event": "Épée Individual", "Medal": None},
            ]
        )
        dim = build_dim_athlete_scd2(df)
        athlete_rows = dim[dim["athlete_id"] == 99]
        assert len(athlete_rows) == 3

    def test_bounceback_only_last_is_current(self) -> None:
        df = _make_athletes(
            [
                {"ID": 99, "Name": "Maria Toth", "Sex": "F", "NOC": "HUN", "Year": 2000,
                 "Sport": "Fencing", "Event": "Épée Individual", "Medal": None},
                {"ID": 99, "Name": "Maria Toth", "Sex": "F", "NOC": "AUT", "Year": 2004,
                 "Sport": "Fencing", "Event": "Épée Individual", "Medal": "Bronze"},
                {"ID": 99, "Name": "Maria Toth", "Sex": "F", "NOC": "HUN", "Year": 2008,
                 "Sport": "Fencing", "Event": "Épée Individual", "Medal": None},
            ]
        )
        dim = build_dim_athlete_scd2(df)
        athlete_rows = dim[dim["athlete_id"] == 99].sort_values("athlete_key")
        current_flags = athlete_rows["is_current"].tolist()
        assert current_flags == [False, False, True]


class TestSCD2SurrogateKeys:
    """Surrogate keys are unique and sequential."""

    def test_surrogate_keys_unique(self) -> None:
        df = _make_athletes(
            [
                {"ID": 1, "Name": "A", "Sex": "M", "NOC": "USA", "Year": 2000,
                 "Sport": "S", "Event": "E", "Medal": None},
                {"ID": 2, "Name": "B", "Sex": "F", "NOC": "GBR", "Year": 2000,
                 "Sport": "S", "Event": "E", "Medal": None},
                {"ID": 2, "Name": "B", "Sex": "F", "NOC": "FRA", "Year": 2004,
                 "Sport": "S", "Event": "E", "Medal": None},
            ]
        )
        dim = build_dim_athlete_scd2(df)
        assert dim["athlete_key"].is_unique
        assert dim["athlete_key"].tolist() == [1, 2, 3]
