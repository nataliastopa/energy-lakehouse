import json
from pathlib import Path

import pytest

DASHBOARDS = Path(__file__).parents[2] / "dashboards"
DASHBOARD_JSON = DASHBOARDS / "energy_prices.lvdash.json"
DATASET_SQL = DASHBOARDS / "datasets"


# Keyed by displayName: the JSON's name is a generated ID, the displayName is the file stem.
def dataset_queries(serialized_dashboard: str) -> dict[str, str]:
    dashboard = json.loads(serialized_dashboard)
    queries: dict[str, str] = {}
    for dataset in dashboard["datasets"]:
        name = dataset["displayName"]
        if name in queries:
            raise ValueError(f"duplicate dataset displayName {name!r}")
        queries[name] = "".join(dataset["queryLines"])
    return queries


def sql_files(directory: Path) -> dict[str, str]:
    return {path.stem: path.read_text(encoding="utf-8") for path in directory.glob("*.sql")}


# Editors and exports disagree only on the final newline; any other difference is drift.
def normalize(query: str) -> str:
    return query.rstrip()


def drifted(queries: dict[str, str], files: dict[str, str]) -> list[str]:
    return sorted(
        name
        for name in queries.keys() & files.keys()
        if normalize(queries[name]) != normalize(files[name])
    )


def test_every_dataset_has_a_sql_file_and_every_sql_file_a_dataset() -> None:
    queries = dataset_queries(DASHBOARD_JSON.read_text(encoding="utf-8"))
    files = sql_files(DATASET_SQL)

    assert sorted(queries) == sorted(files)


def test_dataset_queries_equal_their_sql_files() -> None:
    queries = dataset_queries(DASHBOARD_JSON.read_text(encoding="utf-8"))
    files = sql_files(DATASET_SQL)

    assert drifted(queries, files) == []


def test_drift_ignores_only_trailing_whitespace() -> None:
    files = {"a": "select 1\n", "b": "select 1\n", "c": "-- why\nselect 1\n"}
    queries = {"a": "select 1", "b": "select  1", "c": "select 1"}

    assert drifted(queries, files) == ["b", "c"]


def test_duplicate_dataset_names_are_rejected() -> None:
    serialized = json.dumps(
        {
            "datasets": [
                {"displayName": "a", "queryLines": ["select 1"]},
                {"displayName": "a", "queryLines": ["select 2"]},
            ]
        }
    )

    with pytest.raises(ValueError, match="duplicate dataset displayName"):
        dataset_queries(serialized)
