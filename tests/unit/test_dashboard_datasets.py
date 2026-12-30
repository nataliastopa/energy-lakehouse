import json
import re
from collections.abc import Iterator
from pathlib import Path

import pytest

DASHBOARDS = Path(__file__).parents[2] / "dashboards"
DASHBOARD_JSON = DASHBOARDS / "energy_prices.lvdash.json"
DATASET_SQL = DASHBOARDS / "datasets"
DASHBOARD_SPEC = DASHBOARDS / "README.md"
AXES = ("x", "y", "primary", "secondary")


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


# Filters are left out: they show their title, not the field name.
def chart_encodings(serialized_dashboard: str) -> list[object]:
    pages = json.loads(serialized_dashboard)["pages"]
    specs = [item["widget"]["spec"] for page in pages for item in page["layout"]]
    return [spec["encodings"] for spec in specs if not spec["widgetType"].startswith("filter-")]


def widget_texts(serialized_dashboard: str) -> list[str]:
    pages = json.loads(serialized_dashboard)["pages"]
    specs = [item["widget"]["spec"] for page in pages for item in page["layout"]]
    return [
        "".join(spec["encodings"]["text"]["lines"])
        for spec in specs
        if spec["widgetType"] == "text"
    ]


def unnamed_fields(node: object) -> Iterator[str]:
    if isinstance(node, dict):
        if "fieldName" in node and not node.get("displayName"):
            yield node["fieldName"]
        for value in node.values():
            yield from unnamed_fields(value)
    elif isinstance(node, list):
        for value in node:
            yield from unnamed_fields(value)


# An axis with several series, or one side of a combo chart, has no fieldName of its own.
def untitled_axes(node: object) -> Iterator[str]:
    if isinstance(node, dict):
        for key, value in node.items():
            is_axis = key in AXES and isinstance(value, dict) and "scale" in value
            if is_axis and not value.get("axis", {}).get("title"):
                yield key
            yield from untitled_axes(value)
    elif isinstance(node, list):
        for value in node:
            yield from untitled_axes(value)


def test_every_charted_field_and_axis_has_a_displayed_name() -> None:
    encodings = chart_encodings(DASHBOARD_JSON.read_text(encoding="utf-8"))

    assert list(unnamed_fields(encodings)) == []
    assert list(untitled_axes(encodings)) == []


def test_missing_and_empty_displayed_names_are_found_at_any_depth() -> None:
    encodings = {
        "x": {"fieldName": "a", "displayName": "A"},
        "y": {"primary": {"layers": [{"fields": [{"fieldName": "b"}]}]}},
        "color": {"fieldName": "c", "displayName": ""},
    }

    assert list(unnamed_fields(encodings)) == ["b", "c"]


def test_missing_and_empty_axis_titles_are_found_at_any_depth() -> None:
    encodings = {
        "x": {"scale": {}, "axis": {"title": "X"}},
        "y": {"primary": {"scale": {}}, "secondary": {"scale": {}, "axis": {"title": ""}}},
        "color": {"scale": {}},
    }

    assert list(untitled_axes(encodings)) == ["primary", "secondary"]


def test_text_widgets_contain_the_texts_required_by_the_spec() -> None:
    spec = DASHBOARD_SPEC.read_text(encoding="utf-8")
    required = [
        " ".join(text.split()) for text in re.findall(r'Add a text widget[^"]*"([^"]+)"', spec)
    ]
    shown = widget_texts(DASHBOARD_JSON.read_text(encoding="utf-8"))

    assert len(required) == 2
    assert [text for text in required if text not in shown] == []
