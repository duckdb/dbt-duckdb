from unittest.mock import Mock

import pytest

from dbt.adapters.duckdb.plugins import BasePlugin
from dbt.adapters.duckdb.utils import TargetConfig, TargetLocation

pandas = pytest.importorskip("pandas")
excel_plugin = pytest.importorskip("dbt.adapters.duckdb.plugins.excel")


def test_skip_empty_sheet_does_not_open_workbook(tmp_path, monkeypatch):
    output = tmp_path / "existing.xlsx"
    plugin = BasePlugin.create(
        "excel", config={"output": {"file": str(output), "skip_empty_sheet": True}}
    )
    target = TargetConfig(
        relation=Mock(identifier="report"),
        column_list=[],
        config={},
        location=TargetLocation("reports/region=west/part.parquet", "parquet"),
    )
    dataframe = pandas.DataFrame({"value": [None], "region": ["west"]})
    monkeypatch.setattr(excel_plugin.pd_utils, "target_to_df", lambda _: dataframe)
    writer = Mock()
    monkeypatch.setattr(excel_plugin.pd, "ExcelWriter", writer)

    plugin.store(target)

    writer.assert_not_called()


@pytest.mark.parametrize(
    "column, values, expected_open",
    [("value", [], False), ("value", [42], True), ("archive", [42], True)],
)
def test_skip_empty_sheet_ignores_path_components_without_columns(
    tmp_path, column, values, expected_open
):
    # A normal parent directory can contain an equals sign even when the CSV
    # has no corresponding Hive partition column.
    pytest.importorskip("openpyxl")
    source = tmp_path / "archive=2026" / "report.csv"
    source.parent.mkdir()
    pandas.DataFrame({column: values}).to_csv(source, index=False)
    output = tmp_path / "report.xlsx"
    plugin = BasePlugin.create(
        "excel",
        config={
            "output": {
                "file": str(output),
                "skip_empty_sheet": True,
                "engine": "openpyxl",
                "lazy_close": False,
                "index": False,
            }
        },
    )
    target = TargetConfig(
        relation=Mock(identifier="report"),
        column_list=[],
        config={},
        location=TargetLocation(str(source), "csv"),
    )
    plugin.store(target)

    assert output.exists() is expected_open
    if expected_open:
        assert pandas.read_excel(output)[column].tolist() == values


def test_skip_empty_parquet_ignores_missing_partition_columns(tmp_path, monkeypatch):
    plugin = BasePlugin.create(
        "excel",
        config={"output": {"file": str(tmp_path / "report.xlsx"), "skip_empty_sheet": True}},
    )
    target = TargetConfig(
        relation=Mock(identifier="report"),
        column_list=[],
        config={},
        location=TargetLocation("archive=2026/region=west/part.parquet", "parquet"),
    )
    dataframe = pandas.DataFrame({"value": [None], "region": ["west"]})
    monkeypatch.setattr(excel_plugin.pd_utils, "target_to_df", lambda _: dataframe)
    writer = Mock()
    monkeypatch.setattr(excel_plugin.pd, "ExcelWriter", writer)

    plugin.store(target)

    writer.assert_not_called()
