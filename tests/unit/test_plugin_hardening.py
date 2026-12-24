import os
import pathlib
import threading
import time
from unittest.mock import Mock

import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.duckdb.plugins import BasePlugin
from dbt.adapters.duckdb.utils import SourceConfig
from dbt.adapters.duckdb.utils import TargetConfig

pandas = pytest.importorskip("pandas")
excel_formatter = pytest.importorskip("pandas.io.formats.excel")
excel_plugin = pytest.importorskip("dbt.adapters.duckdb.plugins.excel")
iceberg_plugin = pytest.importorskip("dbt.adapters.duckdb.plugins.iceberg")
sqlalchemy_plugin = pytest.importorskip("dbt.adapters.duckdb.plugins.sqlalchemy")
gsheet_plugin = pytest.importorskip("dbt.adapters.duckdb.plugins.gsheet")


def _source_config(meta):
    return SourceConfig(
        name="src",
        identifier="src",
        schema="main",
        database="memory",
        meta=meta,
        tags=[],
    )


class TestExcelPluginHardening:
    def test_invalid_output_config_raises_dbt_runtime_error(self):
        for bad_output in ("not-a-dict", {}, None):
            with pytest.raises(DbtRuntimeError, match="output"):
                BasePlugin.create("excel", config={"output": bad_output})

    def test_store_without_output_config_raises_dbt_runtime_error(self):
        plugin = BasePlugin.create("excel", config={})
        target = TargetConfig(relation=Mock(identifier="report"), column_list=[], config={})
        with pytest.raises(DbtRuntimeError, match="output"):
            plugin.store(target)

    def test_s3_credentials_scoped_to_storage_options_not_env(self, monkeypatch):
        for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION"):
            monkeypatch.delenv(var, raising=False)
        plugin = BasePlugin.create(
            "excel",
            config={
                "s3_access_key_id": "AKIA_TEST",
                "s3_secret_access_key": "SECRET_TEST",
                "s3_region": "us-east-1",
            },
        )
        assert "AWS_ACCESS_KEY_ID" not in os.environ
        assert "AWS_SECRET_ACCESS_KEY" not in os.environ
        assert "AWS_DEFAULT_REGION" not in os.environ

        mock_read = Mock(return_value=pandas.DataFrame({"a": [1]}))
        monkeypatch.setattr(excel_plugin.pd, "read_excel", mock_read)

        plugin.load(_source_config({"external_location": "'s3://bucket/data.xlsx'"}))
        mock_read.assert_called_once_with(
            "s3://bucket/data.xlsx",
            sheet_name=0,
            storage_options={
                "key": "AKIA_TEST",
                "secret": "SECRET_TEST",
                "client_kwargs": {"region_name": "us-east-1"},
            },
        )

    def test_local_path_containing_s3_is_not_treated_as_s3(self, monkeypatch):
        plugin = BasePlugin.create(
            "excel",
            config={"s3_access_key_id": "AKIA_TEST"},
        )
        mock_read = Mock(return_value=pandas.DataFrame({"a": [1]}))
        monkeypatch.setattr(excel_plugin.pd, "read_excel", mock_read)

        plugin.load(_source_config({"external_location": "'/tmp/sales3.xlsx'"}))
        mock_read.assert_called_once_with(pathlib.Path("/tmp/sales3.xlsx"), sheet_name=0)

    @pytest.mark.parametrize("should_fail", [False, True])
    @pytest.mark.parametrize("had_attr", [False, True])
    def test_header_styling_false_restores_global_formatter(
        self, tmp_path, monkeypatch, should_fail, had_attr
    ):
        if had_attr:
            monkeypatch.setattr(
                excel_formatter.ExcelFormatter, "header_style", {"bold": True}, raising=False
            )
        elif hasattr(excel_formatter.ExcelFormatter, "header_style"):
            monkeypatch.delattr(excel_formatter.ExcelFormatter, "header_style")
        sentinel = object()
        seen_styles = []
        plugin = BasePlugin.create(
            "excel",
            config={"output": {"file": str(tmp_path / "out.xlsx"), "header_styling": False}},
        )
        target = TargetConfig(relation=Mock(identifier="report"), column_list=[], config={})
        monkeypatch.setattr(
            excel_plugin.pd_utils, "target_to_df", lambda _: pandas.DataFrame({"a": [1]})
        )
        monkeypatch.setattr(excel_plugin.pd, "ExcelWriter", Mock())

        def fake_to_excel(frame, writer, **kwargs):
            seen_styles.append(getattr(excel_formatter.ExcelFormatter, "header_style", sentinel))
            if should_fail:
                raise RuntimeError("boom")

        monkeypatch.setattr(pandas.DataFrame, "to_excel", fake_to_excel)

        if should_fail:
            with pytest.raises(RuntimeError, match="boom"):
                plugin.store(target)
        else:
            plugin.store(target)

        assert seen_styles == [None]
        if had_attr:
            assert excel_formatter.ExcelFormatter.header_style == {"bold": True}
        else:
            assert not hasattr(excel_formatter.ExcelFormatter, "header_style")

    def test_concurrent_store_calls_serialize_writer_access(self, tmp_path, monkeypatch):
        plugin = BasePlugin.create(
            "excel",
            config={"output": {"file": str(tmp_path / "out.xlsx"), "lazy_close": False}},
        )
        monkeypatch.setattr(
            excel_plugin.pd_utils, "target_to_df", lambda _: pandas.DataFrame({"a": [1]})
        )
        monkeypatch.setattr(excel_plugin.pd, "ExcelWriter", Mock())

        active = 0
        max_active = 0
        counter_lock = threading.Lock()
        errors = []

        def fake_to_excel(frame, writer, **kwargs):
            nonlocal active, max_active
            with counter_lock:
                active += 1
                max_active = max(max_active, active)
            time.sleep(0.02)
            with counter_lock:
                active -= 1

        monkeypatch.setattr(pandas.DataFrame, "to_excel", fake_to_excel)

        def run(sheet):
            try:
                plugin.store(
                    TargetConfig(relation=Mock(identifier=sheet), column_list=[], config={})
                )
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=run, args=(f"s{i}",)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors
        assert max_active == 1


class TestIcebergPluginHardening:
    def test_initialize_does_not_mutate_plugin_config(self, monkeypatch):
        mock_load = Mock(return_value=Mock())
        monkeypatch.setattr(iceberg_plugin.pyiceberg.catalog, "load_catalog", mock_load)
        plugin_config = {"catalog": "glue", "region": "us-east-1"}

        BasePlugin.create("iceberg", config=plugin_config)

        assert plugin_config == {"catalog": "glue", "region": "us-east-1"}
        mock_load.assert_called_once_with("glue", region="us-east-1")

    def test_missing_catalog_raises_dbt_runtime_error(self):
        with pytest.raises(DbtRuntimeError, match="catalog"):
            BasePlugin.create("iceberg", config={})


class TestSqlalchemyPluginHardening:
    def test_initialize_does_not_mutate_plugin_config(self, monkeypatch):
        mock_engine = Mock()
        mock_create_engine = Mock(return_value=mock_engine)
        monkeypatch.setattr(sqlalchemy_plugin, "create_engine", mock_create_engine)
        plugin_config = {"connection_url": "sqlite:///:memory:", "echo": False}

        plugin = BasePlugin.create("sqlalchemy", config=plugin_config)

        assert plugin_config == {"connection_url": "sqlite:///:memory:", "echo": False}
        mock_create_engine.assert_called_once_with("sqlite:///:memory:", echo=False)
        del plugin

    def test_missing_connection_url_raises_dbt_runtime_error(self):
        with pytest.raises(DbtRuntimeError, match="connection_url"):
            BasePlugin.create("sqlalchemy", config={})

    def test_store_without_identifier_raises_dbt_runtime_error(self, monkeypatch):
        monkeypatch.setattr(sqlalchemy_plugin, "create_engine", Mock())
        monkeypatch.setattr(
            sqlalchemy_plugin.pd_utils, "target_to_df", lambda _: pandas.DataFrame({"a": [1]})
        )
        plugin = BasePlugin.create("sqlalchemy", config={"connection_url": "sqlite:///:memory:"})
        target = TargetConfig(relation=Mock(identifier=None), column_list=[], config={})

        with pytest.raises(DbtRuntimeError, match="identifier"):
            plugin.store(target)


class TestGSheetPluginHardening:
    def _make_plugin(self, monkeypatch, values):
        sheet = Mock()
        sheet.get.return_value = values
        doc = Mock(sheet1=sheet)
        client = Mock()
        client.open_by_key.return_value = doc
        monkeypatch.setattr(gsheet_plugin.GSheetConfig, "client", lambda self: client)
        return BasePlugin.create("gsheet", config={"method": "oauth"})

    def test_empty_range_without_headers_returns_empty_dataframe(self, monkeypatch):
        plugin = self._make_plugin(monkeypatch, [])
        df = plugin.load(_source_config({"key": "sheet-id", "range": "A1:B10"}))
        assert df.empty
        assert list(df.columns) == []

    def test_empty_range_with_headers_returns_empty_dataframe_with_columns(self, monkeypatch):
        plugin = self._make_plugin(monkeypatch, [])
        df = plugin.load(
            _source_config({"key": "sheet-id", "range": "A1:B10", "headers": ["id", "name"]})
        )
        assert df.empty
        assert list(df.columns) == ["id", "name"]

    def test_non_empty_range_uses_first_row_as_header(self, monkeypatch):
        plugin = self._make_plugin(monkeypatch, [["id", "name"], [1, "alice"]])
        df = plugin.load(_source_config({"key": "sheet-id", "range": "A1:B2"}))
        assert df.to_dict(orient="records") == [{"id": 1, "name": "alice"}]
