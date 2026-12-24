import pathlib
from threading import Lock
from typing import Any
from typing import Dict
from urllib.parse import urlparse

import pandas as pd
from dbt_common.exceptions import DbtRuntimeError
from pandas.io.formats import excel

from . import BasePlugin
from . import pd_utils
from ..utils import SourceConfig
from ..utils import TargetConfig
from dbt.adapters.events.logging import AdapterLogger

logger = AdapterLogger("DuckDB")

_S3_SCHEMES = frozenset({"s3", "s3a", "s3n"})
# ExcelFormatter.header_style is a process-global class attribute on pandas < 3.0,
# so serialize all to_excel() calls across plugin instances while overriding it.
_HEADER_STYLE_LOCK = Lock()


def _is_s3_path(path: Any) -> bool:
    return isinstance(path, str) and urlparse(path.strip("'")).scheme.lower() in _S3_SCHEMES


class Plugin(BasePlugin):
    def initialize(self, plugin_config: Dict[str, Any]):
        self._config = plugin_config
        self._excel_writer_lock = Lock()

        if "output" in plugin_config:
            output = plugin_config["output"]
            if not isinstance(output, dict) or "file" not in output:
                raise DbtRuntimeError(
                    "The excel plugin 'output' configuration must be a dict containing 'file'."
                )

        # Scope S3 credentials to storage_options instead of mutating os.environ
        self._storage_options: Dict[str, Any] = {}
        if "s3_access_key_id" in plugin_config:
            self._storage_options["key"] = plugin_config["s3_access_key_id"]
        if "s3_secret_access_key" in plugin_config:
            self._storage_options["secret"] = plugin_config["s3_secret_access_key"]
        if "s3_region" in plugin_config:
            self._storage_options["client_kwargs"] = {"region_name": plugin_config["s3_region"]}

    def load(self, source_config: SourceConfig):
        ext_location = source_config["external_location"]
        ext_location = ext_location.format(**source_config.as_dict())
        unquoted = ext_location.strip("'")
        is_s3 = _is_s3_path(unquoted)
        source_location: Any = unquoted if is_s3 else pathlib.Path(unquoted)
        sheet_name = source_config.get("sheet_name", 0)
        read_kwargs: Dict[str, Any] = {"sheet_name": sheet_name}
        if is_s3 and self._storage_options:
            read_kwargs["storage_options"] = dict(self._storage_options)
        return pd.read_excel(source_location, **read_kwargs)

    def store(self, target_config: TargetConfig):
        if "output" not in self._config:
            raise DbtRuntimeError(
                "The excel plugin requires an 'output' configuration with a 'file' path to store models."
            )
        plugin_output_config = self._config["output"]

        target_output_config: Dict[str, Any] = {
            **plugin_output_config,
            **target_config.config.get("overrides", {}),
        }

        if "sheet_name" not in target_output_config:
            # Excel sheet name is limited to 31 characters
            sheet_name = (target_config.relation.identifier or "Sheet1")[0:31]
            target_output_config["sheet_name"] = sheet_name

        df = pd_utils.target_to_df(target_config)
        if (
            target_output_config.get("skip_empty_sheet", False)
            and target_config.location
            and target_config.location.path
        ):
            # Parquet readers may add Hive partition columns from the path.
            # CSV columns are read directly from the file.
            data_df = df
            if target_config.location.format == "parquet":
                target_location = target_config.location.path
                partitions = [t for t in target_location.split("/") if "=" in t]
                partition_columns = [p.split("=", 1)[0] for p in partitions]
                data_df = df.drop(columns=partition_columns, errors="ignore")
            data_df = data_df[data_df.notna().any(axis=1)]
            if data_df.shape[0] == 0:
                return

        # Serialize lazy creation, sheet writes, and close across concurrent dbt
        # threads sharing this workbook. Lock order is always writer -> header style.
        with self._excel_writer_lock:
            # Create the writer on the first instance of the call to store.
            # Instead if we instantiated the writer in the constructor
            # with mode = 'w', this would result in an existing file getting
            # overwritten. This can happen if dbt test is executed for example.
            if not hasattr(self, "_excel_writer"):
                writer_kwargs: Dict[str, Any] = {
                    "mode": plugin_output_config.get("mode", "w"),
                    "engine": plugin_output_config.get("engine", "xlsxwriter"),
                    "engine_kwargs": plugin_output_config.get("engine_kwargs", {}),
                    "date_format": plugin_output_config.get("date_format"),
                    "datetime_format": plugin_output_config.get("datetime_format"),
                }
                if _is_s3_path(plugin_output_config["file"]) and self._storage_options:
                    writer_kwargs["storage_options"] = dict(self._storage_options)
                self._excel_writer = pd.ExcelWriter(
                    plugin_output_config["file"],
                    **writer_kwargs,
                )

            disable_header_style = not plugin_output_config.get("header_styling", True)
            should_close = False
            with _HEADER_STYLE_LOCK:
                had_header_style = hasattr(excel.ExcelFormatter, "header_style")
                previous_header_style = getattr(excel.ExcelFormatter, "header_style", None)
                try:
                    if disable_header_style:
                        setattr(excel.ExcelFormatter, "header_style", None)
                    try:
                        df.to_excel(
                            self._excel_writer,
                            sheet_name=target_output_config["sheet_name"],
                            na_rep=target_output_config.get("na_rep", ""),
                            float_format=target_output_config.get("float_format", None),
                            header=target_output_config.get("header", True),
                            index=target_output_config.get("index", True),
                            merge_cells=target_output_config.get("merge_cells", True),
                            inf_rep=target_output_config.get("inf_rep", "inf"),
                        )
                        should_close = not target_output_config.get("lazy_close", True)
                    except ValueError as ve:
                        # Catches errors resembling the below & logs an appropriate message
                        # ValueError('This sheet is too large! Your sheet size is: 1100000, 1 Max sheet size is: 1048576, 16384')
                        if str(ve).startswith(
                            "This sheet is too large"
                        ) and target_output_config.get("ignore_sheet_too_large", False):
                            pd.DataFrame(
                                [
                                    {
                                        "Error": target_output_config.get(
                                            "ignore_sheet_too_large_error", str(ve)
                                        )
                                    }
                                ]
                            ).to_excel(
                                self._excel_writer,
                                sheet_name=target_output_config["sheet_name"],
                                index=False,
                            )
                        else:
                            raise ve
                finally:
                    if disable_header_style:
                        if had_header_style:
                            setattr(excel.ExcelFormatter, "header_style", previous_header_style)
                        elif hasattr(excel.ExcelFormatter, "header_style"):
                            delattr(excel.ExcelFormatter, "header_style")

            if should_close:
                self._excel_writer.close()
                del self._excel_writer

    def __del__(self):
        lock = getattr(self, "_excel_writer_lock", None)
        if lock is None:
            return
        with lock:
            if hasattr(self, "_excel_writer"):
                logger.info(f"Closing {self._config['output']['file']}")
                self._excel_writer.close()
