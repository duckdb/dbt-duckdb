from typing import Any
from typing import Dict
from typing import List

import pandas as pd

from ..utils import is_false_option
from ..utils import TargetConfig
from ..utils import unquote_sql_string

_INT64_TYPES = frozenset(
    {"tinyint", "smallint", "integer", "bigint", "utinyint", "usmallint", "uinteger"}
)


def _unquote(value: Any) -> Any:
    return unquote_sql_string(value) if isinstance(value, str) else value


def _csv_read_kwargs(target_config: TargetConfig) -> Dict[str, Any]:
    """The pandas.read_csv arguments that match the model's CSV write options."""
    config = target_config.config
    options = {str(k).lower(): _unquote(v) for k, v in (config.get("options") or {}).items()}
    if config.get("delimiter"):
        # legacy top-level write option, which takes precedence over options
        options["delimiter"] = _unquote(config.get("delimiter"))

    # read text columns as text, or pandas turns values such as '00501' into numbers,
    # and integer columns as nullable integers, or it turns those with NULLs into floats
    dtypes: Dict[str, Any] = {c.column: str for c in target_config.column_list if c.is_string()}
    dtypes.update(dict.fromkeys(_int64_columns(target_config), "Int64"))
    kwargs: Dict[str, Any] = {"dtype": dtypes}
    for key in ("delimiter", "delim", "sep"):
        if options.get(key):
            kwargs["sep"] = options[key]
            break
    if is_false_option(options.get("header", True)):
        kwargs["header"] = None
        kwargs["names"] = [c.column for c in target_config.column_list]
    null_string = options.get("nullstr", options.get("null"))
    if null_string not in (None, ""):
        kwargs["na_values"] = [str(null_string)]
    quote = options.get("quote")
    if quote:
        kwargs["quotechar"] = quote
    effective_quote = quote or '"'
    escape = options.get("escape")
    if escape and escape != effective_quote:
        kwargs["escapechar"] = escape
    compression = str(options.get("compression", "auto")).lower()
    if compression in ("gzip", "zstd"):
        kwargs["compression"] = compression
    elif compression in ("none", "uncompressed"):
        kwargs["compression"] = None
    return kwargs


def _int64_columns(target_config: TargetConfig) -> List[str]:
    """The model's integer columns whose values all fit in a signed 64-bit integer."""
    return [c.column for c in target_config.column_list if c.dtype.lower() in _INT64_TYPES]


def _read_parquet(target_config: TargetConfig, path: str) -> pd.DataFrame:
    """Read a Parquet output, keeping the exact values of integer columns with NULLs."""
    df = pd.read_parquet(path)
    # pandas turns an integer column with NULLs into floats, which are exact only up to 2**53
    columns = [
        c for c in _int64_columns(target_config) if c in df and pd.api.types.is_float_dtype(df[c])
    ]
    if columns:
        integers = pd.read_parquet(path, columns=columns, dtype_backend="numpy_nullable")
        df[columns] = integers[columns]
    return df


def target_to_df(target_config: TargetConfig) -> pd.DataFrame:
    """Load a dataframe from a target config."""
    location = target_config.location
    if location is None:
        raise Exception("Target config does not have a location")
    if location.format == "csv":
        df = pd.read_csv(location.path, **_csv_read_kwargs(target_config))
        if target_config.wrote_sentinel:
            # the file holds only the row of NULLs written for a model that returned no rows
            df = df.iloc[0:0]
    elif location.format == "parquet":
        df = _read_parquet(target_config, location.path)
        if target_config.wrote_sentinel:
            # the row of NULLs is in a directory that can keep older files beside it, as
            # with append: drop only rows that are NULL in every column, as the model's
            # view does
            df = df[df.notna().any(axis=1)].reset_index(drop=True)
    else:
        raise Exception(f"Unsupported format: {location.format}")
    return df
