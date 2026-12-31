from typing import Any
from typing import Dict

import pandas as pd

from ..utils import is_false_option
from ..utils import TargetConfig
from ..utils import unquote_sql_string


def _unquote(value: Any) -> Any:
    return unquote_sql_string(value) if isinstance(value, str) else value


def _csv_read_kwargs(target_config: TargetConfig) -> Dict[str, Any]:
    """The pandas.read_csv arguments that match the model's CSV write options."""
    config = target_config.config
    options = {str(k).lower(): _unquote(v) for k, v in (config.get("options") or {}).items()}
    if config.get("delimiter"):
        # legacy top-level write option, which takes precedence over options
        options["delimiter"] = _unquote(config.get("delimiter"))

    # read text columns as text, or pandas turns values such as '00501' into numbers
    kwargs: Dict[str, Any] = {
        "dtype": {c.column: str for c in target_config.column_list if c.is_string()}
    }
    for key in ("delimiter", "delim", "sep"):
        if options.get(key):
            kwargs["sep"] = options[key]
            break
    if is_false_option(options.get("header", True)):
        kwargs["header"] = None
        kwargs["names"] = [c.column for c in target_config.column_list]
    null_string = options.get("nullstr", options.get("null"))
    # pandas' default NA markers ("NA", "None", "null", ...) are real values in DuckDB's output
    nulls = [""] if null_string in (None, "") else [str(null_string)]
    kwargs["keep_default_na"] = False
    kwargs["na_values"] = {
        c.column: nulls if c.is_string() else ["", "nan", "-nan", *nulls]
        for c in target_config.column_list
    }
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
        df = pd.read_parquet(location.path)
        if target_config.wrote_sentinel:
            # the row of NULLs is in a directory that can keep older files beside it, as
            # with append: drop only rows that are NULL in every column, as the model's
            # view does
            df = df[df.notna().any(axis=1)].reset_index(drop=True)
    else:
        raise Exception(f"Unsupported format: {location.format}")
    return df
