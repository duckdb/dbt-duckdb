from typing import Any

import pandas as pd

from ..utils import TargetConfig


def _relation_to_df(cursor: Any, relation: Any) -> pd.DataFrame:
    rel = cursor.sql(f"SELECT * FROM {relation}")
    try:
        import pyarrow as pa
    except ImportError:
        return rel.df()

    nullable_ints = {
        pa.int8(): pd.Int8Dtype(),
        pa.int16(): pd.Int16Dtype(),
        pa.int32(): pd.Int32Dtype(),
        pa.int64(): pd.Int64Dtype(),
        pa.uint8(): pd.Int16Dtype(),
        pa.uint16(): pd.Int32Dtype(),
        pa.uint32(): pd.Int64Dtype(),
    }
    to_arrow = getattr(rel, "to_arrow_table", None) or rel.fetch_arrow_table
    table = to_arrow()
    return table.to_pandas(types_mapper=nullable_ints.get)


def target_to_df(target_config: TargetConfig) -> pd.DataFrame:
    """Load a dataframe from a target config.

    When called inside a dbt run, reads directly from the DuckDB view that dbt
    created for the external model so DuckDB's format, CSV, partition, and
    sentinel-filtering semantics are preserved without re-parsing files.
    """
    if target_config._cursor_factory is not None:
        with target_config._cursor_factory() as cursor:
            return _relation_to_df(cursor, target_config.relation)

    location = target_config.location
    if location is None:
        raise Exception("Target config does not have a location")
    if location.format == "csv":
        df = pd.read_csv(location.path)
        if target_config.wrote_sentinel:
            df = df.iloc[0:0]
    elif location.format == "parquet":
        df = pd.read_parquet(location.path)
        if target_config.wrote_sentinel:
            df = df[df.notna().any(axis=1)].reset_index(drop=True)
    else:
        raise Exception(f"Unsupported format: {location.format}")
    return df
