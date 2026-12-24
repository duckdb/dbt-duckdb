import json
import os
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any
from typing import Dict
from typing import List
from typing import Mapping
from typing import Optional
from typing import Sequence
from typing import TYPE_CHECKING

from dbt_common.exceptions import CompilationError

from dbt.adapters.base.column import Column as BaseColumn
from dbt.adapters.duckdb.utils import escape_sql_string
from dbt.adapters.duckdb.utils import is_false_option
from dbt.adapters.duckdb.utils import is_quoted_sql_string
from dbt.adapters.duckdb.utils import normalize_options
from dbt.adapters.duckdb.utils import unquote_sql_string
from dbt.adapters.duckdb.utils import validate_sql_identifier

if TYPE_CHECKING:
    import agate

ALLOWED_EXTERNAL_FORMATS = ("csv", "parquet", "json")

# The extension DuckDB appends to each CSV or JSON file it writes with this
# compression; Parquet files compress internally and keep their extension.
_COMPRESSION_EXTENSIONS = {"gzip": ".gz", "zstd": ".zst"}
_EXTENSION_COMPRESSIONS = {ext: name for name, ext in _COMPRESSION_EXTENSIONS.items()}

# COPY options whose values should be quoted as SQL string literals when not already quoted.
_QUOTED_WRITE_OPTIONS = frozenset(
    {"delimiter", "delim", "sep", "quote", "escape", "null", "nullstr"}
)

# read option -> the spellings COPY and the readers accept for it
_DATE_READ_OPTION_ALIASES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("dateformat", ("dateformat", "date_format")),
    ("timestampformat", ("timestampformat", "timestamp_format")),
)
_CSV_READ_OPTION_ALIASES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("delim", ("delimiter", "delim", "sep")),
    *_DATE_READ_OPTION_ALIASES,
    ("quote", ("quote",)),
    ("escape", ("escape",)),
)


def _partition_columns(options: Mapping[str, Any]) -> set[str]:
    """The lower-cased names of the columns in the partition_by write option."""
    partition_by = str(options.get("partition_by") or "").strip("() ")
    return {c.strip().strip('"').lower() for c in partition_by.split(",") if c.strip()}


def _per_thread_output(options: Mapping[str, Any]) -> bool:
    """Whether a model is written as a directory of files, to be read back
    through a glob, rather than as a single file at its location.

    DuckDB splits output into a directory when `per_thread_output` is true, or
    when `file_size_bytes` or `row_groups_per_file` is set (regardless of
    whether `per_thread_output` is omitted or false). Option values arrive
    rendered as strings, so a false value is "False", "false", "'false'" or "0".
    """
    if options.get("file_size_bytes") or options.get("row_groups_per_file"):
        return True
    value = options.get("per_thread_output")
    if not value:
        return False
    return not is_false_option(value)


def _file_extension(options: Mapping[str, Any]) -> str:
    """The extension of the files a partitioned or per-thread COPY writes."""
    file_format = str(options.get("format", "parquet")).lower()
    extension = str(options.get("file_extension") or file_format).lstrip(".")
    if file_format in {"csv", "json"}:
        compression = unquote_sql_string(options.get("compression", "")).strip('"').lower()
        suffix = _COMPRESSION_EXTENSIONS.get(compression, "")
        if suffix and not extension.endswith(suffix):
            extension += suffix
    return "." + extension


def _read_defaults(
    write_options: Mapping[str, Any],
    read_options: Mapping[str, Any],
    option_aliases: tuple[tuple[str, tuple[str, ...]], ...],
) -> Dict[str, str]:
    """Reuse the given write options when the reader does not override them."""
    read_keys = {str(key).lower() for key in read_options}
    defaults: Dict[str, str] = {}
    for read_key, aliases in option_aliases:
        if read_keys.intersection(aliases):
            continue
        value = next((write_options[key] for key in aliases if key in write_options), None)
        if value is None:
            continue
        defaults[read_key] = unquote_sql_string(value)
    return defaults


def _csv_null_string(options: Mapping[str, Any]) -> Optional[str]:
    """The string a CSV external model's NULLs were written as, from its `null`
    (or `nullstr`) write option, or None when they were written as empty fields.
    """
    value = options.get("nullstr", options.get("null"))
    if value is None:
        return None
    unquoted = unquote_sql_string(value)
    return unquoted or None


def _csv_read_names(
    options: Mapping[str, Any], column_names: Sequence[str]
) -> Optional[List[str]]:
    """The column names to read a CSV external model back under when its files
    were written without a header row, or None when they have one.
    """
    if not is_false_option(options.get("header", True)):
        return None
    if not is_false_option(options.get("write_partition_columns", False)):
        return list(column_names)
    partition_cols = _partition_columns(options)
    return [c for c in column_names if c.lower() not in partition_cols]


def _hive_types(
    partition_types: Mapping[str, str], read_options: Mapping[str, Any]
) -> Optional[Dict[str, str]]:
    """The hive_types to read an external model's partition columns back with,
    or None when there are none to pass.
    """
    if not partition_types:
        return None
    if "hive_types" in read_options or "hive_types_autocast" in read_options:
        return None
    if "hive_partitioning" in read_options and is_false_option(read_options["hive_partitioning"]):
        return None
    return dict(partition_types)


@dataclass(frozen=True)
class ExternalModelPlan:
    """Resolved write and read plan for an external materialization."""

    write_location: str
    write_options: str
    read_location: str
    format: str
    is_partitioned: bool
    options: Mapping[str, Any]
    read_options: Mapping[str, Any]

    @property
    def write_options_with_return_files(self) -> str:
        """Write options with `return_files true` added unless already requested."""
        if "return_files" in self.options or "return_stats" in self.options:
            return self.write_options
        return f"{self.write_options}, return_files true"

    def partition_types(self, columns: Sequence[Any]) -> Dict[str, str]:
        """The partition columns of this external model and the types the model gave them."""
        partition_cols = _partition_columns(self.options)
        return {c.column: c.dtype for c in columns if c.column.lower() in partition_cols}

    def view_columns_sql(self, relation: Any) -> str:
        """Render the `duckdb_columns()` query for an existing view relation.

        Reads column metadata without `DESCRIBE`, which re-binds the view and
        fails when backing files were moved or deleted before replacement.
        """
        db = escape_sql_string(relation.database or "")
        schema = escape_sql_string(relation.schema or "")
        ident = escape_sql_string(relation.identifier or "")
        return (
            "select column_name, data_type from duckdb_columns() "
            f"where lower(database_name) = lower('{db}') "
            f"and lower(schema_name) = lower('{schema}') "
            f"and lower(table_name) = lower('{ident}') "
            "order by column_index"
        )

    def upstream_partition_types(
        self,
        yaml_columns: Optional[Mapping[str, Any]],
        existing_columns: Sequence[Any] = (),
    ) -> Dict[str, str]:
        """Resolve partition column types for an unselected upstream external model.

        YAML column ``data_type`` overrides types read from an existing upstream
        view; columns not listed in ``partition_by`` are ignored. Explicit
        ``hive_types`` in read options take precedence inside ``_hive_types``.
        """
        partition_cols = _partition_columns(self.options)
        if not partition_cols:
            return {}
        by_lower: Dict[str, tuple[str, str]] = {}
        for col in existing_columns or ():
            if isinstance(col, tuple) and len(col) == 2:
                col_name, col_dtype = col
            else:
                col_name = getattr(col, "column", None)
                col_dtype = getattr(col, "dtype", None)
            if (
                isinstance(col_name, str)
                and col_name.lower() in partition_cols
                and isinstance(col_dtype, str)
                and col_dtype.strip()
            ):
                by_lower[col_name.lower()] = (col_name, col_dtype.strip())
        for key, col in (yaml_columns or {}).items():
            if isinstance(col, Mapping):
                col_name = col.get("name") or key
                col_dtype = col.get("data_type")
            else:
                col_name = getattr(col, "name", key)
                col_dtype = getattr(col, "data_type", None)
            if (
                isinstance(col_name, str)
                and col_name.lower() in partition_cols
                and isinstance(col_dtype, str)
                and col_dtype.strip()
            ):
                by_lower[col_name.lower()] = (col_name, col_dtype.strip())
        return {name: dtype for name, dtype in by_lower.values()}

    def read_sql(
        self,
        columns: Optional[Sequence[Any]] = None,
        location: Optional[str] = None,
        include_hive_types: bool = True,
        partition_types: Optional[Mapping[str, str]] = None,
    ) -> str:
        """Render the `read_csv`/`read_json`/`read_parquet` SQL expression for this model."""
        target_location = location if location is not None else self.read_location
        columns = columns or []
        column_names = [c.column if hasattr(c, "column") else str(c) for c in columns]

        read_options = dict(self.read_options)

        resolved_partition_types = (
            partition_types
            if partition_types is not None
            else (self.partition_types(columns) if columns else {})
        )
        hive_types = (
            _hive_types(resolved_partition_types, read_options)
            if include_hive_types and resolved_partition_types
            else None
        )

        read_names: Optional[List[str]] = None
        if self.format == "csv":
            headerless_names = _csv_read_names(self.options, column_names)
            if headerless_names is not None and "header" not in read_options:
                read_options["header"] = False
                if not any(k in read_options for k in ("names", "column_names", "columns")):
                    read_names = headerless_names

        parts = [f"'{escape_sql_string(target_location)}'"]
        for key, value in read_options.items():
            validate_sql_identifier(key, context="read option", error_cls=CompilationError)
            if isinstance(value, str):
                parts.append(f"{key}='{escape_sql_string(value)}'")
            else:
                parts.append(f"{key}={value}")

        if read_names:
            quoted_names = ", ".join(f"'{escape_sql_string(name)}'" for name in read_names)
            parts.append(f"names=[{quoted_names}]")

        if hive_types:
            entries = ", ".join(
                f"'{escape_sql_string(name)}': '{escape_sql_string(dtype)}'"
                for name, dtype in hive_types.items()
            )
            parts.append(f"hive_types={{{entries}}}")

        return f"read_{self.format}({', '.join(parts)})"

    @staticmethod
    def first_written_file(copy_result: "agate.Table") -> Optional[str]:
        """A file the COPY of an external model wrote, from its return_files result,
        or None when the COPY did not report its files.
        """
        if "Files" not in copy_result.column_names or not copy_result.rows:
            return None
        files = copy_result.rows[0]["Files"]
        # dbt hands a list value over as a JSON string
        if isinstance(files, str):
            files = json.loads(files)
        return files[0] if files else None

    def store_columns(
        self,
        view_columns: Sequence[BaseColumn],
        written_columns: Sequence[BaseColumn],
    ) -> List[BaseColumn]:
        """The columns a plugin gets for an external model read back through a glob.

        The view has the columns of the first file the glob returns, which an older
        run may have written. The list is the view's columns, without the ones a
        file of this run no longer has, followed by the ones it gained. The
        partition columns come from the hive paths and stay as the view has them.
        """
        partition_cols = _partition_columns(self.options)
        written = {c.column.lower() for c in written_columns} | partition_cols
        seen = {c.column.lower() for c in view_columns} | partition_cols
        kept = [c for c in view_columns if c.column.lower() in written]
        gained = [c for c in written_columns if c.column.lower() not in seen]
        return kept + gained


def build_external_plan(
    write_location: str,
    rendered_options: Optional[Mapping[str, Any]] = None,
    *,
    format_override: Optional[Any] = None,
    delimiter_override: Optional[Any] = None,
    csv_read_options: Optional[Mapping[str, Any]] = None,
    json_read_options: Optional[Mapping[str, Any]] = None,
    parquet_read_options: Optional[Mapping[str, Any]] = None,
) -> ExternalModelPlan:
    """Normalize external model options and compute the write/read plan without mutating inputs."""
    options = normalize_options(
        rendered_options, error_cls=CompilationError, context="write option"
    )

    # Legacy top-level write options take precedence regardless of key casing in options.
    if format_override:
        options["format"] = format_override
    if delimiter_override:
        options["delimiter"] = delimiter_override

    if "format" not in options:
        root, ext = os.path.splitext(write_location)
        # DuckDB infers compression from a trailing .gz/.zst, so the format
        # comes from the extension before it (e.g. "data.csv.gz").
        compression = _EXTENSION_COMPRESSIONS.get(ext.lower())
        if compression:
            ext = os.path.splitext(root)[1]
        ext = ext.lower()
        if ext:
            options["format"] = ext[1:]
            # DuckDB's own inference is case-sensitive, so "data.CSV.GZ"
            # would otherwise be written uncompressed.
            if compression and "compression" not in options:
                options["compression"] = compression
        elif any(k in options for k in ("delimiter", "delim", "sep")):
            options["format"] = "csv"
        else:
            options["format"] = "parquet"

    if str(options["format"]).lower() == "csv" and "header" not in options:
        options["header"] = 1

    if "partition_by" in options:
        v = options["partition_by"]
        if "," in v and not v.startswith("("):
            options["partition_by"] = f"({v})"

    write_parts: List[str] = []
    for k, v in options.items():
        validate_sql_identifier(k, context="write option", error_cls=CompilationError)
        # String values are quoted here unless given as a properly quoted SQL literal,
        # as in options={"null": "'NA'"}; a lone "'" or unescaped interior quote is escaped.
        v_str = str(v)
        if k in _QUOTED_WRITE_OPTIONS and not is_quoted_sql_string(v_str):
            write_parts.append(f"{k} '{escape_sql_string(v_str)}'")
        else:
            write_parts.append(f"{k} {v}")
    write_options_sql = ", ".join(write_parts)

    # Validate explicit top-level format; otherwise coerce inferred format to a supported reader.
    if format_override:
        read_format = str(format_override).lower()
        if read_format not in ALLOWED_EXTERNAL_FORMATS:
            raise CompilationError(
                f"Invalid format: {read_format}. Allowed formats are: "
                f"{', '.join(ALLOWED_EXTERNAL_FORMATS)}"
            )
    else:
        inferred = str(options["format"]).lower()
        read_format = inferred if inferred in ALLOWED_EXTERNAL_FORMATS else "parquet"

    if options.get("partition_by") or _per_thread_output(options):
        globs = [write_location, "*"]
        if options.get("partition_by"):
            partition_by = str(options.get("partition_by"))
            globs.extend(["*"] * len(partition_by.split(",")))
        read_location = "/".join(globs) + _file_extension(options)
    else:
        read_location = write_location

    if read_format == "json":
        raw_read_opts: Mapping[str, Any] = (
            {"auto_detect": True} if json_read_options is None else json_read_options
        )
        read_options = normalize_options(
            raw_read_opts, error_cls=CompilationError, context="read option"
        )
        read_options.update(_read_defaults(options, read_options, _DATE_READ_OPTION_ALIASES))
    elif read_format == "csv":
        raw_read_opts = {"auto_detect": True} if csv_read_options is None else csv_read_options
        read_options = normalize_options(
            raw_read_opts, error_cls=CompilationError, context="read option"
        )
        read_options.update(_read_defaults(options, read_options, _CSV_READ_OPTION_ALIASES))
    else:
        raw_read_opts = (
            {"union_by_name": False} if parquet_read_options is None else parquet_read_options
        )
        read_options = normalize_options(
            raw_read_opts, error_cls=CompilationError, context="read option"
        )

    if read_format == "csv" and "nullstr" not in read_options:
        null_string = _csv_null_string(options)
        if null_string is not None:
            read_options["nullstr"] = null_string

    if (
        read_format != "parquet"
        and options.get("compression")
        and "compression" not in read_options
    ):
        read_options["compression"] = unquote_sql_string(options["compression"])

    return ExternalModelPlan(
        write_location=write_location,
        write_options=write_options_sql,
        read_location=read_location,
        format=read_format,
        is_partitioned=read_location != write_location,
        options=MappingProxyType(options),
        read_options=MappingProxyType(read_options),
    )
