import re
from dataclasses import dataclass
from dataclasses import field
from typing import Any
from typing import List

from .utils import parse_type
from dbt.adapters.base.column import Column

# Anchored with fullmatch, so a list such as DECIMAL(10,2)[] is not a decimal
_DECIMAL_TYPE = re.compile(r"(decimal|numeric|dec)(\s*\([\d\s,]+\))?", re.IGNORECASE)
_STRING_TYPE = re.compile(
    r"(varchar|char|bpchar|text|string|nvarchar|character varying|character)(\s*\(\s*\d+\s*\))?",
    re.IGNORECASE,
)


@dataclass
class DuckDBColumn(Column):
    fields: List["DuckDBColumn"] = field(default_factory=list)

    def __post_init__(self):
        if self.is_struct():
            self._parse_struct_fields()

    def _parse_struct_fields(self):
        # Let DuckDB parse the type, so quoted keys (spaces, commas, reserved
        # words, doubled quotes), nested structs and parameterized types such as
        # DECIMAL(10, 2) come back as (name, type) pairs. A type DuckDB cannot
        # resolve on its own, such as a user-defined ENUM, is left unflattened,
        # and so is a list of structs, STRUCT(...)[], which is not a struct.
        struct_type = parse_type(self.dtype)
        if struct_type is None or struct_type.id != "struct":
            return
        for name, child_type in struct_type.children:
            self.fields.append(DuckDBColumn(column=name, dtype=str(child_type)))

    def is_float(self):
        return self.dtype.strip().lower() in {
            # floats
            "real",
            "float",
            "float4",
            "float8",
            "double",
            "double precision",
        }

    def is_integer(self) -> bool:
        return self.dtype.strip().lower() in {
            # signed types
            "tinyint",
            "smallint",
            "integer",
            "bigint",
            "hugeint",
            # unsigned types
            "utinyint",
            "usmallint",
            "uinteger",
            "ubigint",
            "uhugeint",
            # aliases
            "int1",
            "int2",
            "int4",
            "int8",
            "int16",
            "int32",
            "int64",
            "int128",
            "uint8",
            "uint16",
            "uint32",
            "uint64",
            "uint128",
            "short",
            "int",
            "signed",
            "long",
        }

    def is_numeric(self) -> bool:
        # DuckDB reports a decimal with its precision and scale, e.g. DECIMAL(18,3),
        # which dbt's check for a bare "decimal" or "numeric" does not match
        return _DECIMAL_TYPE.fullmatch(self.dtype.strip()) is not None

    def is_string(self) -> bool:
        return _STRING_TYPE.fullmatch(self.dtype.strip()) is not None

    @classmethod
    def numeric_type(cls, dtype: str, precision: Any, scale: Any) -> str:
        # information_schema.columns has the precision and scale both in the type
        # name and in their own columns, so do not add them a second time
        if "(" in dtype:
            return dtype
        return super().numeric_type(dtype, precision, scale)

    def is_struct(self) -> bool:
        return self.dtype.lower().startswith("struct")

    def flatten(self) -> List["DuckDBColumn"]:
        if not self.fields:
            return [self]

        flat_columns: List["DuckDBColumn"] = []
        for column_field in self.fields:
            # a nested struct flattens recursively; any other field returns itself
            for nested_field in column_field.flatten():
                flat_columns.append(
                    DuckDBColumn(
                        column=f"{self.column}.{nested_field.column}",
                        dtype=nested_field.dtype,
                    )
                )
        return flat_columns
