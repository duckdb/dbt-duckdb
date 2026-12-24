import pytest

from dbt.adapters.duckdb.column import DuckDBColumn

# Test cases for is_float method
@pytest.mark.parametrize("dtype, expected", [
    ("real", True),
    ("float", True),
    ("float4", True),
    ("float8", True),
    ("double", True),
    ("double precision", True),
    ("integer", False),
    ("string", False),
    ("bigint", False)
])
def test_is_float(dtype, expected):
    column = DuckDBColumn(column="float_test", dtype=dtype)
    assert column.is_float() == expected

# Test cases for is_integer method
@pytest.mark.parametrize("dtype, expected", [
    ("tinyint", True),
    ("smallint", True),
    ("integer", True),
    ("bigint", True),
    ("hugeint", True),
    ("utinyint", True),
    ("usmallint", True),
    ("uinteger", True),
    ("ubigint", True),
    ("uhugeint", True),
    ("int1", True),
    ("int2", True),
    ("int4", True),
    ("int8", True),
    ("int16", True),
    ("int32", True),
    ("int64", True),
    ("int128", True),
    ("uint8", True),
    ("uint16", True),
    ("uint32", True),
    ("uint64", True),
    ("uint128", True),
    ("short", True),
    ("int", True),
    ("signed", True),
    ("long", True),
    ("float", False),
    ("string", False),
    ("double", False)
])
def test_is_integer(dtype, expected):
    column = DuckDBColumn(column="integer_test", dtype=dtype)
    assert column.is_integer() == expected

# Test cases for is_numeric method
@pytest.mark.parametrize("dtype, expected", [
    ("DECIMAL(18,3)", True),
    ("decimal(10, 2)", True),
    ("NUMERIC(38,0)", True),
    ("decimal", True),
    ("numeric", True),
    ("dec", True),
    ("DEC(10, 2)", True),
    ("DECIMAL(18,3)[]", False),
    ("DECIMAL(18,3)[3]", False),
    ("STRUCT(a DECIMAL(18,3))", False),
    ("MAP(VARCHAR, DECIMAL(18,3))", False),
    ("INTEGER", False),
    ("DOUBLE", False),
    ("VARCHAR", False),
])
def test_is_numeric(dtype, expected):
    column = DuckDBColumn(column="numeric_test", dtype=dtype)
    assert column.is_numeric() == expected
    assert column.is_number() == (expected or dtype in ("INTEGER", "DOUBLE"))

@pytest.mark.parametrize("dtype", ["DECIMAL(18,3)", "decimal(10, 2)", "NUMERIC", "DECIMAL(18,3)[]"])
def test_decimal_data_type_is_unchanged(dtype):
    assert DuckDBColumn(column="numeric_test", dtype=dtype).data_type == dtype

@pytest.mark.parametrize("dtype, expected", [
    ("DECIMAL(18,3)", "DECIMAL(18,3)"),  # as in information_schema.columns
    ("DECIMAL", "DECIMAL(18,3)"),
])
def test_decimal_precision_is_not_repeated(dtype, expected):
    column = DuckDBColumn("numeric_test", dtype, numeric_precision=18, numeric_scale=3)
    assert column.data_type == expected

@pytest.mark.parametrize("dtype, expected", [
    ("VARCHAR", True),
    ("varchar(255)", True),
    ("STRING", True),
    ("TEXT", True),
    ("CHAR(10)", True),
    ("BPCHAR", True),
    ("NVARCHAR", True),
    ("CHARACTER VARYING", True),
    ("VARCHAR[]", False),
    ("INTEGER", False),
    ("DECIMAL(10,2)", False),
])
def test_is_string(dtype, expected):
    column = DuckDBColumn(column="string_test", dtype=dtype)
    assert column.is_string() == expected


# Test cases for is_struct method
@pytest.mark.parametrize("dtype, expected", [
    ("struct(a integer, b varchar)", True),
    ("struct(a integer)", True),
    ("STRUCT(a integer, b varchar)", True),
    ("integer", False),
    ("varchar", False),
])
def test_is_struct(dtype, expected):
    column = DuckDBColumn(column="struct_test", dtype=dtype)
    assert column.is_struct() == expected

# Test cases for flatten method
def test_flatten_simple_struct():
    column = DuckDBColumn(column="struct_test", dtype="struct(a integer, b varchar)")
    flattened = column.flatten()
    assert len(flattened) == 2
    assert flattened[0].column == "struct_test.a"
    assert flattened[0].dtype == "INTEGER"
    assert flattened[1].column == "struct_test.b"
    assert flattened[1].dtype == "VARCHAR"

def test_flatten_nested_struct():
    column = DuckDBColumn(column="struct_test", dtype="struct(a integer, b struct(c integer, d varchar))")
    flattened = column.flatten()
    assert len(flattened) == 3
    assert flattened[0].column == "struct_test.a"
    assert flattened[0].dtype == "INTEGER"
    assert flattened[1].column == "struct_test.b.c"
    assert flattened[1].dtype == "INTEGER"
    assert flattened[2].column == "struct_test.b.d"
    assert flattened[2].dtype == "VARCHAR"

def test_flatten_non_struct():
    column = DuckDBColumn(column="integer_test", dtype="integer")
    flattened = column.flatten()
    assert len(flattened) == 1
    assert flattened[0].column == "integer_test"
    assert flattened[0].dtype == "integer"

@pytest.mark.parametrize("dtype, expected", [
    # quoted field names may contain spaces, commas and reserved words
    (
        'STRUCT("first name" VARCHAR, age INTEGER)',
        [("struct_test.first name", "VARCHAR"), ("struct_test.age", "INTEGER")],
    ),
    (
        'STRUCT("a,b" INTEGER, c VARCHAR)',
        [("struct_test.a,b", "INTEGER"), ("struct_test.c", "VARCHAR")],
    ),
    ('STRUCT("order" INTEGER)', [("struct_test.order", "INTEGER")]),
    # an embedded double quote is doubled inside the quoted name
    ('STRUCT("a""b" INTEGER)', [('struct_test.a"b', "INTEGER")]),
    # parameterized types keep their own commas
    (
        'STRUCT("x, y" DECIMAL(10,2), z DECIMAL(10, 2))',
        [("struct_test.x, y", "DECIMAL(10,2)"), ("struct_test.z", "DECIMAL(10,2)")],
    ),
    # a quoted field name holding a nested struct is still flattened
    (
        'STRUCT("outer field" STRUCT("inner field" INTEGER, b VARCHAR), c BOOLEAN)',
        [
            ("struct_test.outer field.inner field", "INTEGER"),
            ("struct_test.outer field.b", "VARCHAR"),
            ("struct_test.c", "BOOLEAN"),
        ],
    ),
    # quoted parentheses must not affect nesting depth
    ('STRUCT("f(" INTEGER, b VARCHAR)', [("struct_test.f(", "INTEGER"), ("struct_test.b", "VARCHAR")]),
])
def test_flatten_quoted_struct_field_names(dtype, expected):
    column = DuckDBColumn(column="struct_test", dtype=dtype)
    flattened = column.flatten()
    assert [(c.column, c.dtype) for c in flattened] == expected


@pytest.mark.parametrize("dtype, expected", [
    # a list of structs is a list, not a struct
    ("STRUCT(a INTEGER, b VARCHAR)[]", [("struct_test", "STRUCT(a INTEGER, b VARCHAR)[]")]),
    # a type DuckDB cannot resolve on its own is left as one column
    ("STRUCT(a mood, b INTEGER)", [("struct_test", "STRUCT(a mood, b INTEGER)")]),
    ("STRUCT(a INTEGER", [("struct_test", "STRUCT(a INTEGER")]),
    # non-struct children keep their own type, commas included
    (
        "STRUCT(m MAP(VARCHAR, INTEGER), l STRUCT(x INTEGER)[])",
        [("struct_test.m", "MAP(VARCHAR, INTEGER)"), ("struct_test.l", "STRUCT(x INTEGER)[]")],
    ),
])
def test_flatten_leaves_non_struct_types_whole(dtype, expected):
    column = DuckDBColumn(column="struct_test", dtype=dtype)
    assert [(c.column, c.dtype) for c in column.flatten()] == expected
