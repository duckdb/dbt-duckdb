import re
import threading
from dataclasses import dataclass
from dataclasses import field
from typing import Any
from typing import Callable
from typing import ContextManager
from typing import Dict
from typing import List
from typing import Mapping
from typing import Optional
from typing import Sequence
from typing import Type
from urllib.parse import parse_qsl
from urllib.parse import urlencode
from urllib.parse import urlsplit
from urllib.parse import urlunsplit

import duckdb
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.base.column import Column
from dbt.adapters.base.relation import BaseRelation
from dbt.adapters.contracts.relation import RelationConfig
# TODO
# from dbt.context.providers import RuntimeConfigObject

_SQL_IDENTIFIER_PATTERN = re.compile(r"^[^\W\d][\w$]*\Z")

_SENSITIVE_KEY_MARKERS = (
    "token",
    "secret",
    "password",
    "passwd",
    "pwd",
    "api_key",
    "access_key",
    "account_key",
    "private_key",
    "connection_string",
    "credential",
    "auth",
)

_SENSITIVE_QUERY_KEYS = frozenset(
    {
        "motherduck_token",
        "token",
        "access_token",
        "password",
        "passwd",
        "pwd",
        "secret",
        "api_key",
        "key",
        "s3_secret_access_key",
        "aws_secret_access_key",
        "aws_session_token",
        "sig",
    }
)

# Matches libpq-style keyword/value password parameters:
# password=secret, password='my \'pass\'', or password='my ''pass'''
_LIBPQ_PASSWORD_PATTERN = re.compile(
    r"(\bpassword\s*=\s*)(?:'(?:''|\\'|[^'])*'|\S+)",
    re.IGNORECASE,
)

# Matches scheme://... URLs, including prefixed ones (e.g. ducklake:postgres:postgresql://...)
# and URLs embedded inside error messages.
_URL_WITH_SCHEME_PATTERN = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://[^\s\"'<>]+")

# Matches Azure connection string secret parameters:
# AccountKey=base64==; or SharedAccessSignature=sv=...&sig=...;
_AZURE_CONN_STRING_SECRET_PATTERN = re.compile(
    r"(\b(?:AccountKey|SharedAccessSignature)\s*=\s*)([^;\s]+)",
    re.IGNORECASE,
)


def escape_sql_string(value: Any) -> str:
    """Escape a config value for use inside a single-quoted DuckDB string literal."""
    return str(value).replace("'", "''")


def quote_identifier(identifier: Any) -> str:
    """Quote a SQL identifier for DuckDB, escaping embedded double quotes."""
    return '"' + str(identifier).replace('"', '""') + '"'


def _is_valid_quoted_identifier(text: str) -> bool:
    """Whether `text` is a non-empty, properly double-quoted DuckDB SQL identifier."""
    return (
        len(text) > 2
        and text[0] == text[-1] == '"'
        and "\x00" not in text
        and '"' not in text[1:-1].replace('""', "")
    )


def unquote_identifier(identifier: Any) -> str:
    """Unwrap a properly double-quoted SQL identifier, unescaping doubled quotes."""
    text = str(identifier).strip()
    if _is_valid_quoted_identifier(text):
        return text[1:-1].replace('""', '"')
    return text


def validate_sql_identifier(
    value: Any,
    *,
    context: str = "identifier",
    error_cls: Type[Exception] = DbtRuntimeError,
    allow_quoted: bool = False,
) -> str:
    """Validate that `value` is a bare SQL identifier (or double-quoted if `allow_quoted=True`)."""
    text = str(value)
    if _SQL_IDENTIFIER_PATTERN.fullmatch(text):
        return text
    if allow_quoted:
        stripped = text.strip()
        if _is_valid_quoted_identifier(stripped):
            return stripped
        raise error_cls(
            f"Invalid {context} '{text}': expected a SQL identifier containing only "
            "letters, digits, underscores, or '$', or a properly double-quoted identifier."
        )
    raise error_cls(
        f"Invalid {context} '{text}': expected a SQL identifier containing only "
        "letters, digits, underscores, or '$'."
    )


def is_quoted_sql_string(value: Any, *, allow_double: bool = False) -> bool:
    """Whether `value` is a properly quoted SQL string literal with no unescaped interior quotes."""
    s = str(value).strip()
    if len(s) < 2:
        return False
    if s[0] == s[-1] == "'":
        return "'" not in s[1:-1].replace("''", "")
    if allow_double and s[0] == s[-1] == '"':
        return '"' not in s[1:-1].replace('""', "")
    return False


def unquote_sql_string(value: Any) -> str:
    """Unwrap a single-quoted SQL string literal, unescaping doubled quotes."""
    s = str(value)
    if len(s) >= 2 and s[0] == s[-1] == "'":
        return s[1:-1].replace("''", "'")
    return s


def strip_sql_quotes(value: Any) -> Optional[str]:
    """Unwrap a single- or double-quoted SQL literal, unescaping doubled quotes."""
    if value is None:
        return None
    text = str(value).strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ("'", '"'):
        quote = text[0]
        text = text[1:-1].replace(quote + quote, quote)
    return text or None


def _redact_url_query(query: str) -> tuple[str, bool]:
    """Redact sensitive query parameters from a URL query string."""
    if not query:
        return query, False
    pairs = parse_qsl(query, keep_blank_values=True)
    redacted_pairs = []
    query_changed = False
    for k, v in pairs:
        kl = k.lower()
        if kl in _SENSITIVE_QUERY_KEYS or any(m in kl for m in _SENSITIVE_KEY_MARKERS):
            redacted_pairs.append((k, "***"))
            query_changed = True
        else:
            redacted_pairs.append((k, v))
    if not query_changed:
        return query, False
    return urlencode(redacted_pairs, safe="*"), True


def _redact_scheme_url(match: re.Match[str]) -> str:
    """Redact userinfo password and sensitive query params in a scheme:// URL without urlsplit."""
    url = match.group(0)
    scheme, rest = url.split("://", 1)

    fragment = ""
    if "#" in rest:
        rest, frag = rest.split("#", 1)
        fragment = f"#{frag}"

    query = ""
    if "?" in rest:
        rest, q = rest.split("?", 1)
        redacted_q, _ = _redact_url_query(q)
        query = f"?{redacted_q}"

    if "/" in rest:
        authority, path = rest.split("/", 1)
        path = f"/{path}"
    else:
        authority, path = rest, ""

    if "@" in authority:
        userinfo, hostinfo = authority.rsplit("@", 1)
        if ":" in userinfo:
            user, _ = userinfo.split(":", 1)
            authority = f"{user}:***@{hostinfo}"

    return f"{scheme}://{authority}{path}{query}{fragment}"


def redact_url_or_dsn(text: str) -> str:
    """Redact passwords, connection string secrets, and secret query parameters from a URL or DSN.

    Handles libpq DSNs, Azure connection strings, prefixed URLs (e.g.
    ``ducklake:postgres:postgresql://...``), URLs embedded in error messages,
    and scheme URIs without ``//`` (e.g. ``md:db?motherduck_token=...``).
    Never raises on malformed URLs.
    """
    result = _LIBPQ_PASSWORD_PATTERN.sub(r"\1***", text)
    result = _AZURE_CONN_STRING_SECRET_PATTERN.sub(r"\1***", result)
    result = _URL_WITH_SCHEME_PATTERN.sub(_redact_scheme_url, result)

    # Also handle URIs without "://" (e.g. md:my_db?motherduck_token=...)
    try:
        parsed = urlsplit(result)
    except ValueError:
        return result
    if not parsed.scheme or not parsed.query:
        return result

    query, query_changed = _redact_url_query(parsed.query)
    if not query_changed:
        return result
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, query, parsed.fragment))


def redact_credentials(value: Any) -> Any:
    """Return a copy of `value` with secret values, DSN passwords, and URL tokens redacted."""
    if isinstance(value, str):
        return redact_url_or_dsn(value)
    if isinstance(value, Mapping):
        redacted: Dict[Any, Any] = {}
        for k, v in value.items():
            key_lower = str(k).lower()
            if v not in (None, "") and any(m in key_lower for m in _SENSITIVE_KEY_MARKERS):
                redacted[k] = "***"
            else:
                redacted[k] = redact_credentials(v)
        return redacted
    if isinstance(value, list):
        return [redact_credentials(item) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_credentials(item) for item in value)
    return value


_FALSE_STRINGS = frozenset({"false", "0", "f", "no", "n", ""})
_TRUE_STRINGS = frozenset({"true", "1", "t", "yes", "y"})

NON_TABLE_RESOURCE_TYPES = frozenset({"test", "unit_test"})


def relation_components(relation: Any) -> tuple[str, str, str]:
    """Extract (database, schema, identifier) from a relation or model node."""
    database = getattr(relation, "database", None)
    schema = getattr(relation, "schema", None)
    identifier = (
        getattr(relation, "identifier", None)
        or getattr(relation, "alias", None)
        or getattr(relation, "name", None)
    )
    if not database or not schema or not identifier:
        raise DbtRuntimeError(
            f"Expected a relation with a database, schema, and identifier; got {relation}"
        )
    return str(database), str(schema), str(identifier)


def is_false_option(value: Any) -> bool:
    """Whether a rendered write or read option turns the option off.

    Rendered options arrive as strings, so a false value can be "False", "false",
    "'false'" or "0", none of which is falsy in Python.
    """
    return str(value).strip("'\" ").lower() in (_FALSE_STRINGS - {""})


def parse_bool_option(value: Any, *, option_name: str = "option") -> bool:
    """Parse a boolean option value from bool, int, or string (including quoted strings)."""
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    normalized = str(value).strip().strip("'\"").strip().lower()
    if normalized in _FALSE_STRINGS:
        return False
    if normalized in _TRUE_STRINGS:
        return True
    raise DbtRuntimeError(
        f"Invalid boolean value '{value}' for {option_name}; expected true or false."
    )


def normalize_options(
    options: Optional[Mapping[str, Any]],
    *,
    error_cls: Type[Exception] = DbtRuntimeError,
    context: str = "option",
) -> Dict[str, Any]:
    """Return a copy of `options` with lowercased keys, rejecting case-variant duplicates."""
    if not options:
        return {}
    normalized: Dict[str, Any] = {}
    original_keys: Dict[str, str] = {}
    for k, v in options.items():
        key_str = str(k)
        lowered = key_str.lower()
        if lowered in normalized:
            raise error_cls(
                f"Duplicate {context} keys '{original_keys[lowered]}' and '{key_str}' "
                "differ only by case; specify each option only once."
            )
        normalized[lowered] = v
        original_keys[lowered] = key_str
    return normalized


_parser_conn: Optional[duckdb.DuckDBPyConnection] = None
_parser_lock = threading.Lock()


def _get_parser_conn() -> duckdb.DuckDBPyConnection:
    """Return the private in-memory connection used for parsing; hold `_parser_lock` to use it."""
    global _parser_conn
    if _parser_conn is None:
        _parser_conn = duckdb.connect(":memory:")
    return _parser_conn


def parse_type(dtype: str) -> Optional[Any]:
    """Parse a type string with a private in-memory connection, or return None."""
    with _parser_lock:
        try:
            return _get_parser_conn().sqltype(dtype)
        except duckdb.Error:
            return None


def is_valid_from_clause(expr: str) -> bool:
    """Whether DuckDB can parse `expr` after FROM. Nothing is run, so its tables needn't exist."""
    with _parser_lock:
        try:
            return len(_get_parser_conn().extract_statements(f"SELECT * FROM {expr}")) == 1
        except duckdb.Error:
            return False


@dataclass
class SourceConfig:
    name: str
    identifier: str
    schema: str
    database: Optional[str]
    meta: Dict[str, Any]
    tags: List[str]
    # The columns declared on the source, keyed by name in declaration order. Each value
    # is the column as dbt parsed it, as a dict. Plugins can rely on "name", "data_type",
    # "description", "meta" and "quote"; the other keys depend on the dbt-core version.
    columns: Dict[str, Dict[str, Any]] = field(default_factory=dict)

    def get(self, key, default=None):
        return self.meta.get(key, default)

    def __getitem__(self, key):
        return self.meta[key]

    def __contains__(self, key):
        return key in self.meta

    def table_name(self) -> str:
        if self.database:
            return ".".join([self.database, self.schema, self.identifier])
        else:
            return ".".join([self.schema, self.identifier])

    def as_dict(self) -> Dict[str, Any]:
        base = {
            "name": self.name,
            "identifier": self.identifier,
            "schema": self.schema,
            "database": self.database,
            "tags": self.tags,
            "columns": self.columns,
        }
        base.update(self.meta)
        return base

    @classmethod
    def create_from_source(cls, source: RelationConfig) -> "SourceConfig":
        meta = source.meta.copy()
        # Use the config properties as well if they are present
        config_properties = source.config.extra if source.config else {}
        meta.update(config_properties)
        # RelationConfig does not declare the columns that a source definition carries
        columns = getattr(source, "columns", None) or {}
        return SourceConfig(
            name=source.name,
            identifier=source.identifier,
            schema=source.schema,
            database=source.database,
            meta=meta,
            tags=source.tags or [],
            columns={name: column.to_dict() for name, column in columns.items()},
        )


@dataclass
class TargetLocation:
    path: str
    format: str

    def as_dict(self) -> Dict[str, Any]:
        return {"path": self.path, "format": self.format}


@dataclass
class TargetConfig:
    relation: BaseRelation
    column_list: Sequence[Column]
    config: Any  # TODO
    location: Optional[TargetLocation] = None
    # True when the model returned no rows and the external materialization wrote one
    # row of NULLs, so that the file keeps the model's columns
    wrote_sentinel: bool = False
    _cursor_factory: Optional[Callable[[], ContextManager[Any]]] = field(
        default=None, repr=False, compare=False
    )

    def as_dict(self) -> Dict[str, Any]:
        base = {
            "relation": self.relation.to_dict(),
            "column_list": [{"column": c.column, "dtype": c.dtype} for c in self.column_list],
            "config": self.config,
            "wrote_sentinel": self.wrote_sentinel,
        }
        if self.location:
            base["location"] = self.location.as_dict()
        return base
