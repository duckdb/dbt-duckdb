import hashlib
from dataclasses import dataclass
from dataclasses import field
from typing import Any
from typing import Dict
from typing import Iterable
from typing import List
from typing import Optional
from typing import Tuple

from dbt_common.exceptions import CompilationError

from dbt.adapters.relation_configs import RelationConfigBase
from dbt.adapters.relation_configs import RelationConfigChange
from dbt.adapters.relation_configs import RelationConfigChangeAction

REFRESH_MODES = ("full", "keyed")
REFRESH_STRATEGIES = ("merge", "delete+insert")
TRIGGER_EVENTS = ("insert", "update", "delete")
TRIGGER_PREFIX = "dbt_mv"
# Bump when the generated trigger SQL changes, so existing views are rebuilt
FORMAT_VERSION = "1"


def _md5(value: str) -> str:
    return hashlib.md5(value.encode("utf-8")).hexdigest()


def _as_list(value: Any) -> List[str]:
    if value is None or value == "" or value == []:
        return []
    if isinstance(value, str):
        return [value]
    return list(value)


def encode_name_part(part: str) -> str:
    return part.replace("%", "%25").replace(":", "%3A")


def decode_name_part(part: str) -> str:
    return part.replace("%3A", ":").replace("%25", "%")


def trigger_ops(refresh_strategy: str) -> Tuple[str, ...]:
    return ("merge",) if refresh_strategy == "merge" else ("1_delete", "2_insert")


VALID_TRIGGER_OPS = tuple(frozenset(trigger_ops(s)) for s in REFRESH_STRATEGIES)


def index_signature(columns: Any, unique: Any) -> str:
    """Compares a configured index ({columns, unique}) with one in duckdb_indexes(), whose
    expressions come back as '[a, b]': case, quotes and spacing are ignored."""
    if isinstance(columns, str):
        text = columns.strip()
        if text.startswith("[") and text.endswith("]"):
            text = text[1:-1]
    else:
        text = ",".join(str(c) for c in columns)
    normalized = "".join(ch for ch in text.lower() if ch not in ' "\t\n')
    return ("unique:" if unique else "index:") + normalized


def _split_top_level(text: str) -> List[str]:
    """Split on commas outside parentheses and quotes."""
    parts, depth, quote, start = [], 0, None, 0
    for i, ch in enumerate(text):
        if quote:
            if ch == quote:
                quote = None
        elif ch in "\"'":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append(text[start:i])
            start = i + 1
    parts.append(text[start:])
    return parts


def _words(text: str) -> List[str]:
    """Identifiers and quoted identifiers, outside parentheses and string literals."""
    words, i, depth = [], 0, 0
    while i < len(text):
        ch = text[i]
        if ch == "'":
            end = text.find("'", i + 1)
            i = len(text) if end == -1 else end + 1
        elif ch == '"':
            end = i + 1
            while True:
                end = text.find('"', end)
                if end == -1 or text[end + 1 : end + 2] != '"':
                    break
                end += 2
            end = len(text) if end == -1 else end
            if depth == 0:
                words.append(text[i + 1 : end].replace('""', '"'))
            i = end + 1
        elif ch == "(":
            depth += 1
            i += 1
        elif ch == ")":
            depth -= 1
            i += 1
        elif ch.isalnum() or ch == "_":
            end = i
            while end < len(text) and (text[end].isalnum() or text[end] in "_."):
                end += 1
            if depth == 0:
                words.append(text[i:end])
            i = end
        else:
            i += 1
    return words


def column_collations(create_sql: Optional[str]) -> Dict[str, str]:
    """Lowercased column name -> COLLATE clause, from duckdb_tables().sql (duckdb_columns()
    doesn't report collations)."""
    if not create_sql:
        return {}
    start = create_sql.find("(")
    end = create_sql.rfind(")")
    if start == -1 or end <= start:
        return {}
    result = {}
    for part in _split_top_level(create_sql[start + 1 : end]):
        words = _words(part)
        for i, word in enumerate(words[1:-1], start=1):
            if word.upper() == "COLLATE":
                result[words[0].lower()] = words[i + 1].lower()
                break
    return result


def strip_trailing_semicolons(sql: str) -> str:
    """Drop trailing ';'s and any whitespace or comments after them, since the SQL is
    embedded in trigger statements. A single scan that skips quoted strings, quoted
    identifiers and comments, so a ';' or '--' inside a literal isn't taken for one (and no
    backtracking regex)."""
    n = len(sql)
    first_semi: Optional[int] = None  # the first ';' after the last code
    i = 0
    while i < n:
        ch = sql[i]
        if ch in "'\"" or sql.startswith("$$", i):
            quote = "$$" if ch == "$" else ch
            j = i + len(quote)
            while True:
                k = sql.find(quote, j)
                if k == -1:
                    k = n
                    break
                if quote != "$$" and sql.startswith(quote, k + 1):
                    j = k + 2  # doubled quote
                    continue
                break
            i = min(n, k + len(quote))
            first_semi = None
        elif sql.startswith("--", i):
            k = sql.find("\n", i)
            i = n if k == -1 else k + 1
        elif sql.startswith("/*", i):
            k = sql.find("*/", i + 2)
            i = n if k == -1 else k + 2
        elif ch == ";":
            if first_semi is None:
                first_semi = i
            i += 1
        else:
            if not ch.isspace():
                first_semi = None
            i += 1
    return (sql[:first_semi] if first_semi is not None else sql).strip()


def _normalize_index(raw: Any) -> str:
    """An `indexes` entry as a stable string: "[unique ]col1,col2"."""
    if not isinstance(raw, dict) or not raw.get("columns"):
        raise CompilationError(
            f"materialized_view: each entry in indexes needs 'columns', got {raw!r}"
        )
    columns = ",".join(c.strip().lower() for c in _as_list(raw["columns"]))
    return ("unique " if raw.get("unique") else "") + columns


@dataclass(frozen=True)
class MaterializedViewTrigger:
    """A dbt_mv trigger name, parsed: dbt_mv:<schema>:<identifier>:<event>:<op>[:<version>].
    Names from before the version field have no version."""

    prefix: str
    mv_schema: str
    mv_identifier: str
    event: str
    op: str
    version: Optional[str]

    @property
    def mv_name(self) -> str:
        return f"{self.mv_schema}.{self.mv_identifier}"

    @classmethod
    def parse(cls, trigger_name: str) -> Optional["MaterializedViewTrigger"]:
        parts = trigger_name.split(":")
        if len(parts) not in (5, 6) or parts[0] != TRIGGER_PREFIX:
            return None
        return cls(
            prefix=":".join(parts[:3]) + ":",
            mv_schema=decode_name_part(parts[1]),
            mv_identifier=decode_name_part(parts[2]),
            event=parts[3],
            op=parts[4],
            version=parts[5] if len(parts) == 6 else None,
        )


@dataclass(frozen=True, eq=True, unsafe_hash=True)
class DuckDBMaterializedViewSettings(RelationConfigBase):
    """The refresh settings from the model config, validated."""

    refresh: str = "full"
    refresh_key: Tuple[str, ...] = ()
    refresh_strategy: str = "delete+insert"
    # None: key every upstream that has the refresh_key columns
    refresh_key_upstreams: Optional[Tuple[str, ...]] = None
    # The `indexes` config, normalized; changes apply without a rebuild
    indexes: Tuple[str, ...] = ()

    @classmethod
    def parse(
        cls,
        refresh: Any = None,
        refresh_key: Any = None,
        refresh_strategy: Any = None,
        refresh_key_upstreams: Any = None,
        indexes: Any = None,
    ) -> "DuckDBMaterializedViewSettings":
        refresh = (refresh or "full").lower()
        if refresh not in REFRESH_MODES:
            raise CompilationError(
                f"materialized_view: refresh must be 'full' or 'keyed', got '{refresh}'"
            )
        # merge would break shared upstreams on DuckDB 2.0.x
        strategy = (refresh_strategy or "delete+insert").lower()
        if strategy not in REFRESH_STRATEGIES:
            raise CompilationError(
                "materialized_view: refresh_strategy must be 'merge' or 'delete+insert', "
                f"got '{strategy}'"
            )
        keys = tuple(_as_list(refresh_key))
        if refresh == "keyed" and not keys:
            raise CompilationError(
                "materialized_view: refresh='keyed' needs refresh_key, the column(s) that "
                "identify a row of the model"
            )
        keyed_upstreams = (
            None if refresh_key_upstreams is None else tuple(_as_list(refresh_key_upstreams))
        )
        return cls(
            refresh=refresh,
            refresh_key=keys,
            refresh_strategy=strategy,
            refresh_key_upstreams=keyed_upstreams,
            indexes=tuple(_normalize_index(i) for i in (indexes or [])),
        )

    @property
    def is_keyed(self) -> bool:
        return self.refresh == "keyed"

    @property
    def trigger_ops(self) -> Tuple[str, ...]:
        return trigger_ops(self.refresh_strategy)

    def with_definition(
        self, sql: str, upstreams: Iterable[Any], keyed_upstreams: Iterable[str] = ()
    ) -> "DuckDBMaterializedViewConfig":
        return DuckDBMaterializedViewConfig(
            settings=self,
            sql=sql,
            upstreams=tuple(upstreams),
            keyed_upstreams=tuple(keyed_upstreams) if self.is_keyed else (),
        )


@dataclass(frozen=True, eq=True, unsafe_hash=True)
class DuckDBMaterializedViewConfig(RelationConfigBase):
    """Everything a view's triggers are generated from. `upstreams` are relations;
    `keyed_upstreams` are the rendered names of the ones that get keyed triggers."""

    settings: DuckDBMaterializedViewSettings
    sql: str
    upstreams: Tuple[Any, ...] = field(default=())
    keyed_upstreams: Tuple[str, ...] = ()

    # Shortcuts, so macros can read the settings off the config
    @property
    def refresh(self) -> str:
        return self.settings.refresh

    @property
    def refresh_key(self) -> Tuple[str, ...]:
        return self.settings.refresh_key

    @property
    def refresh_strategy(self) -> str:
        return self.settings.refresh_strategy

    @property
    def definition_hash(self) -> str:
        # Unquoted: a relation dbt created this run renders with the project's quoting,
        # one read from the catalog quoted
        names = ",".join(
            sorted(f"{u.database}.{u.schema}.{u.identifier}".lower() for u in self.upstreams)
        )
        return _md5(f"{FORMAT_VERSION}|{names}|{self.sql}")[:8]

    @property
    def settings_hash(self) -> str:
        # Unquoted, as in definition_hash
        keyed = ",".join(sorted(k.replace('"', "").lower() for k in self.keyed_upstreams))
        value = f"{self.refresh}|{self.refresh_strategy}|{','.join(self.refresh_key)}|{keyed}"
        # Only when set, so views without indexes keep the hash they were built with
        if self.settings.indexes:
            value += "|indexes:" + ";".join(self.settings.indexes)
        return _md5(value)[:8]

    @property
    def version(self) -> str:
        return f"{self.definition_hash}-{self.settings_hash}"

    def changeset(
        self,
        triggers: Iterable[Dict[str, Any]],
        existing_columns: Iterable[Tuple[str, str]],
        new_columns: Iterable[Tuple[str, str]],
    ) -> Optional["DuckDBMaterializedViewConfigChangeset"]:
        """Compare with the view as built: `triggers` are the rows of its triggers (with
        trigger_name, schema_name, table_name), the columns are (name, type) pairs. Returns
        None when it's up to date."""
        triggers = list(triggers)
        parsed = [MaterializedViewTrigger.parse(t["trigger_name"]) for t in triggers]
        versions = [(p.version or "-") if p else "-" for p in parsed]
        definitions = {v.split("-")[0] for v in versions}
        settings = {v.split("-", 1)[1] if "-" in v else "" for v in versions}
        tables = [f"{t['schema_name']}.{t['table_name']}".lower() for t in triggers]
        watched = sorted(set(tables))
        wanted = sorted({f"{u.schema}.{u.identifier}".lower() for u in self.upstreams})

        changes: List[RelationConfigChange] = []
        if definitions != {self.definition_hash}:
            changes.append(DefinitionChange(context="the model SQL or its upstreams changed"))
        elif watched != wanted:
            changes.append(DefinitionChange(context="some upstreams lost their triggers"))
        elif not _complete(tables, parsed) or len(settings) != 1:
            # Writes made while a trigger was missing never reached the view, so only a
            # rebuild makes its rows current again
            changes.append(DefinitionChange(context="some of its triggers are missing"))
        elif _normalize(existing_columns) != _normalize(new_columns):
            changes.append(DefinitionChange(context="the model's columns changed"))

        if settings != {self.settings_hash}:
            changes.append(SettingsChange(context="its refresh settings or indexes changed"))

        return DuckDBMaterializedViewConfigChangeset(tuple(changes)) if changes else None


def _complete(tables: List[str], parsed: List[Optional[MaterializedViewTrigger]]) -> bool:
    """Whether the built triggers are one full set, for whichever strategy built them:
    every watched table has every event x op, and nothing else."""
    if not parsed or any(p is None for p in parsed):
        return False
    ops = frozenset(p.op for p in parsed if p)
    if ops not in VALID_TRIGGER_OPS:
        return False
    found = {(t, p.event, p.op) for t, p in zip(tables, parsed) if p}
    full = {(t, e, o) for t in set(tables) for e in TRIGGER_EVENTS for o in ops}
    return len(found) == len(parsed) and found == full


def _normalize(columns: Iterable[Tuple[str, str]]) -> List[Tuple[str, str]]:
    # Sorted: an enforced contract creates the table in the YAML's column order, and the
    # refresh SQL inserts by column name, so only the set of columns matters
    return sorted((name.lower(), dtype.lower()) for name, dtype in columns)


@dataclass(frozen=True, eq=True, unsafe_hash=True)
class DefinitionChange(RelationConfigChange):
    """The table itself has to be rebuilt."""

    action: RelationConfigChangeAction = RelationConfigChangeAction.create
    context: str = ""

    @property
    def requires_full_refresh(self) -> bool:
        return True


@dataclass(frozen=True, eq=True, unsafe_hash=True)
class SettingsChange(RelationConfigChange):
    """The rows are current; only the triggers change."""

    action: RelationConfigChangeAction = RelationConfigChangeAction.alter
    context: str = ""

    @property
    def requires_full_refresh(self) -> bool:
        return False


@dataclass(frozen=True)
class DuckDBMaterializedViewConfigChangeset:
    changes: Tuple[RelationConfigChange, ...]

    @property
    def requires_full_refresh(self) -> bool:
        return any(c.requires_full_refresh for c in self.changes)

    @property
    def has_changes(self) -> bool:
        return bool(self.changes)

    @property
    def reasons(self) -> List[str]:
        return [str(c.context) for c in self.changes]
