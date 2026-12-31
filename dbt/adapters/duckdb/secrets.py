import re
from dataclasses import dataclass
from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Union

from dbt_common.dataclass_schema import dbtClassMixin

from dbt.adapters.duckdb.utils import escape_sql_string
from dbt.adapters.duckdb.utils import normalize_options
from dbt.adapters.duckdb.utils import validate_sql_identifier


DEFAULT_SECRET_PREFIX = "_dbt_secret_"

_SQL_STRING_LITERAL = r"'(?:''|[^'])*'"
_SAFE_MAP_LITERAL_PATTERN = re.compile(
    rf"^\s*MAP\s*\{{\s*(?:{_SQL_STRING_LITERAL}\s*:\s*{_SQL_STRING_LITERAL}"
    rf"(?:\s*,\s*{_SQL_STRING_LITERAL}\s*:\s*{_SQL_STRING_LITERAL})*)?\s*\}}\s*\Z",
    re.IGNORECASE,
)


@dataclass
class Secret(dbtClassMixin):
    type: str
    persistent: Optional[bool] = False
    name: Optional[str] = None
    provider: Optional[str] = None
    scope: Optional[Union[str, List[str]]] = None
    secret_kwargs: Optional[Dict[str, Any]] = None

    @classmethod
    def create(
        cls,
        secret_type: str,
        persistent: Optional[bool] = None,
        name: Optional[str] = None,
        provider: Optional[str] = None,
        scope: Optional[Union[str, List[str]]] = None,
        **kwargs,
    ):
        # Create and return Secret
        return cls(
            type=secret_type,
            persistent=persistent,
            name=name,
            provider=provider,
            scope=scope,
            secret_kwargs=kwargs,
        )

    def _format_value(self, key: str, value: Any) -> str:
        """Format a value for DuckDB SQL based on its type and key."""
        validate_sql_identifier(key, context="secret option")
        # Keys whose values are bare SQL identifiers rather than string literals
        unquoted_keys = {"type", "provider"}

        if isinstance(value, dict):
            # Format as DuckDB map: map {'key1': 'value1', 'key2': 'value2'}
            items = [
                f"'{escape_sql_string(k)}': '{escape_sql_string(v)}'" for k, v in value.items()
            ]
            return f"{key} map {{{', '.join(items)}}}"
        elif isinstance(value, list):
            # Format as DuckDB array: array ['item1', 'item2']
            items = [f"'{escape_sql_string(item)}'" for item in value]
            return f"{key} array [{', '.join(items)}]"
        elif key.lower() in unquoted_keys:
            return f"{key} {validate_sql_identifier(value, context=f'secret {key}')}"
        elif (
            key.lower() == "extra_http_headers"
            and isinstance(value, str)
            and _SAFE_MAP_LITERAL_PATTERN.fullmatch(value)
        ):
            return f"{key} {value.strip()}"
        else:
            return f"{key} '{escape_sql_string(value)}'"

    def to_sql(self) -> str:
        name = (
            f" {validate_sql_identifier(self.name, context='secret name', allow_quoted=True)}"
            if self.name
            else ""
        )
        or_replace = " OR REPLACE" if name else ""
        persistent = " PERSISTENT" if self.persistent is True else ""
        tab = "    "
        params = self.to_dict(omit_none=True)
        extra_kwargs = normalize_options(
            params.pop("secret_kwargs", None), context="secret option"
        )
        params.update(extra_kwargs)

        scope_value: Optional[List[str]] = None
        raw_scope = params.get("scope")
        if isinstance(raw_scope, str):
            scope_value = [raw_scope]
        elif isinstance(raw_scope, list):
            scope_value = raw_scope

        if scope_value is not None:
            params.pop("scope", None)
            params_sql: List[str] = []
            for key, value in params.items():
                if value is not None and key not in ["name", "persistent"]:
                    params_sql.append(self._format_value(key, value))
            for s in scope_value:
                params_sql.append(f"scope '{escape_sql_string(s)}'")

            params_sql_str = f",\n{tab}".join(params_sql)
        else:
            params_sql_list = [
                self._format_value(key, value)
                for key, value in params.items()
                if value is not None and key not in ["name", "persistent"]
            ]
            params_sql_str = f",\n{tab}".join(params_sql_list)

        sql = f"""CREATE{or_replace}{persistent} SECRET{name} (\n{tab}{params_sql_str}\n)"""
        return sql
