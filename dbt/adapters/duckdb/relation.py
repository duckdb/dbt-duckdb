from dataclasses import dataclass
from string import Template
from typing import Any
from typing import Optional
from typing import Type

from .connections import DuckDBConnectionManager
from .relation_configs import column_collations
from .relation_configs import DuckDBMaterializedViewSettings
from .relation_configs import index_signature
from .relation_configs import MaterializedViewTrigger
from .relation_configs import strip_trailing_semicolons
from .utils import escape_sql_string
from .utils import is_valid_from_clause
from .utils import SourceConfig
from dbt.adapters.base.relation import BaseRelation
from dbt.adapters.contracts.relation import HasQuoting
from dbt.adapters.contracts.relation import RelationConfig


@dataclass(frozen=True, eq=False, repr=False)
class DuckDBRelation(BaseRelation):
    require_alias: bool = False
    external: Optional[str] = None

    @classmethod
    def create_from(
        cls: Type["DuckDBRelation"],
        quoting: HasQuoting,
        relation_config: RelationConfig,
        **kwargs: Any,
    ) -> "DuckDBRelation":
        if relation_config.resource_type == "source":
            return cls.create_from_source(quoting, relation_config, **kwargs)
        else:
            return super().create_from(quoting, relation_config, **kwargs)

    @classmethod
    def create_from_source(
        cls: Type["DuckDBRelation"], quoting: HasQuoting, source: RelationConfig, **kwargs: Any
    ) -> "DuckDBRelation":
        """
        This method creates a new DuckDBRelation instance from a source definition.
        It first checks if a 'plugin' is defined in the meta argument for the source or its parent configuration.
        If a 'plugin' is defined, it uses the environment associated with this run to get the name of the source that we should reference in the compiled model.
        If an 'external_location' is defined, it formats the location based on the 'formatter' defined in the source configuration.
        If the 'formatter' is not recognized, it raises a ValueError.
        Finally, it calls the parent class's create_from_source method to create the DuckDBRelation instance.

        :param cls: The class that this method is a part of.
        :param source: The source definition to create the DuckDBRelation from.
        :param kwargs: Additional keyword arguments.
        :return: A new DuckDBRelation instance.
        """
        source_config = SourceConfig.create_from_source(source)
        # First check to see if a 'plugin' is defined in the meta argument for
        # the source or its parent configuration, and if it is, use the environment
        # associated with this run to get the name of the source that we should
        # reference in the compiled model
        if "plugin" in source_config:
            plugin_name = source_config["plugin"]
            if DuckDBConnectionManager._ENV is not None:
                # No connection means we are probably in the dbt parsing phase, so don't load yet.
                DuckDBConnectionManager.env().load_source(plugin_name, source_config)
        elif "external_location" in source_config:
            ext_location_template = source_config["external_location"]
            formatter = source_config.get("formatter", "newstyle")
            if formatter == "newstyle":
                ext_location = ext_location_template.format_map(source_config.as_dict())
            elif formatter == "oldstyle":
                ext_location = ext_location_template % source_config.as_dict()
            elif formatter == "template":
                ext_location = Template(ext_location_template).substitute(source_config.as_dict())
            else:
                raise ValueError(
                    f"Formatter {formatter} not recognized. Must be one of 'newstyle', 'oldstyle', or 'template'."
                )

            # If it's a function call or already has single quotes, don't add them. Only text with
            # parentheses is parsed, as a path such as events.csv is also a valid table name
            is_sql = "(" in ext_location and is_valid_from_clause(ext_location)
            if not is_sql and not ext_location.startswith("'"):
                ext_location = f"'{escape_sql_string(ext_location)}'"
            kwargs["external"] = ext_location

        return super().create_from(quoting, source, **kwargs)

    @classmethod
    def materialized_view_settings(
        cls,
        refresh: Any = None,
        refresh_key: Any = None,
        refresh_strategy: Any = None,
        refresh_key_upstreams: Any = None,
        indexes: Any = None,
    ) -> DuckDBMaterializedViewSettings:
        return DuckDBMaterializedViewSettings.parse(
            refresh=refresh,
            refresh_key=refresh_key,
            refresh_strategy=refresh_strategy,
            refresh_key_upstreams=refresh_key_upstreams,
            indexes=indexes,
        )

    @classmethod
    def column_collations(cls, create_sql: Optional[str]) -> dict:
        return column_collations(create_sql)

    @classmethod
    def index_signature(cls, columns: Any, unique: Any) -> str:
        return index_signature(columns, unique)

    @classmethod
    def strip_mv_sql(cls, sql: str) -> str:
        return strip_trailing_semicolons(sql)

    @classmethod
    def parse_mv_trigger_name(cls, trigger_name: str) -> Optional[MaterializedViewTrigger]:
        return MaterializedViewTrigger.parse(trigger_name)

    def render(self) -> str:
        if self.external:
            return self.external
        else:
            return super().render()
