from typing import Any
from typing import Dict
from urllib.parse import parse_qs
from urllib.parse import urlparse

from dbt_common.exceptions import DbtRuntimeError
from duckdb import DuckDBPyConnection

from . import BasePlugin
from dbt.adapters.duckdb.__version__ import version as __plugin_version__
from dbt.adapters.duckdb.credentials import DuckDBCredentials
from dbt.adapters.duckdb.utils import escape_sql_string
from dbt.adapters.duckdb.utils import normalize_options
from dbt.version import __version__

CUSTOM_USER_AGENT = "custom_user_agent"
MOTHERDUCK_EXT = "motherduck"
# MotherDuck config options, in order in which they need to be set
# (SaaS mode is last because it locks other config options)
MOTHERDUCK_CONFIG_OPTIONS = [
    "motherduck_token",
    "motherduck_attach_mode",
    "motherduck_saas_mode",
]


class Plugin(BasePlugin):
    def initialize(self, plugin_config: Dict[str, Any]):
        self._config = plugin_config
        # Snapshot creds.settings before pop_md_settings() mutates creds.settings so
        # connection retries still have the MotherDuck init options.
        self._settings_snapshot: Dict[str, Any] = (
            dict(self.creds.settings) if self.creds is not None and self.creds.settings else {}
        )

    @staticmethod
    def get_config_from_path(path):
        return {key: value[0] for key, value in parse_qs(urlparse(path).query).items()}

    @staticmethod
    def get_md_config_keys(name):
        # The lowercase spellings a MotherDuck config option is accepted under
        short_name = name.replace("motherduck_", "")
        return (name, short_name)

    @classmethod
    def pop_md_settings(cls, settings, names):
        # Remove every accepted spelling (case-insensitively) of the given MotherDuck
        # config options, since they can only be set at initialization and must not be
        # re-applied with SET statements on cursors
        if settings is not None:
            accepted = {spelling for name in names for spelling in cls.get_md_config_keys(name)}
            for key in [k for k in settings if str(k).lower() in accepted]:
                settings.pop(key, None)

    @classmethod
    def get_md_config_settings(cls, config):
        # Normalize keys and reject conflicting case variants or aliases within a source
        normalized = normalize_options(config, context="MotherDuck config option")
        md_config = {}
        for name in MOTHERDUCK_CONFIG_OPTIONS:
            _, short_name = cls.get_md_config_keys(name)
            has_full = name in normalized
            has_short = short_name in normalized
            if has_full and has_short and normalized[name] != normalized[short_name]:
                raise DbtRuntimeError(
                    f"Conflicting values for '{name}' and '{short_name}' in MotherDuck config; "
                    "specify each option only once."
                )
            if has_full:
                md_config[name] = normalized[name]
            elif has_short:
                md_config[name] = normalized[short_name]

        # Sort values (SaaS mode should be set last)
        return dict(
            sorted(
                md_config.items(),
                key=lambda x: MOTHERDUCK_CONFIG_OPTIONS.index(x[0]),
            )
        )

    @staticmethod
    def _pop_case_insensitive(mapping: Dict[str, Any], target_key: str) -> Any:
        target_lower = target_key.lower()
        found_value = None
        for key in [k for k in mapping if str(k).lower() == target_lower]:
            found_value = mapping.pop(key)
        return found_value

    def _plugin_only_config(self) -> Dict[str, Any]:
        # Environment.initialize_plugins() merges creds.settings into plugin_config;
        # read the plugin's own config block when available so settings and plugin
        # config are validated independently without cross-source key collisions.
        if self.creds is not None and self.creds.plugins:
            for plugin_def in self.creds.plugins:
                if (plugin_def.alias or plugin_def.module) == self.name:
                    return plugin_def.config or {}
        return self._config

    @staticmethod
    def _sort_md_config(md_config: Dict[str, Any]) -> Dict[str, Any]:
        return dict(
            sorted(
                md_config.items(),
                key=lambda x: MOTHERDUCK_CONFIG_OPTIONS.index(x[0]),
            )
        )

    def configure_connection(self, conn: DuckDBPyConnection):
        conn.load_extension(MOTHERDUCK_EXT)
        # If a MotherDuck database is in attachments,
        # set config options *before* attaching
        if self.creds is not None and self.creds.is_motherduck_attach:
            # Extract and validate each source independently while preserving explicit
            # precedence: attachment path < plugin config < profile settings
            merged_md_config: Dict[str, Any] = {}
            for attachment in self.creds.motherduck_attach:
                merged_md_config.update(
                    self.get_md_config_settings(self.get_config_from_path(attachment.path))
                )
            merged_md_config.update(self.get_md_config_settings(self._plugin_only_config()))
            if self._settings_snapshot:
                merged_md_config.update(self.get_md_config_settings(self._settings_snapshot))

            md_config = self._sort_md_config(merged_md_config)
            for key, value in md_config.items():
                conn.execute(f"SET {key} = '{escape_sql_string(value)}'")
            self.pop_md_settings(self.creds.settings, md_config)

    def update_connection_config(self, creds: DuckDBCredentials, config: Dict[str, Any]):
        user_agent = f"dbt/{__version__} dbt-duckdb/{__plugin_version__}"
        settings: Dict[str, Any] = creds.settings or {}
        settings_source: Dict[str, Any] = self._settings_snapshot or settings
        config_ua = self._pop_case_insensitive(config, CUSTOM_USER_AGENT)
        settings_ua = self._pop_case_insensitive(settings, CUSTOM_USER_AGENT)
        if not settings_ua and self._settings_snapshot:
            settings_ua = normalize_options(self._settings_snapshot, context="setting").get(
                CUSTOM_USER_AGENT
            )
        custom_user_agent = config_ua or settings_ua
        if custom_user_agent:
            user_agent = f"{user_agent} {custom_user_agent}"
        config[CUSTOM_USER_AGENT] = user_agent

        # If a user specified MotherDuck config options via settings or plugin config,
        # pass them to the config kwarg in duckdb.connect (plugin config overrides settings).
        if not creds.is_motherduck_attach:
            merged_md_config = self.get_md_config_settings(settings_source)
            merged_md_config.update(self.get_md_config_settings(self._plugin_only_config()))
            md_config = self._sort_md_config(merged_md_config)
            config.update(md_config)
            # MotherDuck config options can only be set at connection init,
            # so remove them from settings to prevent SET statements on cursors
            self.pop_md_settings(creds.settings, md_config)
