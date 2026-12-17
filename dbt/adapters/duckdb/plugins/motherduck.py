from typing import Any
from typing import Dict
from urllib.parse import parse_qs
from urllib.parse import urlparse

from duckdb import DuckDBPyConnection

from . import BasePlugin
from dbt.adapters.duckdb.__version__ import version as __plugin_version__
from dbt.adapters.duckdb.credentials import DuckDBCredentials
from dbt.adapters.duckdb.utils import escape_sql_string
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
        # Get MotherDuck config settings (case-insensitively)
        md_config = {}
        for name in MOTHERDUCK_CONFIG_OPTIONS:
            accepted = set(cls.get_md_config_keys(name))
            for key, value in config.items():
                if str(key).lower() in accepted:
                    md_config[name] = value

        # Sort values (SaaS mode should be set last)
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
            config = {}

            # add config options specified in the path
            for attachment in self.creds.motherduck_attach:
                config.update(self.get_config_from_path(attachment.path))

            # add config options specified via plugin config
            config.update(self._config)

            # add config options specified via settings
            if self.creds.settings is not None:
                config.update(self.creds.settings)

            # set MD config options and remove from settings
            md_config = self.get_md_config_settings(config)
            for key, value in md_config.items():
                conn.execute(f"SET {key} = '{escape_sql_string(value)}'")
            self.pop_md_settings(self.creds.settings, md_config)

    def update_connection_config(self, creds: DuckDBCredentials, config: Dict[str, Any]):
        user_agent = f"dbt/{__version__} dbt-duckdb/{__plugin_version__}"
        settings: Dict[str, Any] = creds.settings or {}
        custom_user_agent = config.get(CUSTOM_USER_AGENT) or settings.pop(CUSTOM_USER_AGENT, None)
        if custom_user_agent:
            user_agent = f"{user_agent} {custom_user_agent}"
        config[CUSTOM_USER_AGENT] = user_agent

        # If a user specified MotherDuck config options via the plugin config,
        # pass it to the config kwarg in duckdb.connect.
        if not creds.is_motherduck_attach:
            md_config = self.get_md_config_settings(self._config)
            config.update(md_config)
            # MotherDuck config options can only be set at connection init,
            # so remove them from settings to prevent SET statements on cursors
            self.pop_md_settings(creds.settings, md_config)
