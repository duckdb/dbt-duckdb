TEMP_SCHEMA_NAME = "temp_schema_name"
DEFAULT_TEMP_SCHEMA_NAME = "dbt_temp"
DUCKDB_MERGE_LOWEST_VERSION_POSSIBLE = "1.4.0-dev0"
DUCKLAKE_ALTER_RENAME_FIX_VERSION = "1.5.3"
# CREATE TRIGGER (used by the materialized_view materialization) arrived in DuckDB 2.0
DUCKDB_TRIGGERS_LOWEST_VERSION_POSSIBLE = "2.0.0-dev0"
# DuckDB 2.0.x fails every write to a table that has two MERGE triggers for the same event
# ("INTERNAL Error: Failed to bind column reference"), so before this version the
# materialized_view materialization defaults to refresh_strategy='delete+insert'.
# Verified fixed in the 2.1.0.dev2611161157 build (version() reports v2.1.0-alpha...);
# check this cut-off against the 2.1.0 release once it ships.
DUCKDB_MULTIPLE_MERGE_TRIGGERS_FIX_VERSION = "2.1.0.dev0"
DUCKDB_BASE_INCREMENTAL_STRATEGIES = ["append", "delete+insert"]

# Where a Python model's body runs: in the dbt process, or on a MotherDuck Flight
LOCAL_SUBMISSION = "local"
FLIGHT_SUBMISSION = "flight"
SUBMISSION_METHODS = (LOCAL_SUBMISSION, FLIGHT_SUBMISSION)

# Key under which the adapter passes the flight_name macro's result to the environment
FLIGHT_NAME_KEY = "__dbt_duckdb_flight_name"
