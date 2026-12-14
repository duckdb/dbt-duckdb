1.12.0 (2026-12-14)
-------------------

**Breaking / Upgrade Notes**
- Dropped support for Python 3.10
- Bumped the `md` extra to `duckdb==2.0.1`
- Retired Buena Vista remote environment support

**Features & Catalog Support**
- Added end-to-end support for Amazon Athena DuckDB catalogs (view rebuilds, catalog defaults, remote staging, native `PARTITIONED BY`, `dbt_temp` pre-creation on connect, and autocommit DDL/DML)
- Generalized per-catalog capabilities (`supports_rename`, `supports_drop_cascade`, `supports_transactions`, `supports_foreign_keys`, `rebuild_indexes_on_alter`, `native_partitioned_by`, `uses_remote_temp_schema`) and remote temporary staging beyond DuckLake and MotherDuck
- Added support for DuckDB 2.0 custom extension repositories (including host-based repositories) in `profiles.yml`
- Added a `create_table_options` hook and native `PARTITIONED BY` table capability
- Added `duckdb__safe_cast` macro using `try_cast`
- Added `duckdb_float_as_double` behavior flag to map bare `float` types to `DOUBLE`
- Added `modify_cursor` hook to `BasePlugin` and exposed declared source columns to plugins via `SourceConfig`
- Reported DuckDB affected-row counts in dbt adapter responses
- Checkpointed native DuckDB files at the end of each invocation
- Recognized attachments declared with `type: ducklake` as DuckLake databases
- Built DuckLake incremental full refreshes in place, fixed DuckLake table materialization paths, and kept the build-and-rename swap for Python table models on DuckLake
- Skipped foreign key checks on tests and snapshotted `duckdb_constraints()` once per run

**Fixes — Adapter, Incremental & Relations**
- Fixed `merge` incremental models failing when adding a column with `on_schema_change: ignore`
- Changed column types in place when syncing incremental schema changes, and rebuilt indexes when `sync_all_columns` removes or retypes a column
- Supported `incremental_predicates` with `merge_on_using_columns`, scoped `delete+insert` incremental predicates to the target table, and failed invalid incremental strategies on the first run
- Dropped the staging table of incremental Python models
- Fixed unquoted relation name matching across mixed-case and differing stored cases
- Matched unquoted `persist_docs` column names case-insensitively
- Honored `disable_transactions` in `add_query()`
- Returned UTC time from `current_timestamp_in_utc_backcompat`
- Loaded `'null'` cells in seed files as `NULL` on the fast seed path
- Passed `false` boolean `ATTACH` options instead of dropping them, and accepted unaliased attachment names as the profile database
- Escaped single quotes in file paths written into SQL string literals and parsed quoted struct field names when flattening struct columns
- Replaced remaining `fetchone()` calls with `fetchall()`

**Fixes — External Models**
- Fixed empty external Parquet materializations and hid the sentinel row of empty external models from plugins and upstream registrations
- Preserved external CSV write options when creating views and read external models back with their write/read options (including headerless CSV column names, `null` option, text columns as text in plugins, compression extensions on partitioned files, and `per_thread_output: false`)
- Matched external write option names case-insensitively, accepted upper-case top-level `format`, named default files after a format set in `options`, and escaped single quotes in quoted `COPY` options

**Fixes — Plugins**
- AWS Glue: registered `decimal` columns as `decimal` instead of `double`, converted `list`/`map`/nested `struct` types, registered `TIMESTAMP_S`/`TIMESTAMP_MS`/`TIMESTAMP_NS` columns, registered CSV tables with the model's header and delimiter, and documented Glue partition registration
- Excel: skipped empty sheets before opening the workbook, preserved sheet size errors by default, and preserved CSV data when checking for empty sheets
- Postgres: escaped quotes in `ATTACH` and `SET` values
- Delta: read Delta sources at `as_of_version: 0` instead of the latest version
- Created plugin source schemas under the environment lock

1.11.1 (2026-10-26)
-------------------

- Added support for `motherduck_token` as a top-level profile property
- Fixed reruns of models referenced by a foreign key, which now rebuild the foreign key family instead of failing
  (upgrading: databases built by earlier versions need a one-time rebuild, since the first rerun can fail with
  `Could not drop the table because this table is main key table of the table "<name>__dbt_tmp"`; delete the
  database file or `drop schema <schema> cascade`, then run `dbt run` again)
- Fixed model-level foreign key rendering
- Fixed `external` models whose location ends in a compression extension (e.g. `out.csv.gz`)
- Fixed MotherDuck options set under alternate spellings (e.g. `MOTHERDUCK_TOKEN`, `token`) being re-issued as `SET` statements
- Fixed database name derivation for file names with more than one dot, matching DuckDB
- Fixed quoting of contract column names in the insert column list
- Fixed `sql_header` on models with enforced contracts
- Fixed TypeError when creating the postgres plugin
- Added Python 3.14 to the CI matrix
- Added support for running Python models via MotherDuck Flights

1.11.0 (2026-08-07)
-------------------

- Restored transactional table materialization for DuckLake tables on DuckDB 1.5.3 and newer
- Added support for DuckLake partition functions
- Added DuckLake `partitioned_by` and `sorted_by` alter flows
- Reduced DuckLake table materialization conflicts
- Skipped `expand_column_types` on DuckDB to avoid slow DuckLake cold starts
- Added `duckdb__date` dispatch macro and DuckDB catalog macro shims
- Added service-account domain-wide delegation to the GSheet plugin
- Used `DESCRIBE` in `get_columns_in_relation` to avoid loading the catalog
- Fixed MotherDuck attach paths so only query parameters are stripped
- Fixed escaping of single quotes in generated SQL for config values
- Fixed commit when the connection has no open transaction
- Fixed `__dbt_backup` leak on incremental full-refresh
- Fixed `duckdb__create_schema` for non-DuckDB attached databases
- Fixed `drop_indexes_on_relation` to use the full database.schema.index path
- Fixed GSheet plugin `load()` for ranges without headers
- Fixed missing `rollback` method on `DuckDBConnectionWrapper`
- Fixed missing `@classmethod` on `is_cancelable` methods
- Fixed duplicate `_capabilities` to restore `SchemaMetadataByRelations`
- Documented persisted docs and the `retries` profile settings
- Added CONTRIBUTING.md

1.10.1 (2026-02-17)
-------------------

- Dropped support for Python 3.8 and 3.9
- Added microbatch incremental strategy support
- Fixed transaction rollback in exception handler
- Fixed transaction commit error when no upstream external models exist
- Improved DuckDB error message logging

1.10.0 (2025-11-05)
-------------------

- Added MERGE incremental strategy with DuckDB extensions support
- Added Python 3.13 support
- Fixed excel plugin `skip_empty_sheets` handling
- Added DuckLake connection instructions
- Added Slack notification on CI failure

1.9.6 (2025-09-08)
------------------

- Removed extraneous log lines for index-related operations

1.9.5 (2025-09-08)
------------------

- Added index support for dbt-duckdb models
- Added struct column support with flatten functionality
- Added DuckLake support as primary database type
- Fixed incremental Python models on MotherDuck
- Fixed `dateadd` interval syntax for newer DuckDB versions
- Fixed secrets map/list type handling in SQL generation
- Fixed orchestrator compatibility by changing logger.exception to logger.warning
- Updated Excel plugin to filter all null rows
- Bumped DuckDB to 1.3.2

1.9.4 (2025-06-25)
------------------

- Applied project quoting setting to add/remove columns
- Added named secret parameter to attachment class for profiles
- Added support for arbitrary key-value pairs in Attachment ATTACH options
- Updated macros for dropping schema and relations when using DuckLake
- Fixed external materializations with column names containing spaces
- Fixed attachment option quoting to prevent SQL errors with path-like values
- Fixed bug where schema's database was not specified
- Fixed error swallowing that hid DuckDB exception details
- Fixed write conflict when first creating `dbt_temp` schema
- Bumped DuckDB to 1.3.1

1.9.3 (2025-04-21)
------------------

- Added `table_function` materialization (skip view recreate on schema change)
- Added support for scoped secrets/credentials by storage prefix
- Added `dbt_valid_to_current` support for snapshots
- Fixed external materialization strategy adding extra newlines to logs
- Fixed: turned transactions back on for MotherDuck
- Bumped DuckDB to 1.2.2

1.9.2 (2025-02-12)
------------------

- Dropped Python 3.8 support, added Python 3.12
- Made `keep_open: true` the default setting
- Added support for `per_thread_output` in external materialization
- Fixed external materialization to S3 for empty tables

1.9.1 (2024-12-05)
------------------

- Added HTTP secret `extra_http_headers` support
- Added transaction support for MotherDuck
- Made grant configs a no-op for DuckDB
- Added basic AWS Glue struct datatype support and JSON/CSV/Parquet read options
- Moved secret creation to connection-level instead of cursor-level
- Added safety check for node in graph
- Updated Postgres plugin to use ATTACH syntax
- Added unique UUID to temp table name for concurrent incremental models

1.9.0 (2024-10-07)
------------------

- Updated for dbt-core 1.9.0
- Fixed Excel logger compatibility with dbt-core 1.9.0
- Fixed `generate_database_name` macro to be case insensitive
- Added support for configuring community/nightly extensions in the profile
- Fixed pre and post-model hooks for dbt-adapters 1.9.0 on MotherDuck

1.8.4 (2024-09-27)
------------------

- Added DuckDB 1.1.0 compatibility fixes
- Disabled Python models on MotherDuck when SaaS mode is on
- Removed deprecated DeltaLake functions
- Fixed MotherDuck token from plugin config to override env var
- Added support for attaching a MotherDuck database with token in settings
- Added support for pre-release versions of DuckDB

1.8.3 (2024-08-19)
------------------

- Fixed secrets value quoting in SQL generation
- Switched to pbr for automated versioning with git tags

1.8.2 (2024-07-24)
------------------

- Bumped DuckDB to 1.0.0
- Added support for new DuckDB Secrets Manager (deprecated old AWS credentials chain)
- Fixed limit 0 clauses to not require aliases

1.8.1 (2024-05-30)
------------------

- Pinned to DuckDB v0.10.2 to avoid view dependency issues

1.8.0 (2024-05-10)
------------------

- Migrated to dbt-common and dbt-adapters packages

1.7.5 (2024-05-08)
------------------

- Added query cancellation support
- Added `profile_name` to boto3 Session for AWS credential configuration

1.7.4 (2024-04-17)
------------------

- Added support for `persist_docs` functionality
- Lazy load agate for faster startup
- Added pre-model hook for cleaning up remote temporary tables on MotherDuck

1.7.3 (2024-03-07)
------------------

- Fixed `dateadd` macro to work with updated `datediff`
- Fixed `custom_user_agent` to run after connect
- Fixed `custom_user_agent` when MotherDuck plugin is not specified in profiles.yml
- Added automated release pipeline

1.7.2 (2024-02-22)
------------------

- Added partition support for Glue
- Added workaround for temporary tables in remote database for incremental models
- Added `custom_user_agent` to MotherDuck connection config
- Switched to DuckDB's built-in `date_diff` function for the `datediff` macro
- Fixed MotherDuck token from plugin config to override env var
- Added support for dynamically registering/adding partitions

1.7.1 (2024-01-13)
------------------

- Added support for additional kwargs for SQLAlchemy connections
- Fixed SQLite write operations
- Updated `is_integer` and `is_float` for DuckDB integer/float types
- Moved from black/flake8 to ruff for linting
- Added support for retrying certain exceptions during model runs

1.7.0 (2023-11-06)
------------------

- Updated for dbt-core 1.7.0

1.6.2 (2023-10-26)
------------------

- Re-enabled returning a temp table in Python models
- Added Excel plugin output (write) support
- Added support for reading Delta tables with the delta plugin

1.6.1 (2023-10-14)
------------------

- Made source tags available to plugins through the SourceConfig
- Added S3 support to Excel plugin through env variables
- Added option to fetch Google Sheets data using range
- Added batch processing support for Python models
- Fixed cursor isolation on Python models
- Allowed access to RuntimeConfigObject from TargetConfig

1.6.0 (2023-08-02)
------------------

- Updated for dbt-core 1.6.0 with revamped `dbt debug` command support
- Added plugins for MotherDuck and Postgres extensions
- Added `keep_open` option to the profile
- Required DuckDB >= 0.7.0 going forward
- Made fast seed loading the default
- Added `module_path` option for specifying additional `sys.path` entries

1.5.2 (2023-06-22)
------------------

- Added fast-path option for loading seed files via DuckDB COPY
- Created plugin system for writing data to external destinations
- Added support for broader incremental functionality
- Added MotherDuck database support with automatic transaction disabling
- Simplified extension loading
- Revamped plugins to support configuring DuckDBPyConnection directly
- Fixed catalog lookups in multi-database, multi-schema environments
- Dropped Python 3.7 support

1.5.1 (2023-05-05)
------------------

- Added support for using `source.config` entries for external data
- Fixed in-memory database setup for minimal profiles (`type: duckdb` only)
- Made pyarrow optional for Python models
- Fixed connection release when environment is not in use

1.5.0 (2023-04-27)
------------------

- Updated for dbt-core 1.5.0 with support for model contracts
- Smarter handling of the profile `path` argument

1.4.2 (2023-04-26)
------------------

- Refactored `connections` module into `credentials` and `environments` modules
- Created a simple plugin system for loading data from external sources
- Added Iceberg config options and Spark-style `save_mode` for plugins
- Injected `meta` dictionary key-value pairs into f-string context for external locations
- Added Buena Vista remote environment support
- Enabled file-based database testing

1.4.1 (2023-03-16)
------------------

- Added support for filesystems
- Added support for arbitrary `options` to pass to DuckDB `COPY` for external materializations
- Bug fixes and documentation updates

1.4.0 (2023-02-14)
------------------

- Added support for DuckDB 0.7.x and the ability to `ATTACH` additional databases

1.3.2 (2022-11-16)
------------------

- Added support for DuckDB 0.6.x

1.3.1 (2022-11-07)
------------------

- Support for Python models in dbt-duckdb
- Support for the `external` materialization type

1.2.3 (2022-10-24)
------------------

- Added the `settings` dictionary for configuring arbitrary settings in the DuckDB
instance used during the dbt run

1.2.2 (2022-10-05)
------------------

- Fixed a small bug in the multithreading implementation

1.2.1 (2022-10-03)
------------------

- Added support for multi-threaded dbt-duckdb runs

1.2.0 (2022-09-26)
------------------

- Support for loading DuckDB extensions
- Support for reading/writing from S3 via the aforementioned extensions

1.1.4 (2022-07-06)
------------------

- Enforces the single-thread limit on the dbt-duckdb profile

1.1.3 (2022-06-29)
------------------

- Fixes DuckDB 0.4.0 compatibility issue

1.1.2 (2022-06-29)
------------------

- Align with minor version of dbt-core
- Constrain range of compatible duckdb versions

1.1.1 (2022-04-06)
------------------

- Fix typo in package description

1.1.0 (2022-04-06)
------------------

- Upgraded to DuckDB 0.3.2
- Refactored adapter so that dbt threads > 1 work with DuckDB

1.0.0 (2022-01-10)
------------------

- Upgraded to DuckDB 0.3.1
- First basically working version
