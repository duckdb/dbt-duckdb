## dbt-duckdb

[DuckDB](http://duckdb.org) is an embedded database, similar to SQLite, but designed for OLAP-style analytics.
It is crazy fast and allows you to read and write data stored in CSV, JSON, and Parquet files directly, without requiring you to load
them into the database first.

[dbt](http://getdbt.com) is the best way to manage a collection of data transformations written in SQL or Python for analytics
and data science. `dbt-duckdb` is the project that ties DuckDB and dbt together, allowing you to create a [Modern Data Stack In
A Box](https://duckdb.org/2022/10/12/modern-data-stack-in-a-box.html) or a simple and powerful data lakehouse with Python.

### Installation

This project is hosted on PyPI, so you should be able to install it and the necessary dependencies via:

`pip3 install dbt-duckdb`

The latest supported version targets `dbt-core` versions >= 1.8.x and `duckdb` version >= 1.4.4, and we work hard to ensure that newer
versions of DuckDB continue to work with the adapter as they are released. As a general policy, `dbt-duckdb` supports DuckDB releases
that are upstream-supported or within roughly six months of an LTS release's end-of-life.

### Configuring Your Profile

A super-minimal dbt-duckdb profile only needs *one* setting:

```yml
default:
  outputs:
    dev:
      type: duckdb
  target: dev
```

This will run your dbt-duckdb pipeline against an in-memory DuckDB database that will not be persisted after your run completes. This may
not seem very useful at first, but it turns out to be a powerful tool for a) testing out data pipelines, either locally or in CI jobs and
b) running data pipelines that operate purely on external CSV, Parquet, or JSON files. More details on how to work with external data files
in dbt-duckdb are provided in the docs on [reading and writing external files](#reading-and-writing-external-files).

To have your dbt pipeline persist relations in a DuckDB file, set the `path` field in your profile to the path
of the DuckDB file that you would like to read and write on your local filesystem. (For in-memory pipelines, the `path`
is automatically set to the special value `:memory:`). By default, the `path` is relative to your `profiles.yml` file location.
If the database doesn't exist at the specified `path`, DuckDB will automatically create it. E.g.:

```yml
default:
  outputs:
    dev:
      type: duckdb
       path: "dbt.duckdb"                   # local database
       # path: "ducklake:my_lake.ducklake"  # local DuckLake
  target: dev
```

`dbt-duckdb` also supports common profile fields like `schema` and `threads`, but the `database` property is special: its value is automatically set
to the basename of the file in the `path` argument with the suffix removed. For example, if the `path` is `/tmp/a/dbfile.duckdb`, the `database`
field will be set to `dbfile`. If you are running in in-memory mode, then the `database` property will be automatically set to `memory`.

#### Persisting dbt Docs as Comments

dbt model and column descriptions are not persisted to the database by default. If your project documents models in schema YAML files, enable
`persist_docs` so dbt-duckdb writes those descriptions as DuckDB relation and column comments:

```
models:
  +persist_docs:
    relation: true
    columns: true
```

Persisted comments are useful context for anyone exploring the database. They also help AI agents and other automated tools understand table
purpose, column meaning, and expected grain before they generate queries.

#### Using MotherDuck

As of `dbt-duckdb` 1.5.2, you can connect to a DuckDB instance running on [MotherDuck](http://www.motherduck.com) by setting your `path` to use a [md:<database> connection string](https://motherduck.com/docs/getting-started/connect-query-from-python/installation-authentication), just as you would with the DuckDB CLI
or the Python API.

You can pass your [MotherDuck token](https://motherduck.com/docs/key-tasks/authenticating-and-connecting-to-motherduck/authenticating-to-motherduck/) via the `motherduck_token` property in your profile
(it may also be set in the `settings` dictionary, as a `motherduck_token` query parameter on the `path`, or via the `motherduck_token` environment variable):

```yaml
default:
  outputs:
    dev:
      type: duckdb
      path: "md:my_db"
      motherduck_token: "{{ env_var('MOTHERDUCK_TOKEN') }}"
  target: dev
```

To connect to [DuckLakes hosted on MotherDuck](https://motherduck.com/docs/concepts/ducklake/) you need to declare them as DuckLakes with `is_ducklake: true` in your `profiles.yml`.

```yml
default:
  outputs:
    dev:
      type: duckdb
      path: "md:my_ducklake"
      is_ducklake: true
      motherduck_token: "{{ env_var('MOTHERDUCK_TOKEN') }}"
  target: dev
```

MotherDuck databases generally work the same way as local DuckDB databases from the perspective of dbt, but
there are a [few differences to be aware of](https://motherduck.com/docs/architecture-and-capabilities#considerations-and-limitations):

#### DuckDB Extensions, Settings, and Filesystems

You can install and load any core [DuckDB extensions](https://duckdb.org/docs/extensions/overview) by listing them in
the `extensions` field in your profile as a string. You can also set any additional [DuckDB configuration options](https://duckdb.org/docs/sql/configuration)
via the `settings` field, including options that are supported in the loaded extensions. You can also configure extensions from outside of the core
extension repository (e.g., a community extension) by configuring the extension as a `name`/`repo` pair:

```
default:
  outputs:
    dev:
      type: duckdb
      path: /tmp/dbt.duckdb
      extensions:
        - httpfs
        - parquet
        - name: h3
          repo: community
        - name: uc_catalog
          repo: core_nightly
  target: dev
```

After attaching databases and creating any required temporary schemas, the adapter applies database-wide settings
(such as `temp_directory` or `memory_limit`) once per database open, in profile order. The remaining settings apply
to each new connection. If you use `lock_configuration: true`, list it last in `settings`. DuckDB may reject
per-connection settings once the configuration is locked.

For options needed at database open or before loading extensions or attaching databases, use `config_options`.
The adapter passes this dictionary to `duckdb.connect` as `config`:

```
default:
  outputs:
    dev:
      type: duckdb
      path: /tmp/dbt.duckdb
      config_options:
        allow_unsigned_extensions: true
  target: dev
```

With DuckDB 2.0 or later, you can also install and load extensions from a [custom, signed extension repository](https://duckdb.org/docs/2.0/extensions/extension_repositories)
by declaring it in the `extension_repositories` field and then referring to it by name in `extensions`. Host-based repositories
that publish `.well-known/duckdb-extension-repo.json` (such as `aws.amazon.com`, DuckDB 2.0.1+) can be listed by domain name
without a `prefix`:

```
default:
  outputs:
    dev:
      type: duckdb
      path: /tmp/dbt.duckdb
      extension_repositories:
        - aws.amazon.com
        - name: query_farm
          prefix: https://duckdb-extensions.query.farm
          # Optional: pin the repository's public key instead of fetching it on first use
          # public_key: "{{ env_var('QUERY_FARM_PUBKEY') }}"
      extensions:
        - httpfs
        - name: athena
          repo: aws.amazon.com
        - name: a5
          repo: query_farm
  target: dev
```

dbt-duckdb registers each repository before it installs any extensions, and sets `allow_extension_repositories = 'allowed'`
on the connection, since DuckDB requires it to install from a custom repository. Repository names are case-insensitive. Registered repositories persist (in DuckDB's `extension_repository_directory`), so on later runs
dbt-duckdb reuses a repository with the same name, and raises an error instead of changing its trust configuration if its
`prefix` or pinned `public_key` doesn't match the profile. Use `DROP EXTENSION REPOSITORY` to reset one. Declaring repositories is
an error if `allow_extension_repositories` is set to `'forbidden'`.

To use the [DuckDB Secrets Manager](https://duckdb.org/docs/configuration/secrets_manager.html), you can use the `secrets` field. For example, to be able to connect to S3 and read/write
Parquet files using an AWS access key and secret, your profile would look something like this:

```
default:
  outputs:
    dev:
      type: duckdb
      path: /tmp/dbt.duckdb
      extensions:
        - httpfs
        - parquet
      secrets:
        - type: s3
          region: my-aws-region
          key_id: "{{ env_var('S3_ACCESS_KEY_ID') }}"
          secret: "{{ env_var('S3_SECRET_ACCESS_KEY') }}"
  target: dev
```

As of version `1.4.1`, we have added (experimental!) support for DuckDB's (experimental!) support for filesystems
implemented via [fsspec](https://duckdb.org/docs/guides/python/filesystems.html). The `fsspec` library provides
support for reading and writing files from a [variety of cloud data storage systems](https://filesystem-spec.readthedocs.io/en/latest/api.html#other-known-implementations)
including S3, GCS, and Azure Blob Storage. You can configure a list of fsspec-compatible implementations for use with your dbt-duckdb project by installing the relevant Python modules
and configuring your profile like so:

```
default:
  outputs:
    dev:
      type: duckdb
      path: /tmp/dbt.duckdb
      filesystems:
        - fs: s3
          anon: false
          key: "{{ env_var('S3_ACCESS_KEY_ID') }}"
          secret: "{{ env_var('S3_SECRET_ACCESS_KEY') }}"
          client_kwargs:
            endpoint_url: "http://localhost:4566"
  target: dev
```

Here, the `filesystems` property takes a list of configurations, where each entry must have a property named `fs` that indicates which `fsspec` protocol
to load (so `s3`, `gcs`, `abfs`, etc.) and then an arbitrary set of other key-value pairs that are used to configure the `fsspec` implementation. You can see a simple example project that
illustrates the usage of this feature to connect to a Localstack instance running S3 from dbt-duckdb [here](https://github.com/jwills/s3-demo).

#### Fetching credentials from context

Instead of specifying the credentials through the settings block, you can also use the `CREDENTIAL_CHAIN` secret provider. This means that you can use any supported mechanism from AWS to obtain credentials (e.g., web identity tokens). You can read more about the secret providers [here](https://duckdb.org/docs/configuration/secrets_manager.html#secret-providers). To use the `CREDENTIAL_CHAIN` provider and automatically fetch credentials from AWS, specify the `provider` in the `secrets` key:

```
default:
  outputs:
    dev:
      type: duckdb
      path: /tmp/dbt.duckdb
      extensions:
        - httpfs
        - parquet
      secrets:
        - type: s3
          provider: credential_chain
  target: dev
```

#### Scoped credentials by storage prefix

Secrets can be scoped, such that different storage path can use different credentials.

```
default:
  outputs:
    dev:
      type: duckdb
      path: /tmp/dbt.duckdb
      extensions:
        - httpfs
        - parquet
      secrets:
        - type: s3
          provider: credential_chain
          scope: [ "s3://bucket-in-eu-region", "s3://bucket-2-in-eu-region" ]
          region: "eu-central-1"
        - type: s3
          region: us-west-2
          scope: "s3://bucket-in-us-region"
```

When fetching a secret for a path, the secret scopes are compared to the path, returning the matching secret for the path. In the case of multiple matching secrets, the longest prefix is chosen.

#### Attaching Additional Databases

DuckDB supports [attaching additional databases](https://duckdb.org/docs/sql/statements/attach.html) to your dbt-duckdb run so that you can read
and write from multiple databases. Additional databases may be configured via the `attach` argument
in your profile that was added in dbt-duckdb `1.4.0`:

```
default:
  outputs:
    dev:
      type: duckdb
      path: /tmp/dbt.duckdb
      attach:
        - path: /tmp/other.duckdb
        - path: ./yet/another.duckdb
          alias: yet_another
        - path: s3://yep/even/this/works.duckdb
          read_only: true
        - path: sqlite.db
          type: sqlite
        - path: postgresql://username@hostname/dbname
          type: postgres
        # Using the options dict for arbitrary ATTACH options
        - path: /tmp/special.duckdb
          options:
            cache_size: 1GB
            threads: 4
            enable_fsst: true
```

For DuckLake, use `ducklake:` for local lakes. For MotherDuck-managed DuckLake use `md:` with `is_ducklake: true`.
An attachment whose `type` (or `options.type`) is `ducklake` is recognized as a DuckLake database as well.

```yaml
attach:
  - path: "ducklake:my_ducklake.ddb" # local
  - path: "md:my_other_ducklake"     # MotherDuck
    is_ducklake: true
```

The attached databases may be referred to in your dbt sources and models by either the basename of the database file minus its suffix (e.g., `/tmp/other.duckdb` is the `other` database
and `s3://yep/even/this/works.duckdb` is the `works` database) or by an alias that you specify (so the `./yet/another.duckdb` database in the above configuration is referred to
as `yet_another` instead of `another`.) The `database` property of the profile may also be set to one of these names to make an attached database the
default target for your models. Note that these additional databases do not necessarily have to be DuckDB files: DuckDB's storage and catalog engines are pluggable, and
DuckDB ships with support for reading and writing from attached databases. You can indicate the type of the database you are connecting to via the `type` argument,
which currently supports `duckdb`, `sqlite` and `postgres`. For an attachment of a type other than `duckdb` (or `ducklake`), the `path` is typically a connection string
rather than a database file, so such an attachment can only be used as the profile's `database` through an `alias`.

##### Arbitrary ATTACH Options

As DuckDB continues to add new attachment options, you can use the `options` dictionary to specify any additional key-value pairs that will be passed to the `ATTACH` statement. This allows you to take advantage of new DuckDB features without waiting for explicit support in dbt-duckdb:

```
attach:
  # Standard way using direct fields
  - path: /tmp/db1.duckdb
    type: sqlite
    read_only: true

  # New way using options dict (equivalent to above)
  - path: /tmp/db2.duckdb
    options:
      type: sqlite
      read_only: true

  # Mix of both (no conflicts allowed)
  - path: /tmp/db3.duckdb
    type: sqlite
    options:
      block_size: 16384

  # Using options dict for future DuckDB attachment options
  - path: /tmp/db4.duckdb
    options:
      type: duckdb
      # Example: hypothetical future options DuckDB might add
      compression: lz4
      memory_limit: 2GB
```

Note: If you specify the same option in both a direct field (`type`, `secret`, `read_only`) and in the `options` dict, dbt-duckdb will raise an error to prevent conflicts.

##### Catalog Capabilities

Attached catalogs differ in what DDL they support, so dbt-duckdb resolves a small set of per-catalog capabilities and adapts its materializations accordingly. Each capability has a default based on the catalog type (for example, DuckLake catalogs default to `supports_rename: false` and `supports_drop_cascade: false`, since DuckLake tables are rebuilt in place and DuckLake rejects `DROP ... CASCADE`; Iceberg catalogs default to the same two and to `supports_transactions: false`). You can override any of them per attachment with a `capabilities` mapping, or for the primary database with a top-level `capabilities` mapping:

```yaml
attach:
  - path: "host=localhost dbname=ext"
    alias: ext
    type: postgres
    capabilities:
      supports_rename: false
      supports_transactions: false
```

The available capabilities are:

- `supports_rename`: whether tables and views can be renamed into place during a rebuild; when false, they are rebuilt in place under their final name.
- `supports_drop_cascade`: whether `DROP ... CASCADE` is accepted.
- `supports_transactions`: whether DDL and DML can run inside explicit `BEGIN`/`COMMIT` transactions; when false, schema DDL, seeds, tables, views, and incremental models run in autocommit. `dbt snapshot` (which uses dbt-core's default snapshot materialization) and `external` models still open a transaction for their main write statement, so profiles targeting a catalog that rejects `BEGIN` for those should also set `disable_transactions: true`.
- `supports_foreign_keys`: whether foreign key constraints are supported.
- `rebuild_indexes_on_alter`: whether indexes must be dropped and recreated around `ALTER TABLE` column changes.
- `native_partitioned_by`: whether `CREATE TABLE` accepts a native `PARTITIONED BY` clause (see "Create Table Options" below); defaults to `true` for Athena catalogs and `false` otherwise.
- `uses_remote_temp_schema`: whether incremental models and snapshots stage through a temporary schema (`dbt_temp`) inside the catalog instead of a local temporary table. Remote catalogs that enforce single-catalog writes (such as MotherDuck, Athena, or Quack) cannot `INSERT`, `UPDATE`, or `DELETE` into a remote table by reading from a local temporary table, so MotherDuck, Athena, and Quack catalogs default to `true`; set it on any other catalog that needs the same treatment. The staging table is dropped after the run.
- `supports_create_or_replace`: whether an in-place rebuild of a SQL table model (or a `--full-refresh` of an incremental model) replaces the table with a single `CREATE OR REPLACE TABLE ... AS` instead of dropping and re-creating it. Readers see the old table until the new one is committed, and a failed model leaves the old table in place. It applies to catalogs with `supports_rename: false`, and defaults to `true` for Iceberg catalogs on DuckDB 2.0.2 or later and `false` otherwise. Iceberg keeps the table's UUID, snapshot history, location, and any table property the model no longer sets; changing the location requires dropping the table first. Models with an enforced contract and Python models are still rebuilt the old way.

Capabilities on an attachment without an alias are resolved by the database name DuckDB derives from its path, which is only reliable for DuckDB-backed attachments (`duckdb` and `ducklake` types); set an `alias` for other types.

#### Configuring dbt-duckdb Plugins

dbt-duckdb has its own [plugin](dbt/adapters/duckdb/plugins/__init__.py) system to enable advanced users to extend
dbt-duckdb with additional functionality, including:

* Defining [custom Python UDFs](https://duckdb.org/docs/api/python/function.html) on the DuckDB database connection
so that they can be used in your SQL models
* Loading source data from [Excel](dbt/adapters/duckdb/plugins/excel.py), [Google Sheets](dbt/adapters/duckdb/plugins/gsheet.py), or [SQLAlchemy](dbt/adapters/duckdb/plugins/sqlalchemy.py) tables

You can find more details on [how to write your own plugins here](#writing-your-own-plugins). To configure a plugin for use
in your dbt project, use the `plugins` property on the profile:

```
default:
  outputs:
    dev:
      type: duckdb
      path: /tmp/dbt.duckdb
      plugins:
        - module: gsheet
          config:
            method: oauth
        - module: sqlalchemy
          alias: sql
          config:
            connection_url: "{{ env_var('DBT_ENV_SECRET_SQLALCHEMY_URI') }}"
        - module: path.to.custom_udf_module
```

Every plugin must have a `module` property that indicates where the `Plugin` class to load is defined. There is
a set of built-in plugins that are defined in [dbt.adapters.duckdb.plugins](dbt/adapters/duckdb/plugins/) that
may be referenced by their base filename (e.g., `excel` or `gsheet`), while user-defined plugins (which are
described later in this document) should be referred to via their full module path name (e.g. a `lib.my.custom` module that defines a class named `Plugin`.)

Each plugin instance has a name for logging and reference purposes that defaults to the name of the module
but that may be overridden by the user by setting the `alias` property in the configuration. Finally,
modules may be initialized using an arbitrary set of key-value pairs that are defined in the
`config` dictionary. In this example, we initialize the `gsheet` plugin with the setting `method: oauth` and we
initialize the `sqlalchemy` plugin (aliased as "sql") with a `connection_url` that is set via an environment variable.

The `gsheet` plugin also accepts the following optional config keys when `method: service`:

* `keyfile` — path to the service-account JSON key (defaults to gspread's `~/.config/gspread/service_account.json`).
* `impersonate` — a Google Workspace user's email to impersonate via [domain-wide delegation](https://developers.google.com/identity/protocols/oauth2/service-account#delegatingauthority), so the service account can read sheets on that user's behalf without sharing each file with the service account. Requires DWD to be enabled for the service account's client id in the Workspace admin console.
* `scopes` — the OAuth scopes granted to the impersonated credentials (defaults to read-only sheets + drive).

```yaml
      plugins:
        - module: gsheet
          config:
            method: service
            impersonate: analyst@your-workspace.com
            scopes:
              - https://www.googleapis.com/auth/drive.readonly
```

Please remember that using plugins may require you to add additional dependencies to the Python environment that your dbt-duckdb pipeline runs in:

* `excel` depends on `pandas`, and `openpyxl` or `xlsxwriter` to perform writes
* `gsheet` depends on `gspread` and `pandas`
* `iceberg` depends on `pyiceberg` and Python >= 3.10
* `sqlalchemy` depends on `pandas`, `sqlalchemy`, and the driver(s) you need

**Experimental:**

* `delta` depends on `deltalake`, [an example project](https://github.com/milicevica23/dbt-duckdb-delta-plugin-demo)

**Note:** Be aware that experimental features can change over time, and we would like your feedback on config and possible different use cases.

#### Using Local Python Modules

In dbt-duckdb 1.6.0, we added a new profile setting named `module_paths` that allows users to specify a list
of paths on the filesystem that contain additional Python modules that should be added to the Python processes'
`sys.path` property. This allows users to include additional helper Python modules in their dbt projects that
can be accessed by the running dbt process and used to define custom dbt-duckdb Plugins or library code that is
helpful for creating dbt Python models.

#### Retrying database operations

DuckDB operations can occasionally fail for transient reasons — for example, an `IOException` caused by a networking blip while reading remote files, or the database file being temporarily locked by another process. To make these failures recoverable instead of fatal to your dbt run, you can configure the `retries` field in your profile:

```
default:
  outputs:
    dev:
      type: duckdb
      path: /tmp/dbt.duckdb
      retries:
        connect_attempts: 5
        query_attempts: 3
        retryable_exceptions:
          - "IOException"
  target: dev
```

The `retries` block supports the following settings:

| Setting | Default | Description |
| --- | --- | --- |
| `connect_attempts` | `1` | The number of times to attempt the initial `duckdb.connect` call, which is useful for waiting for another process to release its lock on the database file. |
| `query_attempts` | `None` | The number of times to retry a query that fails with one of the `retryable_exceptions`. |
| `retryable_exceptions` | `["IOException"]` | The list of DuckDB exception types that should trigger a retry. |

### Behavior Flags

dbt-duckdb uses dbt's [behavior flags](https://docs.getdbt.com/reference/global-configs/behavior-changes) to roll out
changes that could break existing projects. Each flag is off by default, and you turn it on in `dbt_project.yml`:

```yaml
flags:
  duckdb_float_as_double: true
```

| Flag | Default | Description |
| --- | --- | --- |
| `duckdb_float_as_double` | `false` | DuckDB's `FLOAT` is a 4-byte single-precision type, while Postgres, Snowflake and BigQuery treat a bare `float` as 8-byte double precision. With the flag on, `dbt.type_float()` and seed `column_types` declared as `float` create `DOUBLE` columns instead, so a value like 19.99 is stored exactly. |

Things to know before turning on `duckdb_float_as_double`:

- Existing `FLOAT` columns change only when the table is fully rebuilt. A plain `dbt seed` keeps the existing column types until you run it with `--full-refresh`.
- Model contracts are not remapped. A contract that declares `data_type: float` for a column built with `dbt.type_float()` fails with a data type mismatch once the flag is on, so change the contract to `data_type: double`.
- Explicit `float4`, `real`, `float8` and `double` types are left as they are.

### Reading and Writing External Files

One of DuckDB's most powerful features is its ability to read and write CSV, JSON, and Parquet files directly, without needing to import/export
them from the database first.

#### Reading from external files

You may reference external files in your dbt models either directly or as dbt `source`s by configuring the `external_location`
in either the `meta` or the `config` option on the source definition. The difference is that settings under the `meta` option
will be propagated to the documentation for the source generated via `dbt docs generate`, but the settings under the `config`
option will not be. Any source settings that should be excluded from the docs should be specified via `config`, while any
options that you would like to be included in the generated documentation should live under `meta`.

```
sources:
  - name: external_source
    meta:
      external_location: "s3://my-bucket/my-sources/{name}.parquet"
    tables:
      - name: source1
      - name: source2
```

Here, the `meta` options on `external_source` defines `external_location` as an [f-string](https://peps.python.org/pep-0498/) that
allows us to express a pattern that indicates the location of any of the tables defined for that source. So a dbt model like:

```
SELECT *
FROM {{ source('external_source', 'source1') }}
```

will be compiled as:

```
SELECT *
FROM 's3://my-bucket/my-sources/source1.parquet'
```

If one of the source tables deviates from the pattern or needs some other special handling, then the `external_location` can also be set on the `meta`
options for the table itself, for example:

```
sources:
  - name: external_source
    meta:
      external_location: "s3://my-bucket/my-sources/{name}.parquet"
    tables:
      - name: source1
      - name: source2
        config:
          external_location: "read_parquet(['s3://my-bucket/my-sources/source2a.parquet', 's3://my-bucket/my-sources/source2b.parquet'])"
```

In this situation, the `external_location` setting on the `source2` table will take precedence, so a dbt model like:

```
SELECT *
FROM {{ source('external_source', 'source2') }}
```

will be compiled to the SQL query:

```
SELECT *
FROM read_parquet(['s3://my-bucket/my-sources/source2a.parquet', 's3://my-bucket/my-sources/source2b.parquet'])
```

Note that the value of the `external_location` property does not need to be a path-like string; it can also be a function
call, which is helpful in the case that you have an external source that is a CSV file which requires special handling for DuckDB to load it correctly:

```
sources:
  - name: flights_source
    tables:
      - name: flights
        config:
          external_location: "read_csv('flights.csv', types={'FlightDate': 'DATE'}, names=['FlightDate', 'UniqueCarrier'])"
          formatter: oldstyle
```

Note that we need to override the default `str.format` string formatting strategy for this example
because the `types={'FlightDate': 'DATE'}` argument to the `read_csv` function will be interpreted by
`str.format` as a template to be matched on, which will cause a `KeyError: "'FlightDate'"` when we attempt
to parse the source in a dbt model. The `formatter` configuration option for the source indicates whether
we should use `newstyle` string formatting (the default), `oldstyle` string formatting, or `template` string
formatting. You can read up on the strategies the various string formatting techniques use at this
[Stack Overflow answer](https://stackoverflow.com/questions/13451989/pythons-many-ways-of-string-formatting-are-the-older-ones-going-to-be-depre) and see examples of their use
in this [dbt-duckdb integration test](https://github.com/duckdb/dbt-duckdb/blob/main/tests/functional/adapter/test_sources.py).

#### Writing to external files

We support creating dbt models that are backed by external files via the `external` materialization strategy:

```
{{ config(materialized='external', location='local/directory/file.parquet') }}
SELECT m.*, s.id IS NOT NULL as has_source_id
FROM {{ ref('upstream_model') }} m
LEFT JOIN {{ source('upstream', 'source') }} s USING (id)
```

| Option | Default | Description
| :---:    |  :---:    | ---
| location | [external_location](dbt/include/duckdb/macros/utils/external_location.sql) macro | The path to write the external materialization to. See below for more details.
| format | parquet | The format of the external file (parquet, csv, or json)
| delimiter | ,    | For CSV files, the delimiter to use for fields.
| options | None | Any other options to pass to DuckDB's `COPY` operation (e.g., `partition_by`, `codec`, etc.; `partition_by` with `format='json'` requires DuckDB >= 1.5.0)
| glue_register | false | If true, try to register the file created by this model with the AWS Glue Catalog.
| glue_database | default | The name of the AWS Glue database to register the model with.
| partition_columns | [] | For Glue registration, the ordered list of partition keys and their values for this model run.

If the `location` argument is specified, it must be a filename (or S3 bucket/path), and dbt-duckdb will attempt to infer
the `format` argument from the file extension of the `location` if the `format` argument is unspecified (this functionality was
added in version 1.4.1.)

If the `location` argument is _not_ specified, then the external file will be named after the model.sql (or model.py) file that defined it
with an extension that matches the `format` argument (`parquet`, `csv`, or `json`). By default, the external files are created
relative to the current working directory, but you can change the default directory (or S3 bucket/prefix) by specifying the
`external_root` setting in your DuckDB profile.

Unfortunately incremental materialization strategies are not yet supported for `external` models.

##### Registering a partition in AWS Glue

Set `partition_columns` to a list of mappings with the case-sensitive keys
`Name`, `Type`, and `Value`. `Name` and `Type` define each Glue partition key;
`Value` is the string value to register for that key.

```sql
{{ config(
    materialized='external',
    location='s3://example-bucket/events',
    format='parquet',
    glue_register=true,
    glue_database='analytics',
    partition_columns=[{'Name': 'run_date', 'Type': 'string', 'Value': '2026-12-03'}],
    options={'partition_by': 'run_date'}
) }}

select 1 as event_id, '2026-12-03' as run_date
```

The two settings do different jobs: DuckDB's `options.partition_by` writes the
partitioned files, and `partition_columns` tells Glue which partition to register.
The Glue plugin constructs the partition location by appending `Name=Value`
components to `location` in list order. For multiple keys, list them in the same
order as the partition directories. Registration supplies one partition at a
time when the plugin creates or updates the Glue table. It does not discover
partitions written by DuckDB or register new partitions on every model run.


##### How Glue registration works

Glue registration requires `boto3`, which is installed by `pip install dbt-duckdb[glue]`.
Configure the `glue` plugin in `profiles.yml`:

```yaml
      plugins:
        - module: glue
          config:
            glue_database: analytics
            delimiter: ","
```

Then enable it on an `external` model with `plugin='glue'` (or the plugin's `alias` if
you configured one):

```sql
{{ config(materialized='external', location='s3://example-bucket/events.parquet', plugin='glue') }}
```

The older `glue_register=true` / `glue_database` model options are still supported as a
legacy shorthand (loading the plugin on demand without a `plugins:` entry), but are
planned for deprecation in favor of the `plugins:` configuration above.

**Credentials and region.** The Glue client uses the first of these that applies:

1. an `s3` secret in the profile's `secrets` (using its `key_id`, `secret`, `session_token` and `region`), provided the secret's `provider` is `config` (the default);
2. the profile `settings` `s3_access_key_id`, `s3_secret_access_key`, `s3_session_token` and `s3_region`;
3. otherwise [boto3's default credential chain](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html), for example `AWS_PROFILE` or the `AWS_*` environment variables.

**Supported formats.** Only `parquet` and `csv` models can be registered. Other formats
(for example `json`) fail with `Format ... is not supported in Glue registrar`.

**Table location.** For a model without `partition_columns`, the Glue table points at the
folder that contains the written file (for `s3://bucket/p/events.parquet`, that is
`s3://bucket/p`). With `partition_columns`, the table points at `location` itself and each
registered partition at `location/Name=Value`.

**Re-runs.** For a model without `partition_columns`, an existing Glue table is updated
(a new table version is created) only when the model's column list has changed.

**CSV models.** The table is registered with the delimiter that the file was written with
and, unless `header` is false, with `skip.header.line.count=1` so that Athena and other Hive
readers do not return the header row as data. The delimiter is taken from the model's
`delimiter` setting first, then from the `delimiter`, `delim` or `sep` key of `options`
(keys are case-insensitive), and otherwise from the plugin's `delimiter` setting, which defaults to `,`.
`header` is read from `options` and defaults to true.

**Column types.** DuckDB column types are converted to Glue types as follows.

| DuckDB type | Glue type |
| :--- | :--- |
| `TINYINT` | `tinyint` |
| `SMALLINT`, `UTINYINT` | `smallint` |
| `INTEGER`, `USMALLINT` | `int` |
| `BIGINT`, `UINTEGER` | `bigint` |
| `FLOAT` | `float` |
| `DOUBLE` | `double` |
| `DECIMAL(p,s)` | `decimal(p,s)` |
| `BOOLEAN` | `boolean` |
| `VARCHAR`, `UUID`, `JSON`, `TIME`, `TIMETZ`, `ENUM` | `string` |
| `DATE` | `date` |
| `TIMESTAMP`, `TIMESTAMP WITH TIME ZONE`, `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP_NS` | `timestamp` |
| `BLOB` | `binary` |
| `T[]` | `array<T>` |
| `MAP(K, V)` | `map<K,V>` |
| `STRUCT(a T, ...)` | `struct<a:T,...>` (nested types convert recursively) |

`HUGEINT`, `UHUGEINT`, `UBIGINT` and `INTERVAL` have no Glue equivalent, so registering a
model with such a column raises an error; cast the column in the model first.


#### Incremental Strategy Configuration

dbt-duckdb supports the `delete+insert`, `append`, `merge`, and `microbatch` strategies for incremental `table` models.

* The `merge` strategy requires DuckDB >= 1.4.0 and provides access to DuckDB's native MERGE statement.
* The `microbatch` strategy requires dbt-core's microbatch support (dbt-core >= 1.9).

**Append Strategy:**

| Configuration | Type | Default | Description
| :---: | :---: | :---: | ---
| `incremental_predicates` | list | null | SQL conditions to filter which records get appended

Example:

```yaml
models:
  - name: my_incremental_model
    config:
      materialized: incremental
      incremental_strategy: append
      incremental_predicates: ["created_at > (select max(created_at) from {{ this }})"]
```


**Delete+Insert Strategy:**

| Configuration | Type | Default | Description
| :---: | :---: | :---: | ---
| `unique_key` | string/list | required | Column(s) used to identify records for deletion
| `incremental_predicates` | list | null | SQL conditions to filter the delete and insert operations

Example:

```yaml
models:
  - name: my_incremental_model
    config:
      materialized: incremental
      incremental_strategy: delete+insert
      unique_key: id  # or ['id', 'date'] for composite keys
      incremental_predicates: ["updated_at >= '2023-01-01'"]
```


**Microbatch Strategy:**

Microbatch runs incremental builds in time-based batches (using a configured `event_time` column) and generates per-batch `delete` + `insert` statements scoped to the batch window. Note that microbatching is most performant for physically _partitioned_ tables, for example on a DuckLake, but it is not necessarily the best strategy for DuckDB tables or Parquet files that work with row groups.

Important: dbt-duckdb does not support `unique_key` with `incremental_strategy: microbatch`. Microbatch does not do key-based upserts, and specifying `unique_key` is ignored/misleading. If you need key-based upserts, use `incremental_strategy: merge`.

| Configuration | Type | Default | Description
| :---: | :---: | :---: | ---
| `event_time` | string | required | Name of the timestamp column used for microbatch windowing
| `begin` | string | required | Start time for batching (for example `YYYY-MM-DD`)
| `batch_size` | string | required | Batch grain (for example `day`, `hour`)
| `incremental_predicates` | list | null | Optional additional predicates applied within each batch

Example:

```yaml
models:
  - name: my_microbatch_model
    config:
      materialized: incremental
      incremental_strategy: microbatch
      event_time: event_time
      begin: '2025-01-01'
      batch_size: day
      incremental_predicates: ["country = 'US'"]
```

> [!TIP]
> Microbatching might not always be best option from a performance perspective. Consider that DuckDB operates on row groups, not physical partitions (unless you have explicitly partitioned data in a DuckLake). While you can do batch processing in parallel, more threads with more batches in parallel does not always equal better performance as row groups might not align 1-1 with the batches. Be sure to test different amounts of threads to match your use case.

#### Indexes on DuckDB Models

Set `indexes` on a DuckDB `table` or `incremental` model to create indexes
along with the model. Each entry lists its `columns` and can set `unique`
to create a unique index. For example, in `models/customers.sql`:

```sql
{{ config(
    materialized='table',
    indexes=[{'columns': ['customer_id'], 'unique': True}],
) }}

select 1 as customer_id
union all
select 2 as customer_id
```

Use this option for DuckDB tables, not DuckLake tables, which do not support indexes.

With `on_schema_change: sync_all_columns`, an incremental run that removes a column
or changes its type fails if an index is on that column; run the model with
`--full-refresh` to apply that change.

#### DuckLake Partitioning and Sort Order

For DuckLake-backed tables (including MotherDuck-managed DuckLake), you can configure the physical layout of `table` or `incremental` models with two settings:

- `partitioned_by` (alias: `partition_by`) — physical partition keys
- `sorted_by` (alias: `sort_by`) — sort keys applied at write time (requires DuckDB >= 1.5.0)

Either can be set on its own, or both together. Both settings only apply to DuckLake relations; on non-DuckLake targets they are ignored with a warning, unless the target catalog opts in to native `PARTITIONED BY` (see "Create Table Options" below).

```sql
{{ config(
    materialized='table',
    partitioned_by=['event_day'],
    sorted_by=['event_time']
) }}

select
  *,
  date_trunc('day', event_time) as event_day
from {{ ref('upstream_model') }}
```

Each `partitioned_by` entry is rendered as written, so quote identifiers in the config when needed, for example `partitioned_by=['"field name"', 'day("event time")']`. DuckDB/DuckLake validates which partition functions and arguments are supported.

DuckLake applies these via `ALTER TABLE ... SET PARTITIONED BY (...)` and `ALTER TABLE ... SET SORTED BY (...)`, and they only affect new data. For first builds and full refreshes, dbt-duckdb creates an empty table, sets partitioning and/or sort order, then inserts data so the initial load is laid out as configured. For incremental runs that only insert/update, no ALTER is issued. See the DuckLake docs for [partitioning](https://ducklake.select/docs/stable/duckdb/advanced_features/partitioning) and [sorted tables](https://ducklake.select/docs/stable/duckdb/advanced_features/sorted_tables).

Example partitions (day, month, year, hour):

```sql
{{ config(materialized='table', partitioned_by=['event_day', 'event_month', 'event_year', 'event_hour']) }}

select
  *,
  date_trunc('day', event_time) as event_day,
  date_trunc('month', event_time) as event_month,
  date_trunc('year', event_time) as event_year,
  date_trunc('hour', event_time) as event_hour
from {{ ref('upstream_model') }}
```

#### Create Table Options

External DuckDB catalog extensions (Iceberg REST, Unity Catalog, Polaris, Athena, ...) often need catalog-specific clauses on `CREATE TABLE`, such as `WITH (type = 'ICEBERG', location = 's3://...')` or a native `PARTITIONED BY (...)`. dbt-duckdb renders table-level options between the relation (and column list, when one is present) and the `AS` clause of every `CREATE TABLE` it generates, including seed tables. There are two ways to supply them:

- Set the `table_properties` config on a model or seed; its value must be a string and is rendered verbatim:

  ```sql
  {{ config(
      materialized='table',
      table_properties="with (type = 'iceberg', location = 's3://bucket/table')"
  ) }}
  ```

- Override the `duckdb__create_table_options(relation, temporary)` macro in your project to inject clauses per relation (for example, based on `relation.database`). The override replaces the default `table_properties` rendering.

For catalogs that support a native `PARTITIONED BY` clause on `CREATE TABLE` (rather than DuckLake's post-create `ALTER TABLE ... SET PARTITIONED BY`), opt the catalog in with the `native_partitioned_by` capability — in an attachment's `capabilities` mapping, or in the top-level `capabilities` mapping for the primary database:

```yaml
outputs:
  dev:
    type: duckdb
    path: dev.duckdb
    attach:
      - path: warehouse
        type: iceberg
        alias: iceberg_cat
        options:
          endpoint: https://catalog.example.com
        capabilities:
          native_partitioned_by: true
```

A model's `partitioned_by` config then renders as `PARTITIONED BY (...)` in the `CREATE TABLE` statement for relations in that catalog (before any `table_properties`/hook options, since DuckDB only accepts `PARTITIONED BY (...)` ahead of `WITH (...)`), instead of being warned about and ignored. DuckLake catalogs keep using `ALTER TABLE ... SET PARTITIONED BY`, and catalogs without the opt-in keep the previous warn-and-ignore behavior. Local temporary tables never receive table options; remote `dbt_temp` staging tables skip a model's static `table_properties` (so a pinned storage location is not reused for staging) but still invoke a `duckdb__create_table_options` macro override. Note: `partitioned_by` on a seed targeting a DuckLake catalog is currently ignored, since seeds do not run DuckLake's post-create ALTER step.

**Merge Strategy (DuckDB >= 1.4.0):**

The merge strategy leverages DuckDB's native MERGE statement to efficiently synchronize data between your incremental model and the target table. This strategy offers three configuration approaches: basic configuration (using simple options), enhanced configuration with explicit column control, and fully custom merge clauses.

**Basic Configuration (Default Behavior):**

When you specify only `unique_key`, dbt-duckdb uses DuckDB's `UPDATE BY NAME` and `INSERT BY NAME` operations, which automatically match columns by name between source and target tables.

```yaml
models:
  - name: my_incremental_model
    config:
      materialized: incremental
      incremental_strategy: merge
      unique_key: id  # or ['id', 'date'] for composite keys
```

This generates SQL equivalent to:

```sql
MERGE INTO target AS DBT_INTERNAL_DEST
USING source AS DBT_INTERNAL_SOURCE
ON (DBT_INTERNAL_SOURCE.id = DBT_INTERNAL_DEST.id)
WHEN MATCHED THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME
```

With `on_schema_change: ignore` (the default), a column the model adds is left out of the target table, as with the other strategies: the `UPDATE` and `INSERT` then name the columns both tables share instead of using `BY NAME`.

**Enhanced Configuration:**

These options extend the basic merge behavior with additional control over which records get updated or inserted, which columns are affected, and how values are set.

| Configuration | Type | Default | Description
| :---: | :---: | :---: | ---
| `unique_key` | string/list | required | Column(s) used for the MERGE join condition
| `incremental_predicates` | list | null | Additional SQL conditions to filter the MERGE operation
| `merge_on_using_columns` | list | null | Columns for USING clause syntax instead of ON for the join condition
| `merge_update_condition` | string | null | SQL condition to control when matched records are updated
| `merge_insert_condition` | string | null | SQL condition to control when unmatched records are inserted
| `merge_update_columns` | list | null | Specific columns to update
| `merge_exclude_columns` | list | null | Columns to exclude from updates
| `merge_update_set_expressions` | dict | null | Custom expressions for column updates
| `merge_returning_columns` | list | null | Columns to return from the MERGE operation

**Example with Enhanced Options:**

```yaml
models:
  - name: my_incremental_model
    config:
      materialized: incremental
      incremental_strategy: merge
      unique_key: id
      merge_update_condition: "DBT_INTERNAL_DEST.age < DBT_INTERNAL_SOURCE.age"
      merge_insert_condition: "DBT_INTERNAL_SOURCE.status != 'inactive'"
      merge_update_columns: ['name', 'age', 'status']
      merge_exclude_columns: ['created_at']
      merge_update_set_expressions:
        updated_at: "CURRENT_TIMESTAMP"
        version: "COALESCE(DBT_INTERNAL_DEST.version, 0) + 1"
```

**Custom Merge Clauses:**

For maximum flexibility, use `merge_clauses` to define custom `when_matched` and `when_not_matched` behaviors.  This is especially helpful in more complex scenarios where you have more than one action, multiple conditions, or error handling within a `when_matched` or `when_not_matched` clause.

*Supported When Matched Actions and Modes:*
- `update`: Update the matched record
  - `mode: by_name`: Use `UPDATE BY NAME` (default)
  - `mode: by_position`: Use `UPDATE BY POSITION`
  - `mode: star`: Use `UPDATE SET *`
  - `mode: explicit`: Use explicit column list with custom expressions
    - `update.include`: List of columns to include in the update
    - `update.exclude`: List of columns to exclude from the update
    - `update.set_expressions`: Dictionary of column-to-expression mappings for custom update values
- `delete`: Delete the matched record
- `do_nothing`: Skip the matched record
- `error`: Raise an error for matched records
  - `error_message`: Optional custom error message

*Supported When Not Matched Actions and Modes:*
- `insert`: Insert the unmatched record
  - `mode: by_name`: Use `INSERT BY NAME` (default)
  - `mode: by_position`: Use `INSERT BY POSITION`
  - `mode: star`: Use `INSERT *`
  - `mode: explicit`: Use explicit column and value lists
    - `insert.columns`: List of column names for the INSERT statement
    - `insert.values`: List of values/expressions corresponding to the columns
- `update`: Update unmatched records (for WHEN NOT MATCHED BY SOURCE scenarios)
  - `set_expressions`: Dictionary of column-to-expression mappings
- `delete`: Delete unmatched records
- `do_nothing`: Skip the unmatched record
- `error`: Raise an error for unmatched records
  - `error_message`: Optional custom error message

**Example with Custom Merge Clauses:**

```yaml
models:
  - name: my_incremental_model
    config:
      materialized: incremental
      incremental_strategy: merge
      unique_key: id
      merge_clauses:
        when_matched:
          - action: update
            mode: explicit
            condition: "DBT_INTERNAL_SOURCE.status = 'active'"
            update:
              include: ['name', 'email', 'status']
              exclude: ['created_at']
              set_expressions:
                updated_at: "CURRENT_TIMESTAMP"
                version: "COALESCE(DBT_INTERNAL_DEST.version, 0) + 1"
          - action: delete
            condition: "DBT_INTERNAL_SOURCE.status = 'deleted'"
        when_not_matched:
          - action: insert
            mode: explicit
            insert:
              columns: ['id', 'name', 'email', 'created_at']
              values: ['DBT_INTERNAL_SOURCE.id', 'DBT_INTERNAL_SOURCE.name', 'DBT_INTERNAL_SOURCE.email', 'CURRENT_TIMESTAMP']
```

**DuckLake Restrictions:**

When using DuckLake (attached DuckLake databases), MERGE statements are limited to a single UPDATE or DELETE action in `when_matched` clauses due to DuckLake's current MERGE implementation constraints.

**Table Aliases:**

In conditions and expressions, use these table aliases:
- `DBT_INTERNAL_SOURCE`: References the incoming data (your model's SELECT)
- `DBT_INTERNAL_DEST`: References the existing target table

#### Re-running external models with an in-memory version of dbt-duckdb
When using `:memory:` as the DuckDB database, subsequent dbt runs can fail when selecting a subset of models that depend on external tables. This is because external files are only registered as  DuckDB views when they are created, not when they are referenced. To overcome this issue we have provided the `register_upstream_external_models` macro that can be triggered at the beginning of a run. To enable this automatic registration, place the following in your `dbt_project.yml` file:

```yaml
on-run-start:
  - "{{ register_upstream_external_models() }}"
```

The macro reads each upstream model back from its files. When those files are CSV, JSON,
or Parquet written with `partition_by` or `per_thread_output`, a model that returns no
rows is stored as a single row of NULLs, and the macro leaves that row out. A model
whose only row is NULL in every column is stored the same way, so it also reads as
empty in a command that does not build it.

### `table_function` Materialization

dbt-duckdb also provides a custom table_function materialization to use DuckDB's Table Function / Table Macro feature to provide parameterized views.

Why use this materialization?
* Late binding of functions means that the underlying table can change (have new columns added) and the function does not need to be recreated.
  * (With a view, the create view statement would need to be re-run).
  * This allows for skipping parts of the dbt DAG, even if the underlying table changed.
* Parameters can force filter pushdown
* Functions can provide advanced features like dynamic SQL (the query and query_table functions)


Example table_function creation with 0 parameters:
```sql
{{
    config(
        materialized='table_function'
    )
}}
select * from {{ ref("example_table") }}
```

Example table_function invocation (note the parentheses are needed even with 0 parameters!):
```sql
select * from {{ ref("my_table_function") }}()
```

Example table_function creation with 2 parameters:
```sql
{{
    config(
        materialized='table_function',
        parameters=['where_a', 'where_b']
    )
}}
select *
from {{ ref("example_table") }}
where 1=1
    and a = where_a
    and b = where_b
```

Example table_function with 2 parameters invocation:
```sql
select * from {{ ref("my_table_function_with_parameters") }}(1, 2)
```

### `materialized_view` Materialization

_Requires DuckDB 2.0 or later._

The `materialized_view` materialization builds a table from the model's SQL and then uses DuckDB [triggers](https://duckdb.org/docs/stable/sql/statements/create_trigger) to keep it current. dbt creates `AFTER INSERT | UPDATE | DELETE ... FOR EACH STATEMENT` triggers on every table the model reads through `ref()` or `source()` (including tables reached through ephemeral models). Every write to one of those tables (an `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `COPY FROM`, or a dbt incremental or seed load) refreshes the view in the same transaction, and a refresh that fails rolls the write back. With one writer at a time, readers never see the source and the view disagree. Concurrent writers are not safe: two transactions that write to upstreams at the same time each refresh the view from a snapshot that doesn't include the other's rows, so the view can end up with duplicate or partial rows (for example two rows for a new `refresh_key`). Later `dbt run`s don't fix that, since nothing about the view changed; `dbt run --full-refresh -s <view>` rebuilds it from the current upstream rows.

```sql
{{ config(materialized='materialized_view') }}
select customer_id, sum(amount) as total, count(*) as orders
from {{ source('shop', 'orders') }}
group by all
```

Two settings control the refresh. `refresh` picks how much a write recomputes, and `refresh_strategy` picks how the recomputed rows are applied. All four combinations work.

| `refresh` | What a write recomputes | Config |
|---|---|---|
| `full` (default) | The whole model. | `refresh_key` optional |
| `keyed` | Only the `refresh_key` values in the rows the write touched (from the trigger's `OLD TABLE` / `NEW TABLE`). Use it when the model groups by a key that also exists in its upstream tables. | `refresh_key` required |

| `refresh_strategy` | How a write applies it | Default |
|---|---|---|
| `merge` | One trigger per event running a `MERGE`. With `full` and no `refresh_key` every row is replaced; with a `refresh_key` only changed rows are updated. At most one `merge` view per upstream table. | |
| `delete+insert` | Two triggers per event: a `DELETE` of every row (`full`) or of the touched keys (`keyed`), then an `INSERT` of the recomputed rows. | Default |

```sql
{{ config(materialized='materialized_view', refresh='keyed', refresh_key='customer_id', refresh_strategy='delete+insert') }}
select customer_id, sum(amount) as total
from {{ source('shop', 'orders') }}
group by all
```

Why `delete+insert` is the default: DuckDB 2.0.x has a bug where every write to a table that has two `MERGE` triggers for the same event fails with `INTERNAL Error: Failed to bind column reference ""`. That happens as soon as two `merge` views share an upstream table. The bug is fixed in DuckDB 2.1, but dbt doesn't check the DuckDB version, so it always guards against it: `delete+insert`, which any number of views can share, is the default, and dbt refuses to build a second `merge` view on an upstream that already has one, suggesting `delete+insert`. That holds within one `dbt run` with several threads too: the first `merge` view to start building keeps the upstream, and the others fail before changing anything.

`refresh_key` takes a column or list of columns that must be unique in the model's output (dbt checks this when it builds the view). In `keyed` mode, dbt assumes that a row in a keyed upstream table with key value _K_ only affects the view's row for _K_. Other upstreams get full-refresh triggers.

Which upstreams are keyed: set `refresh_key_upstreams` to a list of upstream names (a model, seed or snapshot name, or `'source_name.table_name'` for a source). Only those are keyed, and dbt fails the build if one of them isn't an upstream of the view or lacks the `refresh_key` columns. Use it when an upstream has a column with the same name that means something else (for example an `id` that is an order id in one table and a customer id in another), since keying that upstream would refresh the wrong rows. When `refresh_key_upstreams` is unset, dbt keys every upstream that has all the `refresh_key` columns and logs which ones it chose.

```sql
{{ config(materialized='materialized_view', refresh='keyed', refresh_key='customer_id',
          refresh_key_upstreams=['shop.orders']) }}
```

Triggers are named `dbt_mv:<schema>:<view>:<insert|update|delete>:<merge|1_delete|2_insert>:<version>`, with `%` and `:` in the schema and view names percent-encoded, and are listed in `duckdb_triggers()`. `delete+insert` relies on DuckDB firing triggers for the same event in name order, so `1_delete` runs before `2_insert`. `<version>` is `<definition hash>-<settings hash>`: a hash of the model SQL and its upstreams, and a hash of the refresh settings.

dbt lists a table that carries its own `dbt_mv` triggers as a `materialized_view` relation (and as `MATERIALIZED VIEW` in the docs catalog), and runs the model with dbt's default `materialized_view` materialization, which dbt-duckdb supplies the SQL for:

* With no view yet, with `--full-refresh`, or when the relation is something else (a table, a view), dbt drops the old relation and builds the table and its triggers in one transaction.
* When nothing changed, `dbt run` doesn't touch the view: its triggers already keep it current.
* When only `refresh`, `refresh_key`, `refresh_key_upstreams`, `refresh_strategy` or `indexes` changed, dbt keeps the table and swaps its triggers and indexes for new ones in one transaction.
* When the model SQL, its upstreams or its output columns changed (for example a `select *` over an upstream that gained a column), or some of its triggers are missing (writes made without them never reached the view), dbt rebuilds the table and its triggers.
* `on_configuration_change` works as for other materialized views: `apply` (the default) makes the changes above, `continue` warns and leaves the view as it is, and `fail` fails the model. dbt logs what changed in each case.

SQL that renders differently on every run, such as `{{ invocation_id }}`, `{{ run_started_at }}` or a timestamp var, counts as a changed definition, so dbt rebuilds the view on every run. Values computed by the query itself, like `current_date`, don't trigger rebuilds, and the view only picks up their new value when an upstream write refreshes it.

Switching the model to another materialization, or dropping it through dbt, drops its triggers too.

Each dbt invocation checks `duckdb_triggers()` once for any `dbt_mv` trigger. When there are none and the run creates none, dbt skips every other trigger lookup, so projects without materialized views don't pay for them.

Limits:
* Every upstream must be a table in the same database as the view. Views, external files (including sources with an `external_location`), other attached databases and other `materialized_view` models (chaining) are rejected with an error, since triggers can't watch or reach them. For the same reason a table that a materialized view reads can't itself become a `materialized_view` until that view stops reading it.
* Every write to an upstream pays for the refresh. A `full` refresh re-runs the whole model, so prefer `keyed` (or a plain `table`) for large or write-heavy upstreams. With `delete+insert` and `full`, every write also rewrites every row of the view.
* A table with triggers can't be renamed or targeted by `MERGE INTO`, which changes how dbt rebuilds upstream models:
  * Every rebuild of an upstream (a `table` model, a `--full-refresh` of an `incremental` model or a seed, and the drop-and-recreate rebuilds of DuckLake SQL models and tables with foreign keys) reloads the existing table in place: dbt adds any new columns, then `DELETE`s and `INSERT`s the rows in one transaction. The triggers stay and fire, so the views stay current.
  * That needs every existing column to keep its type, collation, default and nullability, and the constraints to stay the same (for a foreign key, also the table and columns it references); new columns and a new column order are fine. Otherwise, or when another table's foreign key references the upstream (the `DELETE` would fail), or when the upstream is a DuckLake table with `partitioned_by` / `sorted_by` set, dbt rebuilds it, drops the triggers of the dependent views and warns. Those views keep their rows but stop updating until you rebuild them (a full `dbt run` does that, since they're downstream). The same happens when dbt drops a table because its foreign key references a table being rebuilt.
  * The reload keeps the table's indexes: it drops only indexes dbt created that the model no longer configures, and creates new ones before replacing the rows. A new unique index that the current rows violate (for example when the same change dedupes them) can't be built that way, so dbt rebuilds the table and detaches its views instead, as below.
  * The reload, an ordinary `dbt seed` load into a watched seed, and the trigger swap when a view is built or altered, run in a transaction even with `disable_transactions: true`, so a failure rolls back instead of leaving an empty upstream or a view without triggers.
  * The `merge` incremental strategy fails with an error naming the dependent views; use `delete+insert`.
  * An incremental run with `on_schema_change: sync_all_columns` that drops or retypes a column of an upstream with triggers detaches the dependent views with a warning first. Adding columns keeps them attached.
* Switching an upstream to a `view` or `external` model detaches the dependent views with a warning, as above.
* A write to an upstream rewrites the view's rows in the same transaction, so two models that write upstreams of the same view can't run at the same time. dbt runs such models one at a time (they wait for each other, not for other models); other writers, outside dbt, are your responsibility as noted above.
* A `keyed` refresh's triggers use `REFERENCING OLD TABLE` / `NEW TABLE`, and DuckDB doesn't support `INSERT ... ON CONFLICT DO UPDATE` or `INSERT OR REPLACE` on a table with those triggers. dbt warns when a keyed upstream has a primary key or unique constraint; upsert into it with `MERGE`, or leave it out of `refresh_key_upstreams`.
* The triggers name the view and its upstreams with the database name dbt used when it built them (for example `"my_db"."main"."orders"`). Attaching the file under another name makes writes to the upstreams fail until you run `dbt run --full-refresh` for the views under the new name.
* `sql_header` isn't supported, since the triggers run the model SQL without it.
* With `--defer` / `--favor-state`, a view whose upstream resolves to the deferred (other environment's) table fails, since its triggers would go on that table and outlive this environment. Build the upstream in this target first. This also covers upstreams reached through ephemeral models.
* Dropping or replacing an upstream outside dbt (`DROP TABLE`, `CREATE OR REPLACE TABLE`) silently drops its triggers.
* A trailing `;` (and trailing comments) at the end of the model SQL is stripped, since the SQL is embedded in the trigger bodies.

### Python Support

dbt added support for [Python models in version 1.3.0](https://docs.getdbt.com/docs/build/python-models). For most data platforms,
dbt will package up the Python code defined in a `.py` file and ship it off to be executed in whatever Python environment that
data platform supports (e.g., Snowpark for Snowflake or Dataproc for BigQuery.) In dbt-duckdb, we execute Python models in the same
process that owns the connection to the DuckDB database, which by default, is the Python process that is created when you run dbt.
To execute the Python model, we treat the `.py` file that your model is defined in as a Python module and load it into the
running process using [importlib](https://docs.python.org/3/library/importlib.html). We then construct the arguments to the `model`
function that you defined (a `dbt` object that contains the names of any `ref` and `source` information your model needs and a
`DuckDBPyConnection` object for you to interact with the underlying DuckDB database), call the `model` function, and then materialize
the returned object as a table in DuckDB.

The value of the `dbt.ref` and `dbt.source` functions inside of a Python model will be a [DuckDB Relation](https://duckdb.org/docs/api/python/reference/)
object that can be easily converted into a Pandas/Polars DataFrame or an Arrow table. The return value of the `model` function can be
any Python object that DuckDB knows how to turn into a table, including a Pandas/Polars `DataFrame`, a DuckDB `Relation`, or an Arrow `Table`,
`Dataset`, `RecordBatchReader`, or `Scanner`.

#### Running Python models on MotherDuck Flights

By default a Python model runs in the dbt process itself. On MotherDuck you can instead submit it to a
[Flight](https://motherduck.com/docs/concepts/flights/), which runs the model in a MotherDuck-managed container next to
your data. Set `submission_method` on the model:

```python
def model(dbt, session):
    dbt.config(
        materialized="table",
        submission_method="flight",
        packages=["pandas==2.2.3", "scikit-learn==1.5.0"],
        instance_type="F32",   # optional: a bigger runner for this model only
    )
    ...
```

`instance_type` picks the runner a model's Flight runs on, named after its memory: `F4` (0.5 vCPU / 4 GB),
`F16` (2 vCPU / 16 GB) or `F32` (4 vCPU / 32 GB). Omit it to take the plan default, which is `F16` or the plan cap when
that is smaller; MotherDuck rejects a size above your plan's cap. Set it per model as above, or project-wide under
`flights:` below — the model config wins, so one memory-hungry model does not push everything else onto a bigger
runner. Reach for it only when a run fails on memory pressure and reducing peak memory has not helped.

or make it the default for every Python model in the project via your profile:

```yaml
default:
  outputs:
    dev:
      type: duckdb
      path: md:my_db
      flights:
        enabled_by_default: true    # individual models can still set submission_method: local
        access_token_name: analytics-token  # defaults to MotherDuck's built-in Flights token
        max_runtime_sec: 1800       # per-run timeout enforced by MotherDuck
        instance_type: F16          # runner size: F4, F16 (default) or F32
        timeout_sec: 3600           # how long dbt waits for the run to finish
        poll_interval_sec: 2.0
        log_lines: 0                # lines of a failed run's log to inline in the dbt error
        requirements:               # added to every model's own `packages`
          - pandas==2.2.3
```

dbt keeps one Flight per model and updates it only when the model's code or requirements actually change — so each
model gets its own run and version history in the MotherDuck UI. A failing run raises with the Flight name, run number
and exit code, plus a link to that run's logs in MotherDuck. Flight logs include the whole dependency install, so they
are not dumped into dbt's output; set `log_lines` to inline that many lines of the log as well.

**Flight names come from a macro you can override.** The default is the model's project, database, schema and
identifier. Flight names are unique per MotherDuck user, so if two dbt targets share a database and schema — or you
want your own naming scheme — override `duckdb__flight_name` in your project:

```sql
{% macro duckdb__flight_name(parsed_model) -%}
  {{ return('acme-' ~ target.name ~ '-' ~ parsed_model.get('alias')) }}
{%- endmacro %}
```

Note that Flights belong to the MotherDuck user who created them, and only that user can run one. Two people running
the same project each get their own Flight, and neither can reuse the other's.

Three things are worth knowing before you turn this on:

* **This is how you run Python models under MotherDuck SaaS mode.** Local execution is blocked there because the model
  would run with full filesystem access on the dbt host; a Flight has no such access to your machine.
* **Each model run costs roughly ten seconds of fixed overhead** (container start plus dependency install), so it pays
  off for models that need the remote compute, not for small ones that were fine locally.
* **A Flight's writes are not part of dbt's transaction.** The Flight commits from its own MotherDuck session, so unlike
  a locally executed Python model, its table survives a rollback later in the same dbt run. A model that fails after
  materializing can leave a populated table behind.

Only databases a Flight can reach are eligible: your connection has to target a MotherDuck database, and models in a
local catalog (or in a MotherDuck attachment given a different local alias) are rejected before a run is started, since
the Flight's own `md:` connection cannot resolve those names.

Because the model body runs on MotherDuck rather than on your machine, anything host-local is unavailable to it: local
files, modules from `module_paths`, secrets/filesystems/extensions configured on your local connection, non-MotherDuck
attached databases, and plugin sources materialized as views over in-memory DataFrames. Dependencies must be declared up
front through `packages` (or `flights.requirements`), since a Flight installs them before the model runs.

#### Batch processing with Python models

As of version 1.6.1, it is possible to both read and write data in chunks, which allows for larger-than-memory
datasets to be manipulated in Python models. Here is a basic example:
```
import pyarrow as pa

def batcher(batch_reader: pa.RecordBatchReader):
    for batch in batch_reader:
        df = batch.to_pandas()
        # Do some operations on the DF...
        # ...then yield back a new batch
        yield pa.RecordBatch.from_pandas(df)

def model(dbt, session):
    big_model = dbt.ref("big_model")
    batch_reader = big_model.record_batch(100_000)
    batch_iter = batcher(batch_reader)
    return pa.RecordBatchReader.from_batches(batch_reader.schema, batch_iter)
```

### Writing Your Own Plugins

Defining your own dbt-duckdb plugin is as simple as creating a python module that defines a class named `Plugin` that
inherits from [dbt.adapters.duckdb.plugins.BasePlugin](dbt/adapters/duckdb/plugins/__init__.py). There are currently
four methods that may be implemented in your Plugin class:

1. `initialize`: Takes in the `config` dictionary for the plugin that is defined in the profile to enable any
additional configuration for the module based on the project; this method is called once when an instance of the
`Plugin` class is created.
1. `configure_connection`: Takes an instance of the `DuckDBPyConnection` object used to connect to the DuckDB
database and may perform any additional configuration of that object that is needed by the plugin, like defining
custom user-defined functions.
1. `load`: Takes a [SourceConfig](dbt/adapters/duckdb/utils.py) instance, which encapsulates the configuration for a
a dbt source and can optionally return a DataFrame-like object that DuckDB knows how to turn into a table (this is
similar to a dbt-duckdb Python model, but without the ability to `ref` any models or access any information beyond
the source config.) The columns declared on the source table are available as `source_config.columns`, a dict keyed
by column name in declaration order. Each value is a dict with at least the column's `name`, `data_type` (`None` when
no type is declared), `description`, `meta` and `quote`; the other keys depend on the installed dbt-core version.
1. `store`: Takes a [TargetConfig](dbt/adapters/duckdb/utils.py) instance, which encapsulates the configuration for
an `external` materialization and can perform additional operations once the CSV/Parquet/JSON file is written. The
[glue](dbt/adapters/duckdb/plugins/glue.py) and [sqlalchemy](dbt/adapters/duckdb/plugins/sqlalchemy.py) are examples
that demonstrate how to use the `store` operation to register an AWS Glue database table or upload a DataFrame to
an external database, respectively.
When the model returns no rows and its output is CSV, JSON, or Parquet written with `partition_by` or
`per_thread_output`, the file holds a single row of NULLs so that it keeps the model's columns, and `wrote_sentinel` is
`True` on the `TargetConfig`. [pd_utils.target_to_df](dbt/adapters/duckdb/plugins/pd_utils.py) leaves that row out of
the DataFrame it returns; a plugin that reads the file another way can check the flag.

dbt-duckdb ships with a number of [built-in plugins](dbt/adapters/duckdb/plugins/) that can be used as examples
for implementing your own.

### Interactive Shell

As of version 1.9.3, dbt-duckdb includes an interactive shell that allows you to run dbt commands and query the DuckDB database in an integrated CLI environment. The shell automatically launches the [DuckDB UI](https://duckdb.org/2025/03/12/duckdb-ui.html), providing a visual interface to explore your data while working with your dbt models.

To start the interactive shell, use:

```bash
python -m dbt.adapters.duckdb.cli
```

You can specify a profile to use with the `--profile` flag:

```
python -m dbt.adapters.duckdb.cli --profile my_profile
```

The shell provides access to all standard dbt commands:
- `run` - Run dbt models
- `test` - Run tests on dbt models
- `build` - Build and test dbt models
- `seed` - Load seed files
- `snapshot` - Run snapshots
- `compile` - Compile models without running them
- `parse` - Parse the project
- `debug` - Debug connection
- `deps` - Install dependencies
- `list` - List resources

When you launch the shell, it automatically:
1. Runs `dbt debug` to test your connection
2. Parses your dbt project
3. Launches the DuckDB UI for visual data exploration

The shell supports model name autocompletion if you install the optional `iterfzf` package:

```
pip install iterfzf
```

Example workflow:
1. Start the interactive shell
2. View your project's models in the launched DuckDB UI
3. Run `build` to build your models
4. Immediately see the results in the UI and continue iterating

This interactive environment makes it easier to develop and test dbt models while simultaneously exploring the data in a visual interface.

### Roadmap

Things that we would like to add in the near future:

* Support for Delta and Iceberg external table formats (both as sources and destinations)
* Make dbt's incremental models and snapshots work with external materializations
