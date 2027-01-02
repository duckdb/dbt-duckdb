from unittest import mock

import duckdb
import pytest
from botocore.credentials import Credentials
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.duckdb.credentials import Attachment
from dbt.adapters.duckdb.credentials import DuckDBCredentials


def test_load_basic_settings():
    settings = {
        "access_mode": "read_only",
        "log_query_path": "/path/to/log",
    }
    creds = DuckDBCredentials(settings=settings)
    assert creds.settings == settings


def test_add_secret_with_empty_name():
    creds = DuckDBCredentials(
        secrets=[
            dict(type="s3", name="", key_id="abc", secret="xyz", region="us-west-2")
        ]
    )
    assert len(creds.secrets) == 1
    assert creds._secrets[0].type == "s3"
    assert creds._secrets[0].secret_kwargs.get("key_id") == "abc"
    assert creds._secrets[0].secret_kwargs.get("secret") == "xyz"
    assert creds._secrets[0].secret_kwargs.get("region") == "us-west-2"

    sql = creds.secrets_sql()[0]
    assert (
        sql
        == """CREATE SECRET (
    type s3,
    key_id 'abc',
    secret 'xyz',
    region 'us-west-2'
)"""
    )


def test_add_secret_with_name():
    creds = DuckDBCredentials.from_dict(
        dict(
            secrets=[
                dict(
                    type="s3",
                    name="my_secret",
                    key_id="abc",
                    secret="xyz",
                    region="us-west-2",
                    scope="s3://my-bucket",
                )
            ]
        )
    )
    assert len(creds._secrets) == 1
    assert creds._secrets[0].type == "s3"
    assert creds._secrets[0].secret_kwargs.get("key_id") == "abc"
    assert creds._secrets[0].secret_kwargs.get("secret") == "xyz"
    assert creds._secrets[0].secret_kwargs.get("region") == "us-west-2"
    assert creds._secrets[0].scope == "s3://my-bucket"

    sql = creds.secrets_sql()[0]
    assert (
        sql
        == """CREATE OR REPLACE SECRET my_secret (
    type s3,
    key_id 'abc',
    secret 'xyz',
    region 'us-west-2',
    scope 's3://my-bucket'
)"""
    )


def test_add_secret_with_multiple_scopes():
    creds = DuckDBCredentials.from_dict(
        dict(
            secrets=[
                dict(
                    type="s3",
                    name="my_secret",
                    key_id="abc",
                    secret="xyz",
                    region="us-west-2",
                    scope=["s3://my-bucket", "s3://another-bucket"],
                )
            ]
        )
    )
    assert len(creds._secrets) == 1
    assert creds._secrets[0].type == "s3"
    assert creds._secrets[0].secret_kwargs.get("key_id") == "abc"
    assert creds._secrets[0].secret_kwargs.get("secret") == "xyz"
    assert creds._secrets[0].secret_kwargs.get("region") == "us-west-2"
    assert creds._secrets[0].scope == ["s3://my-bucket", "s3://another-bucket"]

    sql = creds.secrets_sql()[0]
    assert (
        sql
        == """CREATE OR REPLACE SECRET my_secret (
    type s3,
    key_id 'abc',
    secret 'xyz',
    region 'us-west-2',
    scope array ['s3://my-bucket', 's3://another-bucket']
)"""
    )


@pytest.mark.skip_profile(
    "nightly",
    reason="S3 secrets require httpfs, which may be unavailable on DuckDB nightly builds",
)
def test_multiple_scopes_are_all_registered():
    scopes = ["s3://my-bucket", "s3://another-bucket"]
    creds = DuckDBCredentials(
        secrets=[dict(type="s3", name="my_secret", key_id="abc", secret="xyz", scope=scopes)]
    )
    with duckdb.connect() as conn:
        conn.execute(creds.secrets_sql()[0])
        registered = conn.execute(
            "select scope from duckdb_secrets() where name = 'my_secret'"
        ).fetchall()
    assert registered == [(scopes,)]


def test_add_unsupported_secret():
    creds = DuckDBCredentials(secrets=[dict(type="scrooge_mcduck", name="money")])
    sql = creds.secrets_sql()[0]
    assert (
        sql
        == """CREATE OR REPLACE SECRET money (
    type scrooge_mcduck
)"""
    )
    with pytest.raises(duckdb.InvalidInputException) as e:
        duckdb.sql(sql)
        assert "Secret type 'scrooge_mcduck' not found" in str(e)


@pytest.mark.skip_profile(
    "nightly",
    reason="S3 secret validation requires httpfs, which may be unavailable on DuckDB nightly builds",
)
def test_add_unsupported_secret_param():
    creds = DuckDBCredentials(secrets=[dict(type="s3", password="secret")])
    sql = creds.secrets_sql()[0]
    assert (
        sql
        == """CREATE OR REPLACE SECRET _dbt_secret_1 (
    type s3,
    password 'secret'
)"""
    )
    with pytest.raises(duckdb.BinderException) as e:
        duckdb.sql(sql)
        msg = "Unknown parameter 'password' for secret type 's3' with default provider 'config'"
        assert msg in str(e)


def test_add_azure_secret():
    creds = DuckDBCredentials(
        secrets=[
            dict(
                type="azure",
                name="",
                provider="service_principal",
                tenant_id="abc",
                client_id="xyz",
                client_certificate_path="foo\\bar\\baz.pem",
                account_name="123",
            )
        ]
    )
    assert len(creds.secrets) == 1
    assert creds._secrets[0].type == "azure"
    assert creds._secrets[0].secret_kwargs.get("tenant_id") == "abc"
    assert creds._secrets[0].secret_kwargs.get("client_id") == "xyz"
    assert (
        creds._secrets[0].secret_kwargs.get("client_certificate_path")
        == "foo\\bar\\baz.pem"
    )
    assert creds._secrets[0].secret_kwargs.get("account_name") == "123"

    sql = creds.secrets_sql()[0]
    assert (
        sql
        == """CREATE SECRET (
    type azure,
    provider service_principal,
    tenant_id 'abc',
    client_id 'xyz',
    client_certificate_path 'foo\\bar\\baz.pem',
    account_name '123'
)"""
    )


def test_add_hf_secret():
    creds = DuckDBCredentials(secrets=[dict(type="huggingface", name="", token="abc")])
    assert len(creds.secrets) == 1
    assert creds._secrets[0].type == "huggingface"
    assert creds._secrets[0].secret_kwargs.get("token") == "abc"

    sql = creds.secrets_sql()[0]
    assert (
        sql
        == """CREATE SECRET (
    type huggingface,
    token 'abc'
)"""
    )


@mock.patch("boto3.session.Session")
def test_load_aws_creds(mock_session_class):
    mock_session_object = mock.Mock()
    mock_client = mock.Mock()

    mock_session_object.get_credentials.return_value = Credentials(
        "access_key", "secret_key", "token"
    )
    mock_session_object.client.return_value = mock_client
    mock_session_class.return_value = mock_session_object
    mock_client.get_caller_identity.return_value = {}

    creds = DuckDBCredentials(use_credential_provider="aws")
    assert len(creds.secrets) == 1
    assert creds._secrets[0].type == "s3"
    assert creds._secrets[0].provider == "credential_chain"


def test_attachments():
    creds = DuckDBCredentials()
    creds.attach = [
        {"path": "/tmp/f1234.db"},
        {"path": "/tmp/g1234.db", "alias": "g"},
        {"path": "/tmp/h5678.db", "read_only": 1},
        {"path": "/tmp/i9101.db", "type": "sqlite"},
        {"path": "/tmp/jklm.db", "alias": "jk", "read_only": 1, "type": "sqlite"},
    ]

    expected_sql = [
        "ATTACH IF NOT EXISTS '/tmp/f1234.db'",
        "ATTACH IF NOT EXISTS '/tmp/g1234.db' AS g",
        "ATTACH IF NOT EXISTS '/tmp/h5678.db' (READ_ONLY)",
        "ATTACH IF NOT EXISTS '/tmp/i9101.db' (TYPE sqlite)",
        "ATTACH IF NOT EXISTS '/tmp/jklm.db' AS jk (TYPE sqlite, READ_ONLY)",
    ]

    for i, a in enumerate(creds.attach):
        attachment = Attachment(**a)
        assert expected_sql[i] == attachment.to_sql()


def test_attachment_strips_query_parameters_from_motherduck_paths():
    assert (
        Attachment(path="md:my_db?motherduck_token=abc123&user=1").to_sql()
        == "ATTACH IF NOT EXISTS 'md:my_db'"
    )
    assert (
        Attachment(path="motherduck:my_db?motherduck_token=abc123").to_sql()
        == "ATTACH IF NOT EXISTS 'motherduck:my_db'"
    )
    assert (
        Attachment(path="md:my_db?motherduck_token=ab#cd").to_sql()
        == "ATTACH IF NOT EXISTS 'md:my_db'"
    )
    assert Attachment(path="md:my_db").to_sql() == "ATTACH IF NOT EXISTS 'md:my_db'"


@pytest.mark.parametrize(
    "path",
    [
        "postgresql://user@hostname/dbname?sslmode=require",
        "https://example.com/db.duckdb?token=abc123",
        "dbname=db host=h user=u password=aa?bb sslmode=require",
        "dbname=db host=h user=u password=a#b?c sslmode=require",
        "ducklake:postgres:dbname=meta host=h password=x?y",
    ],
)
def test_attachment_preserves_query_parameters_for_non_motherduck_paths(path):
    assert Attachment(path=path).to_sql() == f"ATTACH IF NOT EXISTS '{path}'"


def test_attachments_with_options():
    # Test arbitrary options in options dict
    attachment = Attachment(
        path="/tmp/test.db",
        alias="test_db",
        options={
            "cache_size": "1GB", 
            "threads": 4,
            "enable_fsst": True,
            "disabled_feature": False
        }
    )
    sql = attachment.to_sql()
    assert (
        "ATTACH IF NOT EXISTS '/tmp/test.db' AS test_db "
        "(CACHE_SIZE '1GB', THREADS 4, ENABLE_FSST, DISABLED_FEATURE false)"
    ) == sql

    # Test options dict with legacy options (no conflicts)
    attachment = Attachment(
        path="/tmp/test.db",
        options={"type": "sqlite", "secret": "my_secret", "read_only": True}
    )
    sql = attachment.to_sql()
    assert "ATTACH IF NOT EXISTS '/tmp/test.db' (TYPE sqlite, SECRET my_secret, READ_ONLY)" == sql

    # Test mixed legacy and options dict (no conflicts)
    attachment = Attachment(
        path="/tmp/test.db",
        type="sqlite",
        options={"cache_size": "512MB", "enable_fsst": True}
    )
    sql = attachment.to_sql()
    assert "ATTACH IF NOT EXISTS '/tmp/test.db' (TYPE sqlite, CACHE_SIZE '512MB', ENABLE_FSST)" == sql


def test_attachment_passes_false_boolean_options():
    attachment = Attachment(
        path="ducklake:/tmp/metadata.ducklake",
        alias="lake",
        options={"create_if_not_exists": False, "override_data_path": False},
    )
    assert attachment.to_sql() == (
        "ATTACH IF NOT EXISTS 'ducklake:/tmp/metadata.ducklake' AS lake "
        "(CREATE_IF_NOT_EXISTS false, OVERRIDE_DATA_PATH false)"
    )


@pytest.mark.requires_ducklake
def test_ducklake_attachment_with_create_if_not_exists_false(tmp_path):
    attachment = Attachment(
        path=f"ducklake:{tmp_path / 'missing.ducklake'}",
        alias="lake",
        options={"create_if_not_exists": False},
    )
    conn = duckdb.connect()
    try:
        with pytest.raises(duckdb.InvalidInputException, match="creating a new DuckLake"):
            conn.execute(attachment.to_sql())
    finally:
        conn.close()


def test_attachment_option_conflicts():
    from dbt_common.exceptions import DbtRuntimeError
    
    # Test conflict with type
    with pytest.raises(DbtRuntimeError) as exc:
        attachment = Attachment(
            path="/tmp/test.db",
            type="sqlite",
            options={"type": "postgres"}
        )
        attachment.to_sql()
    assert "type" in str(exc.value)
    
    # Test conflict with secret
    with pytest.raises(DbtRuntimeError) as exc:
        attachment = Attachment(
            path="/tmp/test.db",
            secret="secret1",
            options={"secret": "secret2"}
        )
        attachment.to_sql()
    assert "secret" in str(exc.value)
    
    # Test conflict with read_only
    with pytest.raises(DbtRuntimeError) as exc:
        attachment = Attachment(
            path="/tmp/test.db",
            read_only=True,
            options={"read_only": True}
        )
        attachment.to_sql()
    assert "read_only" in str(exc.value)


def test_attachment_options_case_insensitive_and_none_values():
    from dbt_common.exceptions import DbtRuntimeError

    attachment = Attachment(
        path="/tmp/test.db",
        options={"TYPE": "sqlite", "Secret": "my_secret", "READ_ONLY": True, "Cache_Size": "512MB"},
    )
    assert attachment.effective_type == "sqlite"
    assert attachment.effective_secret == "my_secret"
    assert attachment.is_read_only is True
    assert attachment.to_sql() == (
        "ATTACH IF NOT EXISTS '/tmp/test.db' (TYPE sqlite, SECRET my_secret, READ_ONLY, CACHE_SIZE '512MB')"
    )

    # None/False special options should not emit 'TYPE None' or 'READ_ONLY'
    attachment_none = Attachment(
        path="/tmp/test.db",
        options={"TYPE": None, "SECRET": None, "READ_ONLY": False, "threads": 2},
    )
    assert attachment_none.to_sql() == "ATTACH IF NOT EXISTS '/tmp/test.db' (THREADS 2)"

    # String boolean values for READ_ONLY (e.g. from env vars) must parse as booleans, not truthy strings
    for false_val in ("false", "False", "'false'", "0", "no"):
        att = Attachment(path="/tmp/test.db", options={"READ_ONLY": false_val})
        assert att.is_read_only is False
        assert att.to_sql() == "ATTACH IF NOT EXISTS '/tmp/test.db'"

    for true_val in ("true", "True", "'true'", "1", "yes"):
        att = Attachment(path="/tmp/test.db", options={"READ_ONLY": true_val})
        assert att.is_read_only is True
        assert att.to_sql() == "ATTACH IF NOT EXISTS '/tmp/test.db' (READ_ONLY)"

    with pytest.raises(DbtRuntimeError):
        Attachment(path="/tmp/test.db", options={"READ_ONLY": "maybe"}).to_sql()

    for kwargs in (
        {"type": "sqlite", "options": {"TYPE": "postgres"}},
        {"secret": "s1", "options": {"Secret": "s2"}},
        {"read_only": True, "options": {"READ_ONLY": True}},
        {"options": {"type": "sqlite", "TYPE": "postgres"}},
    ):
        with pytest.raises(DbtRuntimeError):
            Attachment(path="/tmp/test.db", **kwargs)


def test_credentials_attachment_helpers_case_insensitive_options():
    from dbt_common.exceptions import DbtRuntimeError

    # TYPE: ducklake in options is detected for _ducklake_dbs
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {"path": "/tmp/meta.ducklake", "alias": "my_lake", "options": {"TYPE": "ducklake"}}
            ],
        }
    )
    assert "my_lake" in creds._ducklake_dbs

    # TYPE: athena in options is included in remote_temp_schema_databases unless READ_ONLY is set
    athena_creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {"path": "athena_rw", "alias": "athena_rw", "options": {"TYPE": "athena"}},
                {
                    "path": "athena_ro",
                    "alias": "athena_ro",
                    "options": {"Type": "athena", "READ_ONLY": True},
                },
            ],
        }
    )
    assert athena_creds.remote_temp_schema_databases() == ["athena_rw"]

    # Unaliased non-DuckDB attachment with uppercase TYPE cannot be targeted by path name
    with pytest.raises(DbtRuntimeError):
        DuckDBCredentials.from_dict(
            {
                "path": ":memory:",
                "database": "ext",
                "attach": [{"path": "/tmp/ext.sqlite", "options": {"TYPE": "sqlite"}}],
            }
        )

    # Attachment database matching in __pre_deserialize__ is case-insensitive
    lake_creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "database": "lake",
            "attach": [{"path": "/tmp/meta.ducklake", "alias": "Lake"}],
        }
    )
    assert lake_creds.database == "lake"

    # Primary database matching in __pre_deserialize__ is also case-insensitive
    primary_case_creds = DuckDBCredentials.from_dict(
        {"path": "/tmp/Lake.duckdb", "database": "lake"}
    )
    assert primary_case_creds.database == "lake"

    # String READ_ONLY: "false" does not suppress remote_temp_schema_databases
    athena_str_false = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {
                    "path": "athena_rw",
                    "alias": "athena_rw",
                    "options": {"TYPE": "athena", "READ_ONLY": "false"},
                }
            ],
        }
    )
    assert athena_str_false.remote_temp_schema_databases() == ["athena_rw"]


def test_secret_options_case_insensitive_and_duplicates():
    from dbt_common.exceptions import DbtRuntimeError

    creds = DuckDBCredentials(
        secrets=[
            {
                "TYPE": "s3",
                "Name": "my_secret",
                "PROVIDER": "credential_chain",
                "Scope": "s3://my-bucket",
                "EXTRA_HTTP_HEADERS": {"Authorization": "Bearer tok"},
            }
        ]
    )
    sql = creds.secrets_sql()[0]
    assert "type s3" in sql
    assert "provider credential_chain" in sql
    assert "extra_http_headers map {'Authorization': 'Bearer tok'}" in sql
    assert "scope 's3://my-bucket'" in sql

    with pytest.raises(DbtRuntimeError):
        DuckDBCredentials(secrets=[{"type": "s3", "TYPE": "gcs"}])


def test_infer_database_name_from_path():
    payload = {}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "memory"

    payload = {"path": "local.duckdb"}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "local"

    payload = {"path": "/tmp/f1234.db"}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "f1234"

    payload = {"path": "/tmp/analytics.duckdb"}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "analytics"

    payload = {"path": "/tmp/analytics.v2.duckdb"}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "analytics"

    payload = {"path": "my.db.duckdb"}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "my"

    payload = {"path": ".hidden.duckdb"}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "hidden"

    payload = {"path": "md:?token=abc123"}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "my_db"

    payload = {"path": "md:jaffle_shop?token=abc123"}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "jaffle_shop"

    payload = {"database": "memory"}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "memory"


@pytest.mark.parametrize(
    "filename", ["analytics.duckdb", "analytics.v2.duckdb", "my.db.duckdb", ".hidden.duckdb"]
)
def test_path_derived_database_name_matches_duckdb(tmp_path, filename):
    path = str(tmp_path / filename)
    with duckdb.connect(path) as conn:
        catalog = conn.execute("SELECT current_database()").fetchall()[0][0]
    assert DuckDBCredentials.path_derived_database_name(path) == catalog


def test_database_matches_dotted_path():
    payload = {"path": "/tmp/analytics.v2.duckdb", "database": "analytics"}
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "analytics"


def test_database_matches_attach_alias():
    """Test that database field can match an attach alias instead of path-derived name"""
    payload = {
        "path": "/tmp/primary.db",  # This would normally set database to "primary"
        "database": "my_alias",    # But we want to use an attach alias instead
        "attach": [
            {"path": "/tmp/secondary.db", "alias": "my_alias"},
            {"path": "/tmp/tertiary.db", "alias": "other_alias"}
        ]
    }
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "my_alias"


def test_database_mismatch_without_attach_alias():
    """Test that mismatched database still raises error when not in attach aliases"""
    from dbt_common.exceptions import DbtRuntimeError
    
    payload = {
        "path": "/tmp/primary.db",
        "database": "nonexistent_alias",
        "attach": [
            {"path": "/tmp/secondary.db", "alias": "my_alias"}
        ]
    }
    with pytest.raises(DbtRuntimeError) as exc:
        DuckDBCredentials.from_dict(payload)
    assert "Inconsistency detected between 'path' and 'database' fields" in str(exc.value)


def test_database_matches_attach_alias_no_alias():
    """Test that attach entries without aliases don't affect validation"""
    from dbt_common.exceptions import DbtRuntimeError
    
    payload = {
        "path": "/tmp/primary.db",
        "database": "nonexistent_alias",
        "attach": [
            {"path": "/tmp/secondary.db"}  # No alias
        ]
    }
    with pytest.raises(DbtRuntimeError) as exc:
        DuckDBCredentials.from_dict(payload)
    assert "Inconsistency detected between 'path' and 'database' fields" in str(exc.value)


@pytest.mark.parametrize("database", ["memory", "warehouse"])
def test_remote_profile_field_is_rejected(database):
    payload = {
        "database": database,
        "remote": {"host": "127.0.0.1", "port": 5433, "user": "test"},
    }
    with pytest.raises(DbtRuntimeError, match="'remote' profile field is no longer supported"):
        DuckDBCredentials.from_dict(payload)


@pytest.mark.parametrize(
    "attachment, database",
    [
        ({"path": "/tmp/secondary.db"}, "secondary"),
        ({"path": "/tmp/other.duckdb"}, "other"),
        ({"path": "/tmp/other.duckdb", "type": "duckdb"}, "other"),
        ({"path": "/tmp/other.duckdb", "options": {"type": "duckdb"}}, "other"),
        ({"path": "s3://bucket/even/this/works.duckdb"}, "works"),
        ({"path": "md:my_db"}, "my_db"),
        ({"path": "ducklake:/tmp/lake.ducklake"}, "lake"),
        ({"path": "ducklake:/tmp/lake.ducklake", "type": "ducklake"}, "lake"),
        ({"path": "ducklake:sqlite:/tmp/lake.sqlite", "type": "DuckLake"}, "lake"),
    ],
)
def test_database_matches_unaliased_attachment_name(attachment, database):
    """A DuckDB-backed attachment without an alias is registered under the name DuckDB
    derives from its path, so the database field may name it the same way."""
    payload = {
        "path": "/tmp/primary.db",
        "database": database,
        "attach": [attachment],
    }
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == database


@pytest.mark.parametrize(
    "attachment, database",
    [
        ({"path": "postgresql://user@localhost:5432/secondary", "type": "postgres"}, "secondary"),
        ({"path": "dbname=secondary host=localhost", "type": "postgres"}, "secondary"),
        (
            {"path": "dbname=secondary host=localhost", "type": "postgres"},
            "dbname=secondary host=localhost",
        ),
        ({"path": "postgresql://user@localhost:5432/secondary", "options": {"type": "postgres"}}, "secondary"),
        ({"path": "/tmp/secondary.sqlite", "type": "sqlite"}, "secondary"),
    ],
)
def test_database_does_not_match_unaliased_non_duckdb_attachment(attachment, database):
    """For attachments that are not DuckDB-backed the path is a DSN or a foreign file and the
    name DuckDB registers is not reliably path-derived, so the path-derived name is not accepted
    and the attachment has to be aliased to be used as the target database."""
    from dbt_common.exceptions import DbtRuntimeError

    payload = {
        "path": "/tmp/primary.db",
        "database": database,
        "attach": [attachment],
    }
    with pytest.raises(DbtRuntimeError) as exc:
        DuckDBCredentials.from_dict(payload)
    assert "Inconsistency detected between 'path' and 'database' fields" in str(exc.value)


def test_database_matches_aliased_non_duckdb_attachment():
    """An alias is honoured regardless of the attachment type."""
    payload = {
        "path": "/tmp/primary.db",
        "database": "pg",
        "attach": [{"path": "dbname=secondary host=localhost", "type": "postgres", "alias": "pg"}],
    }
    creds = DuckDBCredentials.from_dict(payload)
    assert creds.database == "pg"


def test_database_does_not_match_aliased_attachment_by_path_name():
    """Once an attachment has an alias, DuckDB no longer registers it under its path-derived
    name, so the database field cannot refer to it that way."""
    from dbt_common.exceptions import DbtRuntimeError

    payload = {
        "path": "/tmp/primary.db",
        "database": "secondary",
        "attach": [{"path": "/tmp/secondary.db", "alias": "my_alias"}],
    }
    with pytest.raises(DbtRuntimeError) as exc:
        DuckDBCredentials.from_dict(payload)
    assert "Inconsistency detected between 'path' and 'database' fields" in str(exc.value)


def test_ducklake_dbs_from_attachment_type():
    """Attachments declared with type: ducklake are tracked as DuckLake databases."""
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {"path": "/tmp/meta.ducklake", "alias": "typed_lake", "type": "ducklake"},
                {"path": "/tmp/lake.ducklake", "options": {"type": "DUCKLAKE"}},
                {"path": "ducklake:/tmp/prefixed.ducklake", "alias": "prefixed_lake"},
                {"path": "/tmp/other.db", "alias": "other", "type": "sqlite"},
            ],
        }
    )

    assert creds._ducklake_dbs == {"typed_lake", "lake", "prefixed_lake"}


def test_attachment_capabilities_by_alias():
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {
                    "path": "host=localhost dbname=ext",
                    "alias": "ext",
                    "type": "postgres",
                    "capabilities": {"supports_rename": False, "supports_transactions": False},
                }
            ],
        }
    )

    capabilities = creds._catalog_capabilities["ext"]
    assert capabilities.supports_rename is False
    assert capabilities.supports_transactions is False
    assert capabilities.supports_drop_cascade is None
    # capabilities are adapter config, not ATTACH options
    assert "capabilities" not in creds.attach[0].to_sql()


def test_attachment_capabilities_path_derived_name():
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {"path": "/tmp/ext.db", "capabilities": {"supports_drop_cascade": False}},
            ],
        }
    )

    assert creds._catalog_capabilities["ext"].supports_drop_cascade is False


def test_attachment_capabilities_require_alias_for_non_duckdb_type():
    with pytest.raises(DbtRuntimeError, match="set an alias"):
        DuckDBCredentials.from_dict(
            {
                "path": ":memory:",
                "attach": [
                    {
                        "path": "/tmp/ext.sqlite",
                        "type": "sqlite",
                        "capabilities": {"supports_rename": False},
                    }
                ],
            }
        )


def test_primary_database_capabilities():
    creds = DuckDBCredentials.from_dict(
        {"path": ":memory:", "capabilities": {"supports_drop_cascade": False}}
    )

    assert creds._catalog_capabilities["memory"].supports_drop_cascade is False


def test_attachment_capabilities_override_primary():
    # The profile database names the attachment, so both capability blocks apply
    # to it; attachment values win where both set the same capability.
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "database": "ext",
            "capabilities": {"supports_rename": False, "supports_transactions": False},
            "attach": [
                {
                    "path": "/tmp/ext.db",
                    "alias": "ext",
                    "capabilities": {"supports_transactions": True, "supports_drop_cascade": False},
                }
            ],
        }
    )

    capabilities = creds._catalog_capabilities["ext"]
    assert capabilities.supports_rename is False
    assert capabilities.supports_transactions is True
    assert capabilities.supports_drop_cascade is False


def test_remote_temp_schema_databases_motherduck_defaults():
    creds = DuckDBCredentials.from_dict({"path": "md:my_db"})
    assert creds.remote_temp_schema_databases() == ["my_db"]

    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {"alias": "md_cat", "path": "md:analytics"},
                {"path": "md:warehouse"},
                {"alias": "local_cat", "path": "/tmp/local.duckdb"},
            ],
        }
    )
    assert creds.remote_temp_schema_databases() == ["md_cat", "warehouse"]


def test_remote_temp_schema_databases_athena_defaults():
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {"alias": "athena_cat", "path": "", "type": "athena"},
                {"alias": "athena_upper", "path": "", "type": "ATHENA"},
                {"alias": "athena_opts", "path": "", "options": {"type": "Athena"}},
                {
                    "alias": "athena_opt_out",
                    "path": "",
                    "type": "athena",
                    "capabilities": {"uses_remote_temp_schema": False},
                },
                {"alias": "athena_ro", "path": "", "type": "athena", "read_only": True},
                {
                    "alias": "athena_opts_ro",
                    "path": "",
                    "type": "athena",
                    "options": {"read_only": True},
                },
                {"path": "", "type": "athena"},
            ],
        }
    )
    assert creds.remote_temp_schema_databases() == [
        "athena_cat",
        "athena_upper",
        "athena_opts",
    ]


def test_remote_temp_schema_databases_quack_defaults():
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {"alias": "quack_cat", "path": "quack:localhost:9498", "type": "quack"},
                {"alias": "quack_upper", "path": "quack:localhost:9498", "type": "QUACK"},
                {
                    "alias": "quack_opts",
                    "path": "quack:localhost:9498",
                    "options": {"type": "Quack"},
                },
                {"alias": "quack_scheme", "path": "quack:localhost:9498"},
                {
                    "alias": "quack_lake",
                    "path": "quack:localhost:9498",
                    "type": "quack",
                    "is_ducklake": True,
                },
                {
                    "alias": "quack_opt_out",
                    "path": "quack:localhost:9498",
                    "type": "quack",
                    "capabilities": {"uses_remote_temp_schema": False},
                },
                {
                    "alias": "quack_scheme_opt_out",
                    "path": "quack:localhost:9498",
                    "capabilities": {"uses_remote_temp_schema": False},
                },
                {
                    "alias": "quack_ro",
                    "path": "quack:localhost:9498",
                    "type": "quack",
                    "read_only": True,
                },
                {
                    "alias": "quack_opts_ro",
                    "path": "quack:localhost:9498",
                    "type": "quack",
                    "options": {"read_only": True},
                },
                {"path": "quack:localhost:9498", "type": "quack"},
                {"path": "quack:localhost:9498"},
            ],
        }
    )
    assert creds.remote_temp_schema_databases() == [
        "quack_cat",
        "quack_upper",
        "quack_opts",
        "quack_scheme",
        "quack_lake",
    ]


def test_remote_temp_schema_databases_database_names_attachment():
    # database may name an attached catalog; the md: path database still
    # gets its temp schema, and the local attachment does not.
    creds = DuckDBCredentials.from_dict(
        {
            "path": "md:my_db",
            "database": "local_cat",
            "attach": [{"alias": "local_cat", "path": "/tmp/local.duckdb"}],
        }
    )
    assert creds.remote_temp_schema_databases() == ["my_db"]

    creds = DuckDBCredentials.from_dict(
        {
            "path": "md:my_db",
            "database": "local_cat",
            "attach": [
                {
                    "alias": "local_cat",
                    "path": "/tmp/local.duckdb",
                    "capabilities": {"uses_remote_temp_schema": True},
                }
            ],
        }
    )
    assert creds.remote_temp_schema_databases() == ["my_db", "local_cat"]


def test_remote_temp_schema_databases_capability_opt_in_and_out():
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "capabilities": {"uses_remote_temp_schema": True},
            "attach": [
                {
                    "alias": "remote_cat",
                    "path": "/tmp/remote.duckdb",
                    "capabilities": {"uses_remote_temp_schema": True},
                },
                {
                    "alias": "md_cat",
                    "path": "md:analytics",
                    "capabilities": {"uses_remote_temp_schema": False},
                },
            ],
        }
    )
    assert creds.remote_temp_schema_databases() == ["memory", "remote_cat"]


def test_remote_temp_schema_databases_skips_read_only_attachments():
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {"alias": "md_ro", "path": "md:analytics", "read_only": True},
                {
                    "alias": "md_opts_ro",
                    "path": "md:warehouse",
                    "options": {"read_only": True},
                },
                {"alias": "md_rw", "path": "md:reporting"},
            ],
        }
    )
    assert creds.remote_temp_schema_databases() == ["md_rw"]


def test_remote_temp_schema_databases_unaliased_non_duckdb_skipped():
    # An unaliased non-DuckDB attachment has no reliably derivable catalog
    # name, so no temp schema is created for it (and no bogus name is used).
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {"path": "/tmp/ext.sqlite", "type": "sqlite"},
                {"path": "md:analytics"},
            ],
        }
    )
    assert creds.remote_temp_schema_databases() == ["analytics"]


def test_remote_temp_schema_mixed_case_names():
    creds = DuckDBCredentials.from_dict(
        {
            "path": ":memory:",
            "attach": [
                {
                    "alias": "Remote_Cat",
                    "path": "/tmp/remote.duckdb",
                    "capabilities": {"uses_remote_temp_schema": True},
                }
            ],
        }
    )
    assert creds.remote_temp_schema_databases() == ["Remote_Cat"]
    assert creds.configured_uses_remote_temp_schema("REMOTE_CAT") is True
    assert creds.is_motherduck_catalog("remote_cat") is False


def test_add_ducklake_secret_with_map():
    """Test ducklake secret with metadata_parameters as a map."""
    creds = DuckDBCredentials(
        secrets=[
            dict(
                type="ducklake",
                name="sdp_catalog",
                metadata_path="",
                metadata_schema="oxy_main",
                metadata_parameters={"TYPE": "postgres", "SECRET": "sdp_metadata"}
            )
        ]
    )
    
    sql = creds.secrets_sql()[0]
    expected = """CREATE OR REPLACE SECRET sdp_catalog (
    type ducklake,
    metadata_path '',
    metadata_schema 'oxy_main',
    metadata_parameters map {'TYPE': 'postgres', 'SECRET': 'sdp_metadata'}
)"""
    assert sql == expected


def test_add_secret_with_list():
    """Test secret with list parameter."""
    creds = DuckDBCredentials(
        secrets=[
            dict(
                type="custom",
                name="test_secret",
                allowed_hosts=["host1", "host2", "host3"]
            )
        ]
    )
    
    sql = creds.secrets_sql()[0]
    expected = """CREATE OR REPLACE SECRET test_secret (
    type custom,
    allowed_hosts array ['host1', 'host2', 'host3']
)"""
    assert sql == expected


def test_motherduck_token_top_level():
    creds = DuckDBCredentials(path="md:my_db", motherduck_token="quack")
    assert creds.settings["motherduck_token"] == "quack"
    # the auto-added motherduck plugin moves the token from the settings
    # into the duckdb.connect config for non-attach connections
    assert "motherduck" in [p.module for p in creds.plugins]
    from dbt.adapters.duckdb.plugins import BasePlugin

    plugin = BasePlugin.create("motherduck", credentials=creds)
    config = {}
    plugin.update_connection_config(creds, config)
    assert config["motherduck_token"] == "quack"
    assert "motherduck_token" not in creds.settings


def test_motherduck_token_top_level_matching_settings():
    creds = DuckDBCredentials(
        path="md:my_db",
        motherduck_token="quack",
        settings={"motherduck_token": "quack"},
    )
    assert creds.settings["motherduck_token"] == "quack"


def test_motherduck_token_conflict():
    from dbt_common.exceptions import DbtRuntimeError
    from dbt.adapters.duckdb.plugins.motherduck import Plugin as MotherDuckPlugin

    for key in ("motherduck_token", "MOTHERDUCK_TOKEN", "MotherDuck_Token", "token", "Token"):
        with pytest.raises(DbtRuntimeError):
            DuckDBCredentials(
                path="md:my_db",
                motherduck_token="quack",
                settings={key: "honk"},
            )

    # Conflicting case variants in settings are rejected even without top-level motherduck_token
    with pytest.raises(DbtRuntimeError):
        DuckDBCredentials(
            path="md:my_db",
            settings={"motherduck_token": "a", "MotherDuck_Token": "b"},
        )

    # Conflicting full/short aliases within a single MotherDuck config source are rejected
    with pytest.raises(DbtRuntimeError):
        MotherDuckPlugin.get_md_config_settings({"motherduck_token": "a", "token": "b"})


def test_motherduck_custom_user_agent_case_insensitive():
    from dbt.adapters.duckdb.environments import Environment

    creds = DuckDBCredentials(
        path="md:my_db",
        settings={"CUSTOM_USER_AGENT": "my-app/1.0", "threads": 2},
    )
    plugins = Environment.initialize_plugins(creds)
    config = {"Custom_User_Agent": ""}
    for plugin in plugins.values():
        plugin.update_connection_config(creds, config)
    assert "my-app/1.0" in config["custom_user_agent"]
    assert "Custom_User_Agent" not in config
    # CUSTOM_USER_AGENT must be popped from settings so cursor SET does not reject it
    assert creds.settings == {"threads": 2}


@pytest.mark.parametrize(
    "plugin_key",
    ["motherduck_token", "MotherDuck_Token", "token", "TOKEN"],
)
def test_motherduck_plugin_config_precedence_through_initialize_plugins(plugin_key):
    from dbt.adapters.duckdb.credentials import PluginConfig
    from dbt.adapters.duckdb.environments import Environment

    # Attachment: settings overrides plugin config regardless of key casing or alias
    attach_creds = DuckDBCredentials(
        path=":memory:",
        attach=[Attachment(path="md:attached_db")],
        plugins=[PluginConfig(module="motherduck", config={plugin_key: "plugin_tok"})],
        settings={"motherduck_token": "settings_tok"},
    )
    attach_plugins = Environment.initialize_plugins(attach_creds)
    conn = mock.MagicMock()
    for plugin in attach_plugins.values():
        plugin.configure_connection(conn)
    assert [c.args[0] for c in conn.execute.call_args_list] == [
        "SET motherduck_token = 'settings_tok'"
    ]

    # Direct connection: plugin config overrides settings regardless of key casing or alias
    direct_creds = DuckDBCredentials(
        path="md:my_db",
        plugins=[PluginConfig(module="motherduck", config={plugin_key: "plugin_tok"})],
        settings={"motherduck_token": "settings_tok"},
    )
    direct_plugins = Environment.initialize_plugins(direct_creds)
    config = {}
    for plugin in direct_plugins.values():
        plugin.update_connection_config(direct_creds, config)
    assert config["motherduck_token"] == "plugin_tok"
    assert direct_creds.settings == {}


def test_motherduck_settings_preserved_across_connection_retries():
    from dbt.adapters.duckdb.environments import Environment

    creds = DuckDBCredentials(
        path="md:my_db",
        settings={
            "motherduck_token": "quack",
            "saas_mode": "true",
            "CUSTOM_USER_AGENT": "retry-app/1.0",
        },
    )
    plugins = Environment.initialize_plugins(creds)

    first_config = {}
    second_config = {}
    for plugin in plugins.values():
        plugin.update_connection_config(creds, first_config)
        plugin.update_connection_config(creds, second_config)

    for cfg in (first_config, second_config):
        assert cfg["motherduck_token"] == "quack"
        assert cfg["motherduck_saas_mode"] == "true"
        assert "retry-app/1.0" in cfg["custom_user_agent"]
    assert creds.settings == {}


@pytest.mark.parametrize(
    "key",
    ["motherduck_token", "MOTHERDUCK_TOKEN", "MotherDuck_Token", "token", "TOKEN", "Token"],
)
def test_motherduck_token_settings_aliases_removed_for_direct_connection(key):
    from dbt.adapters.duckdb.environments import Environment

    creds = DuckDBCredentials(path="md:my_db", settings={key: "quack", "threads": 2})
    plugins = Environment.initialize_plugins(creds)
    config = {}
    for plugin in plugins.values():
        plugin.update_connection_config(creds, config)
    assert config["motherduck_token"] == "quack"
    # init-only options must not be re-applied with SET statements on cursors
    assert creds.settings == {"threads": 2}
    cursor = mock.MagicMock()
    Environment.initialize_cursor(creds, cursor)
    assert [c.args[0] for c in cursor.execute.call_args_list] == ["SET threads = '2'"]


@pytest.mark.parametrize(
    "key",
    ["motherduck_token", "MOTHERDUCK_TOKEN", "token", "TOKEN"],
)
def test_motherduck_token_settings_aliases_removed_for_attachment(key):
    from dbt.adapters.duckdb.environments import Environment

    creds = DuckDBCredentials(
        path=":memory:",
        attach=[Attachment(path="md:my_db")],
        settings={key: "quack", "threads": 2},
    )
    plugins = Environment.initialize_plugins(creds)
    conn = mock.MagicMock()
    for plugin in plugins.values():
        plugin.configure_connection(conn)
    assert [c.args[0] for c in conn.execute.call_args_list] == ["SET motherduck_token = 'quack'"]
    # init-only options must not be re-applied with SET statements on cursors
    assert creds.settings == {"threads": 2}
    cursor = mock.MagicMock()
    Environment.initialize_cursor(creds, cursor)
    assert [c.args[0] for c in cursor.execute.call_args_list] == ["SET threads = '2'"]
