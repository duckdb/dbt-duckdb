import hashlib
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import pytest

from dbt.adapters.duckdb.impl import DuckDBAdapter
from dbt.adapters.duckdb.relation import DuckDBRelation
from dbt.adapters.duckdb.relation_configs import DuckDBMaterializedViewSettings
from dbt.adapters.duckdb.relation_configs import MaterializedViewTrigger
from dbt_common.exceptions import CompilationError


def relation(schema, identifier):
    return DuckDBRelation.create(database="db", schema=schema, identifier=identifier)


ORDERS = relation("raw", "orders")
CUSTOMERS = relation("main", "customers")
COLUMNS = [("customer_id", "INTEGER"), ("total", "DECIMAL(18,3)")]


def config(**settings):
    keyed_upstreams = settings.pop("keyed_upstreams", ())
    return DuckDBMaterializedViewSettings.parse(**settings).with_definition(
        "select 1", [ORDERS, CUSTOMERS], keyed_upstreams
    )


def triggers_for(cfg, version=None, upstreams=None):
    """The trigger rows a build of `cfg` leaves behind."""
    version = version or cfg.version
    rows = []
    for upstream in upstreams or cfg.upstreams:
        for event in ("insert", "update", "delete"):
            for op in cfg.settings.trigger_ops:
                rows.append(
                    {
                        "trigger_name": f"dbt_mv:main:totals:{event}:{op}:{version}",
                        "schema_name": upstream.schema,
                        "table_name": upstream.identifier,
                    }
                )
    return rows


class TestSettings:
    def test_defaults(self):
        s = DuckDBMaterializedViewSettings.parse()
        assert (s.refresh, s.refresh_key, s.refresh_strategy, s.refresh_key_upstreams) == (
            "full",
            (),
            "delete+insert",
            None,
        )

    def test_normalizes(self):
        s = DuckDBMaterializedViewSettings.parse(
            refresh="KEYED",
            refresh_key="customer_id",
            refresh_strategy="Merge",
            refresh_key_upstreams="raw.orders",
        )
        assert s.refresh == "keyed"
        assert s.refresh_key == ("customer_id",)
        assert s.refresh_strategy == "merge"
        assert s.refresh_key_upstreams == ("raw.orders",)
        assert s.trigger_ops == ("merge",)

    def test_empty_refresh_key_upstreams_is_not_unset(self):
        assert (
            DuckDBMaterializedViewSettings.parse(refresh_key_upstreams=[]).refresh_key_upstreams
            == ()
        )

    @pytest.mark.parametrize(
        "kwargs, message",
        [
            ({"refresh": "partial"}, "refresh must be 'full' or 'keyed'"),
            (
                {"refresh_strategy": "append"},
                "refresh_strategy must be 'merge' or 'delete+insert'",
            ),
            ({"refresh": "keyed"}, "refresh='keyed' needs refresh_key"),
        ],
    )
    def test_invalid(self, kwargs, message):
        with pytest.raises(CompilationError, match=re.escape(message)):
            DuckDBMaterializedViewSettings.parse(**kwargs)

    def test_relation_entry_point(self):
        assert DuckDBRelation.materialized_view_settings("keyed", ["a", "b"]).refresh_key == (
            "a",
            "b",
        )


class TestConfig:
    def test_hashes_match_the_jinja_formula(self):
        cfg = config(refresh="keyed", refresh_key="customer_id", keyed_upstreams=[ORDERS.render()])
        names = "db.main.customers,db.raw.orders"
        assert cfg.definition_hash == hashlib.md5(f"1|{names}|select 1".encode()).hexdigest()[:8]
        keyed = "db.raw.orders"
        settings = hashlib.md5(f"keyed|delete+insert|customer_id|{keyed}".encode()).hexdigest()[:8]
        assert cfg.settings_hash == settings
        assert cfg.version == f"{cfg.definition_hash}-{settings}"

    def test_full_refresh_ignores_keyed_upstreams(self):
        assert config(keyed_upstreams=[ORDERS.render()]).keyed_upstreams == ()

    def test_quoting_doesnt_matter(self):
        # A relation dbt just created renders with the project's quoting (here none), one
        # read from the catalog quoted
        unquoted = ORDERS.include(database=True).quote(
            database=False, schema=False, identifier=False
        )
        assert unquoted.render() == "db.raw.orders"
        s = DuckDBMaterializedViewSettings.parse(refresh="keyed", refresh_key="customer_id")
        a = s.with_definition("select 1", [ORDERS], [ORDERS.render()])
        b = s.with_definition("select 1", [unquoted], [unquoted.render()])
        assert a.version == b.version

    def test_upstream_order_doesnt_matter(self):
        s = DuckDBMaterializedViewSettings.parse()
        a = s.with_definition("select 1", [ORDERS, CUSTOMERS])
        b = s.with_definition("select 1", [CUSTOMERS, ORDERS])
        assert a.version == b.version

    def test_indexes_change_the_settings_hash_only_when_set(self):
        plain = config()
        assert config(indexes=[]).version == plain.version
        indexed = config(indexes=[{"columns": ["customer_id"], "unique": True}])
        assert indexed.definition_hash == plain.definition_hash
        assert indexed.settings_hash != plain.settings_hash
        assert indexed.settings.indexes == ("unique customer_id",)

    def test_index_normalization(self):
        a = config(indexes=[{"columns": ["A", " b"]}])
        b = config(indexes=[{"columns": ["a", "b"], "unique": False}])
        assert a.version == b.version
        assert config(indexes=[{"columns": "a"}]).settings.indexes == ("a",)

    @pytest.mark.parametrize("index", [{"unique": True}, "a", {"columns": []}])
    def test_invalid_index(self, index):
        with pytest.raises(CompilationError, match="indexes needs 'columns'"):
            config(indexes=[index])


class TestChangeset:
    def test_up_to_date(self):
        cfg = config()
        assert cfg.changeset(triggers_for(cfg), COLUMNS, COLUMNS) is None

    def test_column_case_doesnt_matter(self):
        cfg = config()
        upper = [(n.upper(), t.lower()) for n, t in COLUMNS]
        assert cfg.changeset(triggers_for(cfg), COLUMNS, upper) is None

    def test_settings_change_only_alters(self):
        old = config()
        new = config(refresh_strategy="merge")
        changes = new.changeset(triggers_for(old), COLUMNS, COLUMNS)
        assert not changes.requires_full_refresh
        assert changes.reasons == ["its refresh settings or indexes changed"]

    def test_definition_change_rebuilds(self):
        old = config()
        new = DuckDBMaterializedViewSettings.parse().with_definition(
            "select 2", [ORDERS, CUSTOMERS]
        )
        changes = new.changeset(triggers_for(old), COLUMNS, COLUMNS)
        assert changes.requires_full_refresh
        assert changes.reasons == ["the model SQL or its upstreams changed"]

    def test_lost_upstream_triggers_rebuild(self):
        cfg = config()
        changes = cfg.changeset(triggers_for(cfg, upstreams=[ORDERS]), COLUMNS, COLUMNS)
        assert changes.requires_full_refresh
        assert "some upstreams lost their triggers" in changes.reasons

    def test_column_change_rebuilds(self):
        cfg = config()
        changes = cfg.changeset(triggers_for(cfg), COLUMNS, COLUMNS + [("extra", "INTEGER")])
        assert changes.reasons == ["the model's columns changed"]

    def test_no_triggers_rebuilds(self):
        changes = config().changeset([], COLUMNS, COLUMNS)
        assert changes.requires_full_refresh

    @pytest.mark.parametrize("strategy", ["merge", "delete+insert"])
    def test_missing_trigger_rebuilds(self, strategy):
        cfg = config(refresh_strategy=strategy)
        changes = cfg.changeset(triggers_for(cfg)[1:], COLUMNS, COLUMNS)
        assert changes.requires_full_refresh
        assert changes.reasons == ["some of its triggers are missing"]

    def test_missing_trigger_with_a_settings_change_rebuilds(self):
        old = config()
        new = config(refresh_strategy="merge")
        changes = new.changeset(triggers_for(old)[:-1], COLUMNS, COLUMNS)
        assert changes.requires_full_refresh

    def test_mixed_strategies_rebuild(self):
        cfg = config()
        merge = config(refresh_strategy="merge")
        rows = triggers_for(cfg)
        rows[0] = dict(
            rows[0], trigger_name=triggers_for(merge, version=cfg.version)[0]["trigger_name"]
        )
        assert cfg.changeset(rows, COLUMNS, COLUMNS).requires_full_refresh

    def test_triggers_from_before_the_version_field_rebuild(self):
        cfg = config()
        legacy = [
            dict(t, trigger_name=t["trigger_name"].rsplit(":", 1)[0]) for t in triggers_for(cfg)
        ]
        assert cfg.changeset(legacy, COLUMNS, COLUMNS).requires_full_refresh


class TestTriggerName:
    def test_parses_and_decodes(self):
        t = MaterializedViewTrigger.parse("dbt_mv:a%3Ab:c%25d:insert:1_delete:abc-def")
        assert (t.mv_schema, t.mv_identifier, t.event, t.op, t.version) == (
            "a:b",
            "c%d",
            "insert",
            "1_delete",
            "abc-def",
        )
        assert t.prefix == "dbt_mv:a%3Ab:c%25d:"
        assert t.mv_name == "a:b.c%d"

    def test_without_version(self):
        assert MaterializedViewTrigger.parse("dbt_mv:s:v:delete:merge").version is None

    @pytest.mark.parametrize(
        "name", ["dbt_mv__s__v__insert", "other:s:v:insert:merge", "dbt_mv:s:v"]
    )
    def test_not_ours(self, name):
        assert MaterializedViewTrigger.parse(name) is None


class FakeConnections:
    """Answers the two lookups: duckdb_functions() for trigger support, duckdb_triggers() for
    existing materialized_view triggers."""

    def __init__(self, has_triggers_function, mv_trigger_rows):
        self.has_triggers_function = has_triggers_function
        self.mv_trigger_rows = mv_trigger_rows
        self.queries = []

    def add_select_query(self, sql):
        self.queries.append(sql)
        if "duckdb_functions()" in sql:
            rows = [(1 if self.has_triggers_function else 0,)]
        else:
            time.sleep(0.01)  # widen the window for concurrent callers
            rows = self.mv_trigger_rows
        cursor = mock.Mock()
        cursor.fetchall.return_value = rows
        return None, cursor


def trigger_state_adapter(has_triggers_function=True, mv_trigger_rows=()):
    adapter = DuckDBAdapter.__new__(DuckDBAdapter)
    adapter._has_duckdb_triggers = None
    adapter._mv_triggers_exist = None
    adapter._mv_trigger_state_lock = threading.RLock()
    adapter.connections = FakeConnections(has_triggers_function, list(mv_trigger_rows))
    return adapter


def trigger_lookups(adapter):
    return [q for q in adapter.connections.queries if "duckdb_triggers()" in q and "FROM" in q]


class TestMvTriggersMayExist:
    def test_no_mv_triggers_looks_once(self):
        adapter = trigger_state_adapter()
        assert [adapter.mv_triggers_may_exist() for _ in range(5)] == [False] * 5
        assert len(trigger_lookups(adapter)) == 1
        assert len(adapter.connections.queries) == 2

    def test_existing_mv_triggers(self):
        adapter = trigger_state_adapter(mv_trigger_rows=[(1,)])
        assert adapter.mv_triggers_may_exist()
        assert adapter.mv_triggers_may_exist()
        assert len(trigger_lookups(adapter)) == 1

    def test_old_duckdb_never_queries_duckdb_triggers(self):
        adapter = trigger_state_adapter(has_triggers_function=False)
        assert not adapter.supports_triggers()
        assert not adapter.mv_triggers_may_exist()
        assert trigger_lookups(adapter) == []
        assert len(adapter.connections.queries) == 1

    def test_creating_triggers_turns_it_on(self):
        adapter = trigger_state_adapter()
        assert not adapter.mv_triggers_may_exist()
        assert adapter.note_mv_triggers_created() == ""
        assert adapter.mv_triggers_may_exist()
        assert len(trigger_lookups(adapter)) == 1

    def test_noted_before_first_lookup_skips_it(self):
        adapter = trigger_state_adapter()
        adapter.note_mv_triggers_created()
        assert adapter.mv_triggers_may_exist()
        assert trigger_lookups(adapter) == []

    def test_threads_share_one_lookup(self):
        adapter = trigger_state_adapter(mv_trigger_rows=[(1,)])
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _: adapter.mv_triggers_may_exist(), range(32)))
        assert all(results)
        assert len(adapter.connections.queries) == 2


class TestStripTrailingSemicolons:
    @pytest.mark.parametrize(
        "sql,expected",
        [
            ("select 1", "select 1"),
            ("select 1;", "select 1"),
            ("select 1 ;; -- done\n;  \n", "select 1"),
            ("select 1;\n-- trailing note\n", "select 1"),
            ("select 1 -- keep;", "select 1 -- keep;"),
            ("select 1 -- note\n;", "select 1 -- note"),
            ("select 1 /* a; */ ;", "select 1 /* a; */"),
            ("select 1; select 2", "select 1; select 2"),
            ("select 1 where s = 'a; -- b'", "select 1 where s = 'a; -- b'"),
            ("select 1 where s = 'it''s; -- b';", "select 1 where s = 'it''s; -- b'"),
            ('select 1 as "x; --y";', 'select 1 as "x; --y"'),
            ("select $$a; -- b$$;", "select $$a; -- b$$"),
            ("select 1 -- note\nfrom t", "select 1 -- note\nfrom t"),
        ],
    )
    def test_strip(self, sql, expected):
        assert DuckDBRelation.strip_mv_sql(sql) == expected

    def test_comment_of_dashes_is_linear(self):
        # The old regex backtracked exponentially on this
        sql = "select 1; " + "-" * 400 + "\nfrom t"
        start = time.monotonic()
        assert DuckDBRelation.strip_mv_sql(sql) == sql
        assert time.monotonic() - start < 1


class TestColumnOrder:
    def test_reordered_columns_are_unchanged(self):
        # An enforced contract creates the table in the YAML's column order
        cfg = config()
        assert cfg.changeset(triggers_for(cfg), list(reversed(COLUMNS)), COLUMNS) is None


class TestColumnCollations:
    def test_parses_create_table(self):
        sql = (
            'CREATE TABLE t(id INTEGER PRIMARY KEY, "Na,me" VARCHAR COLLATE nocase, '
            "n2 VARCHAR DEFAULT('a collate b'), d DECIMAL(10,2), "
            'e VARCHAR COLLATE nfc.noaccent, "q""x" VARCHAR COLLATE NOCASE, CHECK((e != \'x\')));'
        )
        assert DuckDBRelation.column_collations(sql) == {
            "na,me": "nocase",
            "e": "nfc.noaccent",
            'q"x': "nocase",
        }

    def test_no_sql(self):
        assert DuckDBRelation.column_collations(None) == {}


class TestIndexSignature:
    def test_catalog_and_config_match(self):
        assert DuckDBRelation.index_signature("[v, id]", True) == DuckDBRelation.index_signature(
            ["V", '"id"'], True
        )
        assert DuckDBRelation.index_signature("[v]", True) != DuckDBRelation.index_signature(
            ["v"], False
        )


class TestMergeClaims:
    def adapter(self, committed=()):
        """`committed`: trigger prefixes whose MERGE triggers the catalog shows."""
        adapter = DuckDBAdapter.__new__(DuckDBAdapter)
        adapter._mv_merge_claims = {}
        adapter._mv_merge_claims_lock = threading.Lock()
        adapter._mv_merge_triggers_committed = lambda database, prefix: prefix in committed
        return adapter

    def test_claim_released_when_model_finishes(self):
        adapter = self.adapter()
        assert adapter.claim_mv_merge_upstreams(["orders"], "mv_a", "model.p.mv_a") is None
        assert adapter.claim_mv_merge_upstreams(["orders"], "mv_b", "model.p.mv_b") == [
            "orders",
            "mv_a",
        ]
        # mv_a failed: its claim goes with it
        adapter._release_mv_merge_claims("model.p.mv_a")
        assert adapter.claim_mv_merge_upstreams(["orders"], "mv_b", "model.p.mv_b") is None

    def test_committed_view_keeps_its_claim(self):
        # mv_a committed its MERGE triggers. mv_b's transaction may predate that commit and
        # miss them in the catalog, so the claim has to keep refusing it.
        adapter = self.adapter(committed={"dbt_mv:main:mv_a:"})
        adapter.claim_mv_merge_upstreams(
            ["orders"], "mv_a", "model.p.mv_a", "db", "dbt_mv:main:mv_a:"
        )
        adapter._release_mv_merge_claims("model.p.mv_a")
        assert adapter.claim_mv_merge_upstreams(["orders"], "mv_b", "model.p.mv_b") == [
            "orders",
            "mv_a",
        ]

    def test_failed_view_releases_its_claim(self):
        adapter = self.adapter(committed=set())
        adapter.claim_mv_merge_upstreams(
            ["orders"], "mv_a", "model.p.mv_a", "db", "dbt_mv:main:mv_a:"
        )
        adapter._release_mv_merge_claims("model.p.mv_a")
        assert adapter.claim_mv_merge_upstreams(["orders"], "mv_b", "model.p.mv_b") is None

    def test_claims_are_all_or_nothing(self):
        # X reads a then b, Y reads b then a: whichever claims first gets both
        adapter = self.adapter()
        assert adapter.claim_mv_merge_upstreams(["a", "b"], "mv_x", "model.p.x") is None
        assert adapter.claim_mv_merge_upstreams(["b", "a"], "mv_y", "model.p.y") == ["a", "mv_x"]
        assert adapter._mv_merge_claims == {
            "a": ("mv_x", "model.p.x", "", ""),
            "b": ("mv_x", "model.p.x", "", ""),
        }

    def test_refused_view_claims_nothing(self):
        adapter = self.adapter()
        adapter.claim_mv_merge_upstreams(["b"], "mv_x", "model.p.x")
        assert adapter.claim_mv_merge_upstreams(["a", "b"], "mv_y", "model.p.y") == ["b", "mv_x"]
        assert "a" not in adapter._mv_merge_claims
