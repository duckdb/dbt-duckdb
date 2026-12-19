import re
import threading
from collections import defaultdict
from typing import Any
from typing import Callable
from typing import Optional

from dbt_common.contracts.constraints import ConstraintType
from dbt_common.exceptions import DbtRuntimeError

NON_TABLE_RESOURCE_TYPES = frozenset({"test", "unit_test"})


def relation_components(relation: Any) -> tuple[str, str, str]:
    database = getattr(relation, "database", None)
    schema = getattr(relation, "schema", None)
    identifier = (
        getattr(relation, "identifier", None)
        or getattr(relation, "alias", None)
        or getattr(relation, "name", None)
    )
    if not database or not schema or not identifier:
        raise DbtRuntimeError(
            "Foreign key metadata requires a relation with a database, schema, "
            f"and identifier; got {relation}"
        )
    return str(database), str(schema), str(identifier)


class ForeignKeyManager:
    """Tracks existing and declared foreign-key constraints and serializes conflicting builds.

    Creating or dropping a table with a foreign key also alters the table it
    references, so DuckDB raises a write-write conflict when two models that share
    a foreign key relationship are built in concurrent transactions. Models that
    declare a foreign key, or that a foreign key currently references, take this
    lock for the whole materialization.
    """

    _foreign_key_lock = threading.Lock()

    def __init__(
        self,
        *,
        execute: Callable[..., Any],
        supports_foreign_keys: Callable[[str], bool],
    ) -> None:
        self._execute = execute
        self._supports_foreign_keys = supports_foreign_keys
        self._existing_key_constraints: Optional[
            dict[tuple[str, str, str], set[ConstraintType]]
        ] = None
        self._foreign_key_references: Optional[dict[tuple[str, str], dict[str, set[str]]]] = None
        self._foreign_key_table_names: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
        self._cache_lock = threading.RLock()

    @staticmethod
    def _unquote_identifier(raw: str) -> str:
        raw = raw.strip()
        if len(raw) >= 2 and raw[0] == '"' and raw[-1] == '"':
            return raw[1:-1].replace('""', '"')
        return raw

    @staticmethod
    def _key_constraint_types(model: Any) -> set[ConstraintType]:
        contract = getattr(model, "contract", None)
        if not (contract and contract.enforced):
            return set()
        constraints = list(getattr(model, "constraints", None) or [])
        for column in (getattr(model, "columns", None) or {}).values():
            constraints.extend(column.constraints or [])
        key_types = {ConstraintType.primary_key, ConstraintType.unique, ConstraintType.foreign_key}
        return {constraint.type for constraint in constraints} & key_types

    @classmethod
    def _extract_referenced_table(cls, constraint: Any) -> Optional[str]:
        target = getattr(constraint, "to", None)
        if not isinstance(target, str) or not target.strip():
            expression = getattr(constraint, "expression", None)
            if not isinstance(expression, str) or not expression.strip():
                return None
            expr = expression.strip()
            match = re.search(r"\breferences\s+(.+)", expr, flags=re.IGNORECASE)
            if match:
                expr = match.group(1).strip()
            target = expr.split("(", 1)[0].strip()
        if not target:
            return None
        parts = re.findall(r'"(?:[^"]|"")*"|[^.\s]+', target.strip())
        if not parts:
            return None
        return cls._unquote_identifier(parts[-1])

    @classmethod
    def _declared_foreign_key_targets(cls, model: Any) -> set[str]:
        contract = getattr(model, "contract", None)
        if not (contract and contract.enforced):
            return set()
        constraints = list(getattr(model, "constraints", None) or [])
        for column in (getattr(model, "columns", None) or {}).values():
            constraints.extend(column.constraints or [])
        targets: set[str] = set()
        for constraint in constraints:
            if constraint.type == ConstraintType.foreign_key:
                target = cls._extract_referenced_table(constraint)
                if target:
                    targets.add(target)
        return targets

    def _load_key_constraints(self) -> None:
        if self._existing_key_constraints is not None:
            return
        by_name = {
            "PRIMARY KEY": ConstraintType.primary_key,
            "UNIQUE": ConstraintType.unique,
            "FOREIGN KEY": ConstraintType.foreign_key,
        }
        # duckdb_constraints() walks every attached catalog regardless of WHERE
        # filters, so snapshot all key constraints and FK references once before
        # models run rather than re-scanning mid-run. Constraints added during this
        # run are tracked from each model's declared contract.
        _, table = self._execute(
            """
            select database_name, schema_name, table_name, constraint_type, referenced_table
            from duckdb_constraints()
            where constraint_type in ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY')
            """,
            fetch=True,
        )
        constraints_by_relation: dict[tuple[str, str, str], set[ConstraintType]] = defaultdict(set)
        fk_refs: dict[tuple[str, str], dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
        table_names: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
        for row in table:
            db_key = str(row[0]).casefold()
            schema_key = str(row[1]).casefold()
            table_name = str(row[2])
            table_key = table_name.casefold()
            constraint_type = by_name[row[3]]
            constraints_by_relation[(db_key, schema_key, table_key)].add(constraint_type)
            if constraint_type == ConstraintType.foreign_key and len(row) > 4 and row[4]:
                ref_name = str(row[4])
                ref_key = ref_name.casefold()
                if table_key != ref_key:
                    fk_refs[(db_key, schema_key)][table_key].add(ref_key)
                    table_names[(db_key, schema_key)][table_key] = table_name
                    table_names[(db_key, schema_key)].setdefault(ref_key, ref_name)
        self._existing_key_constraints = constraints_by_relation
        self._foreign_key_references = fk_refs
        self._foreign_key_table_names = table_names

    def _record_declared_foreign_keys(self, model: Any) -> None:
        targets = self._declared_foreign_key_targets(model)
        if not targets:
            return
        database, schema, identifier = relation_components(model)
        schema_key = (database.casefold(), schema.casefold())
        table_key = identifier.casefold()
        with self._cache_lock:
            self._load_key_constraints()
            assert self._foreign_key_references is not None
            schema_fks = self._foreign_key_references.setdefault(schema_key, defaultdict(set))
            names = self._foreign_key_table_names[schema_key]
            for target_name in targets:
                target_key = target_name.casefold()
                if table_key != target_key:
                    schema_fks[table_key].add(target_key)
                    names[table_key] = identifier
                    names.setdefault(target_key, target_name)

    def is_foreign_key_target(self, model: Any) -> bool:
        # Foreign keys cannot cross schemas in DuckDB, so only this schema can hold one
        database, schema, identifier = relation_components(model)
        if not self._supports_foreign_keys(database):
            return False
        schema_key = (database.casefold(), schema.casefold())
        target_key = identifier.casefold()
        with self._cache_lock:
            self._load_key_constraints()
            assert self._foreign_key_references is not None
            fks = self._foreign_key_references.get(schema_key, {})
            return any(target_key in refs for refs in fks.values())

    def foreign_key_dependents(self, relation: Any) -> list[tuple[str, int, str]]:
        """Return (table_name, depth, referenced_table) rows for all tables that
        directly or transitively reference `relation` via a foreign key, deepest first."""
        database, schema, identifier = relation_components(relation)
        if not self._supports_foreign_keys(database):
            return []
        schema_key = (database.casefold(), schema.casefold())
        target_key = identifier.casefold()
        with self._cache_lock:
            self._load_key_constraints()
            assert self._foreign_key_references is not None
            fks = self._foreign_key_references.get(schema_key, {})
            if not fks:
                return []
            names = self._foreign_key_table_names.get(schema_key, {})
            referenced_by: dict[str, set[str]] = defaultdict(set)
            for table_key, refs in fks.items():
                for ref_key in refs:
                    referenced_by[ref_key].add(table_key)
            depths: dict[str, int] = {}
            stack: list[tuple[str, int, frozenset[str]]] = [
                (dep, 1, frozenset({target_key, dep}))
                for dep in referenced_by.get(target_key, set())
            ]
            while stack:
                table_key, depth, visited = stack.pop()
                if depth <= depths.get(table_key, 0):
                    continue
                depths[table_key] = depth
                for dep in referenced_by.get(table_key, set()):
                    if dep not in visited:
                        stack.append((dep, depth + 1, visited | {dep}))
            rows = [
                (
                    names.get(table_key, table_key),
                    depth,
                    names.get(ref_key, ref_key),
                )
                for table_key, depth in depths.items()
                for ref_key in fks.get(table_key, set())
            ]
            rows.sort(key=lambda row: (-row[1], row[0], row[2]))
            return rows

    def existing_key_constraint_types_set(self, relation: Any) -> set[ConstraintType]:
        database, schema, identifier = relation_components(relation)
        if not self._supports_foreign_keys(database):
            return set()
        relation_key = (database.casefold(), schema.casefold(), identifier.casefold())
        with self._cache_lock:
            self._load_key_constraints()
            assert self._existing_key_constraints is not None
            return set(self._existing_key_constraints.get(relation_key, set()))

    def existing_key_constraint_types(self, relation: Any) -> list[str]:
        return sorted(item.value for item in self.existing_key_constraint_types_set(relation))

    def acquire_lock(self, model: Any) -> bool:
        """Take the foreign key lock if this model needs it, returning whether it does."""
        if getattr(model, "resource_type", None) in NON_TABLE_RESOURCE_TYPES:
            return False
        database, _, _ = relation_components(model)
        if not self._supports_foreign_keys(database):
            # Other catalogs keep their constraints as declared, without our handling
            return False
        types = self._key_constraint_types(model)
        if not types:
            types = self.existing_key_constraint_types_set(model)
            if not types:
                return False
        self._foreign_key_lock.acquire()
        # Check for references only while holding the lock: a foreign key model being
        # built in another thread records its references while holding the lock.
        try:
            types |= self.existing_key_constraint_types_set(model)
            self._record_declared_foreign_keys(model)
            if ConstraintType.foreign_key in types or self.is_foreign_key_target(model):
                return True
        except BaseException:
            self._foreign_key_lock.release()
            raise
        self._foreign_key_lock.release()
        return False

    def release_lock(self) -> None:
        self._foreign_key_lock.release()
