import re
from dataclasses import dataclass
from typing import Dict
from typing import List
from typing import Optional
from typing import Sequence
from typing import Tuple

import duckdb
from dbt_common.dataclass_schema import dbtClassMixin
from dbt_common.exceptions import DbtRuntimeError
from packaging.version import Version

from .utils import escape_sql_string
from .utils import is_quoted_sql_string
from .utils import validate_sql_identifier


@dataclass
class Extension(dbtClassMixin):
    name: str
    repo: str


# DuckDB accepts letters, digits, '_' and '-' in extension repository names,
# plus dot-separated domain names (e.g. aws.amazon.com) for host-based discovery.
EXTENSION_REPOSITORY_NAME_PATTERN = re.compile(r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$")

# The repositories that DuckDB ships with; these cannot be (re)declared in a profile
BUILTIN_EXTENSION_REPOSITORIES = frozenset(
    ["core", "core_nightly", "community", "local_build_debug", "local_build_release"]
)


@dataclass
class ExtensionRepository(dbtClassMixin):
    """A custom, signed DuckDB (2.0+) extension repository to register on connect."""

    # The name used to refer to the repository, e.g. `INSTALL a5 FROM query_farm`
    # or a host domain such as `aws.amazon.com` for .well-known discovery
    name: str

    # The URL prefix that the repository serves its extensions from; optional when
    # `name` is a domain name (e.g. `aws.amazon.com`) resolved via .well-known
    prefix: Optional[str] = None

    # An optional RSA public key (PEM, or the base64 body of the PEM) to pin;
    # if it is omitted, DuckDB fetches the key from the repository on first use
    public_key: Optional[str] = None

    def __post_init__(self):
        if not EXTENSION_REPOSITORY_NAME_PATTERN.match(self.name or ""):
            raise DbtRuntimeError(
                f"Invalid extension repository name '{self.name}': names can only "
                "contain letters, digits, '_', '-' or dot-separated domain labels"
            )
        # DuckDB lower-cases repository names, even quoted ones
        self.name = self.name.lower()
        if self.name in BUILTIN_EXTENSION_REPOSITORIES:
            raise DbtRuntimeError(
                f"Extension repository '{self.name}' is built into DuckDB and cannot be declared"
            )
        self.prefix = self.prefix or None
        if not self.prefix and "." not in self.name:
            raise DbtRuntimeError(
                f"Extension repository '{self.name}' must specify a prefix "
                "(or be a domain name like 'aws.amazon.com')"
            )


# Custom, signed extension repositories were introduced in DuckDB 2.0
MIN_EXTENSION_REPOSITORY_VERSION = Version("2.0.0")
# Host-based repositories (resolved via .well-known without WITH PREFIX) require DuckDB 2.0.1+
MIN_HOST_EXTENSION_REPOSITORY_VERSION = Version("2.0.1")


def supports_extension_repositories(version: Optional[str] = None) -> bool:
    return Version(version or duckdb.__version__) >= MIN_EXTENSION_REPOSITORY_VERSION


def supports_host_extension_repositories(version: Optional[str] = None) -> bool:
    return Version(version or duckdb.__version__) >= MIN_HOST_EXTENSION_REPOSITORY_VERSION


def normalize_public_key(key: str) -> str:
    """Reduce a PEM (or bare base64) public key to its base64 body, which is how
    DuckDB reports keys in duckdb_extension_repositories()."""
    body = [line for line in key.strip().splitlines() if not line.startswith("-----")]
    return "".join("".join(body).split())


def _normalize_prefix(prefix: str) -> str:
    return prefix.rstrip("/")


def create_repository_sql(repo: ExtensionRepository) -> str:
    sql = f'CREATE EXTENSION REPOSITORY IF NOT EXISTS "{repo.name}"'
    if repo.prefix:
        sql += f" WITH PREFIX '{escape_sql_string(repo.prefix)}'"
    if repo.public_key:
        sql += f" USING PUBLIC KEY '{escape_sql_string(repo.public_key.strip())}'"
    return sql


def _existing_repositories(conn) -> Dict[str, Tuple[str, List[str]]]:
    rows = conn.execute(
        "SELECT repository_name, prefix, public_keys FROM duckdb_extension_repositories()"
    ).fetchall()
    return {name: (prefix, list(keys or [])) for name, prefix, keys in rows}


def _check_repository(repo: ExtensionRepository, prefix: str, keys: List[str]):
    if repo.prefix and _normalize_prefix(prefix) != _normalize_prefix(repo.prefix):
        raise DbtRuntimeError(
            f"Extension repository '{repo.name}' is already registered with prefix "
            f"'{prefix}', which does not match the configured prefix '{repo.prefix}'. "
            f'Run DROP EXTENSION REPOSITORY "{repo.name}" (or choose another name) '
            "if the repository's trust configuration should change."
        )
    if repo.public_key and normalize_public_key(repo.public_key) not in keys:
        raise DbtRuntimeError(
            f"Extension repository '{repo.name}' is already registered with a public key "
            "that does not match the configured public_key. "
            f'Run DROP EXTENSION REPOSITORY "{repo.name}" (or choose another name) '
            "if the repository's trust configuration should change."
        )


def register_extension_repositories(conn, repos: Sequence[ExtensionRepository]):
    """Ensure that each declared repository is registered with a matching prefix and key,
    creating the ones that do not exist yet."""
    if not repos:
        return
    if not supports_extension_repositories():
        raise DbtRuntimeError(
            "The extension_repositories profile setting requires DuckDB "
            f"{MIN_EXTENSION_REPOSITORY_VERSION} or later (found {duckdb.__version__})"
        )
    if any(not repo.prefix for repo in repos) and not supports_host_extension_repositories():
        raise DbtRuntimeError(
            "Host-based extension_repositories without a prefix require DuckDB "
            f"{MIN_HOST_EXTENSION_REPOSITORY_VERSION} or later (found {duckdb.__version__})"
        )

    # 'forbidden' also distrusts repositories that already exist, so their
    # extensions could not be loaded even if we did not need to create them
    rows = conn.execute("SELECT current_setting('allow_extension_repositories')").fetchall()
    allowed = rows[0][0]
    if str(allowed).lower() == "forbidden":
        raise DbtRuntimeError(
            "The profile declares extension_repositories, but allow_extension_repositories "
            "is set to 'forbidden' on this connection"
        )

    names = [repo.name for repo in repos]
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        raise DbtRuntimeError(
            f"Extension repositories are declared more than once: {', '.join(duplicates)}"
        )

    # Host-based repositories (without an explicit prefix) already work under DuckDB's
    # default 'hosts' and 'hosts_only' levels, and setting 'allowed' from 'hosts_only'
    # fails because allow_extension_repositories can only be tightened. Only set 'allowed'
    # when a repository declares an explicit prefix.
    if any(repo.prefix for repo in repos) and str(allowed).lower() != "allowed":
        conn.execute("SET allow_extension_repositories = 'allowed'")

    existing = _existing_repositories(conn)
    missing = []
    for repo in repos:
        if repo.name in existing:
            _check_repository(repo, *existing[repo.name])
        else:
            missing.append(repo)

    if missing:
        for repo in missing:
            conn.execute(create_repository_sql(repo))

        # IF NOT EXISTS guards against another process registering the same repository
        # concurrently; re-check so that a mismatched concurrent registration is reported
        existing = _existing_repositories(conn)
        for repo in missing:
            _check_repository(repo, *existing[repo.name])


def install_and_load_extension(conn, ext: Extension):
    """Install and load an extension that is configured as a name/repo pair."""
    ext_name = validate_sql_identifier(ext.name, context="extension name")
    custom_repo = (
        ext.repo.lower() not in BUILTIN_EXTENSION_REPOSITORIES
        and EXTENSION_REPOSITORY_NAME_PATTERN.match(ext.repo)
        and supports_extension_repositories()
    )
    if custom_repo:
        # DuckDB stores extensions from custom repositories separately, so a bare
        # LOAD would not find them: the repository is needed for both steps. Repository
        # names are case-insensitive and stored in lower case.
        repo = ext.repo.lower()
        conn.execute(f'INSTALL {ext_name} FROM "{repo}"')
        conn.execute(f'LOAD {ext_name} FROM "{repo}"')
    else:
        if (
            ext.repo.lower() in BUILTIN_EXTENSION_REPOSITORIES
            or EXTENSION_REPOSITORY_NAME_PATTERN.match(ext.repo)
            or is_quoted_sql_string(ext.repo)
        ):
            repo_sql = ext.repo
        else:
            repo_sql = f"'{escape_sql_string(ext.repo)}'"
        conn.execute(f"install {ext_name} from {repo_sql}")
        conn.load_extension(ext_name)
