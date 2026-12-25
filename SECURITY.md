# Security Policy

## Reporting a Vulnerability

If you believe you have found a security vulnerability in `dbt-duckdb`, please report it privately using [GitHub Security Advisories](https://github.com/duckdb/dbt-duckdb/security/advisories/new) rather than opening a public issue.

## Threat Model & Trust Boundaries

`dbt-duckdb` is a dbt adapter that runs locally (or against a configured remote DuckDB/MotherDuck environment) on behalf of a developer or CI job.

### Trusted Inputs

The following files and configurations are **trusted developer inputs**:

- `profiles.yml` (paths, attachments, settings, secrets, extensions, plugins, filesystems)
- `dbt_project.yml` and model/source/seed/snapshot YAML configurations
- SQL models, Jinja macros, and Python models

By design, dbt and `dbt-duckdb` execute arbitrary SQL, DuckDB extensions, and Python code defined in these files. Accordingly, reports whose only impact requires an attacker to already control `profiles.yml` or dbt project files (for example, SQL or template injection from a profile option into the user's own DuckDB connection) are **out of scope as security vulnerabilities**. We still welcome clean bug reports or PRs for quoting/escaping edge cases with unusual identifiers or paths, and track them as regular bugs.

### In-Scope Security Issues

Examples of issues we treat as security vulnerabilities include:

- **Credential or secret leakage**: unintentionally writing passwords, tokens, DSN credentials, or secret values to logs, `dbt debug` output, or error messages.
- **Untrusted data leading to code execution**: arbitrary code execution or unintended file access triggered solely by reading untrusted *data* from an external table, file, or catalog (without attacker-controlled project or profile config).
- **Isolation bypasses**: bypassing explicit runtime restrictions such as MotherDuck SaaS mode.
