"""PostgreSQL connectivity and repeatable SQL migration support."""

from __future__ import annotations

import argparse
import os
from collections.abc import Iterator
from pathlib import Path

import psycopg

MIGRATIONS_DIRECTORY = Path(__file__).resolve().parents[3] / "migrations"


def database_url_from_environment() -> str:
    """Read the container-oriented database URL without supplying credentials in code."""
    try:
        return os.environ["DATABASE_URL"]
    except KeyError as error:
        message = "DATABASE_URL must be configured; use the Docker service host 'postgres'."
        raise RuntimeError(message) from error


def connect(database_url: str | None = None) -> psycopg.Connection[tuple[object, ...]]:
    """Connect using psycopg, accepting SQLAlchemy's psycopg URL spelling too."""
    url = (database_url or database_url_from_environment()).replace("postgresql+psycopg://", "postgresql://")
    return psycopg.connect(url)


def migration_files() -> Iterator[Path]:
    """Yield versioned SQL migrations in lexical order."""
    yield from sorted(MIGRATIONS_DIRECTORY.glob("[0-9][0-9][0-9]_*.sql"))


def run_migrations(connection: psycopg.Connection[tuple[object, ...]]) -> list[str]:
    """Apply each unapplied migration in its own transaction."""
    files = list(migration_files())
    if not files:
        raise RuntimeError(f"No migrations found in {MIGRATIONS_DIRECTORY}")
    with connection.transaction():
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version TEXT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
    applied = {
        row[0] for row in connection.execute("SELECT version FROM schema_migrations").fetchall()
    }
    completed: list[str] = []
    for path in files:
        if path.name in applied:
            continue
        with connection.transaction():
            connection.execute(path.read_text())
            connection.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (path.name,))
        completed.append(path.name)
    return completed


def main() -> None:
    parser = argparse.ArgumentParser(description="Apply PostgreSQL schema migrations.")
    parser.add_argument("--database-url", help="Overrides DATABASE_URL for this command.")
    arguments = parser.parse_args()
    with connect(arguments.database_url) as connection:
        applied = run_migrations(connection)
    print("Applied migrations:" if applied else "Database schema is current.")
    for migration in applied:
        print(migration)


if __name__ == "__main__":
    main()
