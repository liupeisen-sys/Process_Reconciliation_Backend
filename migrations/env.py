"""Apply PostgreSQL schema migrations on a dedicated connection."""

import os

from alembic import context
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool


def database_url():
    url = os.environ.get("RECON_DATABASE_URL") or context.config.get_main_option("sqlalchemy.url")
    if not url:
        raise ValueError("Set RECON_DATABASE_URL to run PostgreSQL migrations")
    parsed = make_url(url)
    if parsed.drivername not in {"postgres", "postgresql", "postgresql+psycopg"}:
        raise ValueError("Expected a PostgreSQL database URL")
    return parsed.set(drivername="postgresql+psycopg")


def run_online():
    existing = context.config.attributes.get("connection")
    if existing is not None:
        migrate(existing)
        return
    engine = create_engine(database_url(), poolclass=NullPool)
    try:
        with engine.connect() as connection:
            migrate(connection)
    finally:
        engine.dispose()


def migrate(connection):
    context.configure(connection=connection, transactional_ddl=True)
    with context.begin_transaction():
        # Two migrators should not both decide to apply the initial revision.
        connection.exec_driver_sql("SELECT pg_advisory_xact_lock(170094632, 1)")
        context.run_migrations()


if context.is_offline_mode():
    context.configure(url=database_url(), literal_binds=True, dialect_opts={"paramstyle": "named"})
    with context.begin_transaction():
        context.run_migrations()
else:
    run_online()
