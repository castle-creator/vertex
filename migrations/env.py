"""Connect Alembic to Vertex's model metadata and PostgreSQL database."""

from alembic import context
from dotenv import load_dotenv

from scripts.check_database import create_database_engine
from src.vertex.models import Base


def run_migrations_online():
    """Use the local database URL to compare or change the live schema."""
    load_dotenv()
    engine = create_database_engine()
    try:
        with engine.connect() as connection:
            context.configure(
                connection=connection, target_metadata=Base.metadata
            )
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


def run_migrations_offline():
    """Render PostgreSQL migration SQL without connecting to a database."""
    context.configure(
        dialect_name="postgresql",
        target_metadata=Base.metadata,
        literal_binds=True,
    )
    with context.begin_transaction():
        context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
