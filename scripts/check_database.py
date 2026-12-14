"""Check the PostgreSQL connection and local migration permissions."""

import os

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError


def create_database_engine():
    """Configure SQLAlchemy to connect to the database in DATABASE_URL."""
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise ValueError("Set DATABASE_URL in the local .env file.")

    return create_engine(database_url, connect_args={"connect_timeout": 5})


def read_database_identity(engine):
    """Return the database, active role, and public schema permission.

    Args:
        engine (Engine): SQLAlchemy engine for Vertex PostgreSQL.
    """
    query = text("""
        SELECT
            current_database(),
            current_user,
            has_schema_privilege(current_user, 'public', 'CREATE')
    """)
    # The first checkout opens a PostgreSQL connection through psycopg.
    with engine.connect() as connection:
        return tuple(connection.execute(query).one())


def main():
    """Print the live connection details and check migration access."""
    load_dotenv()
    engine = create_database_engine()
    try:
        database_name, login_role, can_create = read_database_identity(engine)
    finally:
        engine.dispose()

    print(f"Database: {database_name}")
    print(f"Role: {login_role}")
    print(f"Can create in public: {can_create}")
    if not can_create:
        raise SystemExit("This role cannot create tables in public.")


if __name__ == "__main__":
    try:
        main()
    except ValueError as error:
        raise SystemExit(str(error)) from None
    except SQLAlchemyError as error:
        raise SystemExit(
            f"Database check failed ({type(error).__name__}). "
            "Check the service, DATABASE_URL, and login in pgAdmin."
        ) from None
