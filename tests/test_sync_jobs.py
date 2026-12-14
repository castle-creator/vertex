"""Exercise the queue migration in a disposable PostgreSQL schema."""

from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
import os
from threading import Barrier
import unittest
from uuid import uuid4

from alembic.migration import MigrationContext
from alembic.operations import Operations
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from scripts.check_database import create_database_engine
from src.vertex.models import SyncJob
from src.vertex.sync_jobs import enqueue_sync_job


PRODUCT = "gid://shopify/Product/123"
migration = import_module(
    "migrations.versions.a0260c14a840_create_sync_jobs"
)


@unittest.skipUnless(os.getenv("VERTEX_TEST_POSTGRES") == "1",
                     "Set VERTEX_TEST_POSTGRES=1 for PostgreSQL tests")
class SyncJobTests(unittest.TestCase):
    def setUp(self):
        load_dotenv()
        self.engine = create_database_engine()
        self.addCleanup(self.engine.dispose)
        self.schema = "vertex_test_" + uuid4().hex
        with self.engine.begin() as conn:
            conn.execute(text(f"CREATE SCHEMA {self.schema}"))
            self.set_path(conn)
            with Operations.context(MigrationContext.configure(conn)):
                migration.upgrade()
        self.addCleanup(self.drop_schema)

    def set_path(self, connection):
        connection.execute(text(f"SET LOCAL search_path TO {self.schema}"))
        connection.execute(text("SET LOCAL lock_timeout = '5s'"))

    def drop_schema(self):
        with self.engine.begin() as conn:
            self.set_path(conn)
            with Operations.context(MigrationContext.configure(conn)):
                migration.downgrade()
            conn.execute(text(f"DROP SCHEMA {self.schema}"))

    def test_concurrent_requests_share_one_pending_job(self):
        ready = Barrier(3)

        def submit(trigger):
            with Session(self.engine) as session, session.begin():
                self.set_path(session)
                ready.wait(timeout=10)
                return enqueue_sync_job(session, PRODUCT, trigger)

        with ThreadPoolExecutor(max_workers=3) as pool:
            ids = list(pool.map(submit, ["manual", "webhook", "scheduled"]))
        self.assertEqual(len(set(ids)), 1)

    def test_one_successor_waits_for_running_job(self):
        with Session(self.engine) as session, session.begin():
            self.set_path(session)
            first = enqueue_sync_job(session, PRODUCT, "manual")
            self.assertEqual(
                enqueue_sync_job(session, PRODUCT, "webhook"), first
            )
            job = session.get(SyncJob, first)
            self.assertEqual(job.trigger_type, "manual")
            job.status = "running"
            session.flush()
            second = enqueue_sync_job(session, PRODUCT, "webhook")
            self.assertNotEqual(first, second)
            self.assertEqual(
                enqueue_sync_job(session, PRODUCT, "scheduled"), second
            )
            successor = session.get(SyncJob, second)
            with self.assertRaises(IntegrityError), session.begin_nested():
                successor.status = "running"
                session.flush()
            job.status = "succeeded"
            session.flush()
            successor.status = "running"
            session.flush()
            successor.status = "succeeded"

    def test_distinct_products_and_caller_rollback(self):
        with Session(self.engine) as session:
            self.set_path(session)
            first = enqueue_sync_job(session, PRODUCT, "manual")
            other = enqueue_sync_job(session, PRODUCT + "4", "manual")
            self.assertNotEqual(first, other)
            session.rollback()
            self.set_path(session)
            self.assertIsNone(session.get(SyncJob, first))
