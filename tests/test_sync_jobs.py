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
import requests
from sqlalchemy import event, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from scripts.check_database import create_database_engine
from src.vertex.models import SyncAttempt, SyncJob
from src.vertex.sync_attempts import SyncAttemptError, finish_sync_attempt
from src.vertex.sync_jobs import (
    claim_sync_job, enqueue_sync_job, fail_sync_job, finish_sync_job,
)


PRODUCT = "gid://shopify/Product/123"
migrations = (
    import_module("migrations.versions.6a101200f18e_create_sync_attempts"),
    import_module("migrations.versions.a0260c14a840_create_sync_jobs"),
    import_module(
        "migrations.versions.810075e70a98_link_sync_attempts_to_jobs"
    ),
    import_module(
        "migrations.versions.bc0a1a64aaf5_hold_jobs_for_retry_or_recovery"
    ),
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
                for migration in migrations:
                    migration.upgrade()
        self.addCleanup(self.drop_schema)
        self.worker = self.engine.execution_options(
            schema_translate_map={None: self.schema}
        )

    def set_path(self, connection):
        connection.execute(text(f"SET LOCAL search_path TO {self.schema}"))
        connection.execute(text("SET LOCAL lock_timeout = '5s'"))

    def drop_schema(self):
        with self.engine.begin() as conn:
            self.set_path(conn)
            # Older revisions cannot represent waiting jobs.
            conn.execute(text(
                f"TRUNCATE {self.schema}.sync_attempts, "
                f"{self.schema}.sync_jobs"
            ))
            with Operations.context(MigrationContext.configure(conn)):
                for migration in reversed(migrations):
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

    def test_two_workers_claim_one_job_only_once(self):
        with Session(self.worker) as session, session.begin():
            job_id = enqueue_sync_job(session, PRODUCT, "manual")
        ready = Barrier(2)

        def claim():
            ready.wait(timeout=10)
            return claim_sync_job(self.worker)

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(claim) for _ in range(2)]
            results = [future.result() for future in futures]
        self.assertEqual(results.count(None), 1)
        winner = next(result for result in results if result is not None)
        self.assertEqual(winner.job_id, job_id)
        self.assertEqual(winner.shopify_product_id, PRODUCT)
        with Session(self.worker) as session:
            self.assertEqual(session.get(SyncJob, job_id).status, "running")
            attempt = session.scalars(select(SyncAttempt)).one()
            self.assertEqual(attempt.id, winner.attempt_id)
            self.assertEqual(attempt.sync_job_id, job_id)
            self.assertEqual(attempt.shopify_product_id, PRODUCT)
            self.assertEqual(attempt.status, "running")

    def test_skip_locked_row_and_defer_running_products_successor(self):
        with Session(self.worker) as session, session.begin():
            first = enqueue_sync_job(session, PRODUCT, "manual")
            other = enqueue_sync_job(session, PRODUCT + "4", "webhook")
        with Session(self.worker) as session, session.begin():
            session.get(SyncJob, first, with_for_update=True)
            # Bound the wait if SKIP LOCKED is accidentally removed.
            event.listen(self.worker, "begin", self.set_path)
            self.assertEqual(claim_sync_job(self.worker).job_id, other)
        self.assertEqual(claim_sync_job(self.worker).job_id, first)
        with Session(self.worker) as session, session.begin():
            enqueue_sync_job(session, PRODUCT, "scheduled")
        self.assertIsNone(claim_sync_job(self.worker))

    def test_attempt_failure_leaves_job_pending(self):
        with Session(self.worker) as session, session.begin():
            job_id = enqueue_sync_job(session, PRODUCT, "manual")
            session.execute(text(
                f"ALTER TABLE {self.schema}.sync_attempts "
                "ADD CONSTRAINT reject_attempt CHECK (false)"
            ))
        with self.assertRaises(IntegrityError):
            claim_sync_job(self.worker)
        with Session(self.worker) as session:
            self.assertEqual(session.get(SyncJob, job_id).status, "pending")
            self.assertIsNone(session.scalar(select(SyncAttempt)))

    def queue_and_claim(self, product=PRODUCT):
        with Session(self.worker) as session, session.begin():
            enqueue_sync_job(session, product, "manual")
        return claim_sync_job(self.worker)

    def test_job_and_attempt_outcomes(self):
        cases = [
            ("succeeded", False, "succeeded"),
            ("failed", False, "failed"),
            ("failed", True, "retry_pending"),
            ("interrupted", False, "recovery_pending"),
            ("outcome_unknown", False, "recovery_pending"),
        ]
        for i, (status, retry, expected) in enumerate(cases):
            with self.subTest(status=status, retry=retry):
                claim = self.queue_and_claim(PRODUCT + str(i))
                message = None if status == "succeeded" else "test error"
                result = finish_sync_job(
                    self.worker, claim, status, message, retryable=retry
                )
                self.assertEqual(result, expected)
                with Session(self.worker) as session:
                    job = session.get(SyncJob, claim.job_id)
                    attempt = session.get(SyncAttempt, claim.attempt_id)
                    self.assertEqual(job.status, expected)
                    self.assertEqual(attempt.status, status)
                    self.assertEqual(attempt.error_message, message)
                    self.assertIsNotNone(attempt.finished_at)

    def test_api_failure_controls_persisted_outcome(self):
        cases = (
            ("shopify_read", requests.ReadTimeout(), "failed",
             "retry_pending"),
            ("airtable_patch", requests.ReadTimeout(), "outcome_unknown",
             "recovery_pending"),
            ("airtable_patch", requests.ConnectTimeout(), "failed",
             "retry_pending"),
        )
        for i, (operation, error, outcome, expected) in enumerate(cases):
            with self.subTest(operation=operation, error=type(error)):
                claim = self.queue_and_claim(PRODUCT + str(i))
                fail_sync_job(self.worker, claim, operation, error)
                with Session(self.worker) as session:
                    job = session.get(SyncJob, claim.job_id)
                    attempt = session.get(SyncAttempt, claim.attempt_id)
                    self.assertEqual(job.status, expected)
                    self.assertEqual(attempt.status, outcome)
                    self.assertIn(type(error).__name__, attempt.error_message)

    def test_waiting_job_blocks_only_its_own_product(self):
        for status in ("failed", "outcome_unknown"):
            with self.subTest(status=status):
                product = PRODUCT + ("1" if status == "failed" else "2")
                claim = self.queue_and_claim(product)
                with Session(self.worker) as session, session.begin():
                    successor = enqueue_sync_job(session, product, "webhook")
                finish_sync_job(
                    self.worker, claim, status, retryable=status == "failed"
                )
                self.assertIsNone(claim_sync_job(self.worker))
                with Session(self.worker) as session, session.begin():
                    with self.assertRaises(IntegrityError):
                        with session.begin_nested():
                            job = session.get(SyncJob, successor)
                            job.status = "running"
                            session.flush()
        other = self.queue_and_claim(PRODUCT)
        self.assertEqual(other.shopify_product_id, PRODUCT)

    def test_mismatched_attempt_rolls_back_job_update(self):
        first = self.queue_and_claim()
        second = self.queue_and_claim(PRODUCT + "4")
        wrong = first._replace(attempt_id=second.attempt_id)
        with self.assertRaises(SyncAttemptError):
            finish_sync_job(self.worker, wrong, "succeeded")
        with self.assertRaises(SyncAttemptError):
            finish_sync_attempt(self.worker, first.attempt_id, "failed")
        with self.assertRaises(ValueError):
            finish_sync_job(
                self.worker, first, "outcome_unknown", retryable=True
            )
        with Session(self.worker) as session:
            for claim in (first, second):
                job = session.get(SyncJob, claim.job_id)
                attempt = session.get(SyncAttempt, claim.attempt_id)
                self.assertEqual(job.status, "running")
                self.assertEqual(attempt.status, "running")
                self.assertIsNone(attempt.finished_at)

    def test_competing_finalizers_preserve_one_consistent_result(self):
        claim = self.queue_and_claim()
        ready = Barrier(2)

        def finish(status):
            ready.wait(timeout=10)
            try:
                return finish_sync_job(self.worker, claim, status)
            except SyncAttemptError:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(finish, ["succeeded", "failed"]))
        self.assertEqual(results.count(None), 1)
        winner = next(status for status in results if status)
        with Session(self.worker) as session:
            job = session.get(SyncJob, claim.job_id)
            attempt = session.get(SyncAttempt, claim.attempt_id)
            self.assertEqual(job.status, winner)
            self.assertEqual(attempt.status, winner)
