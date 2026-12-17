"""Exercise the queue migration in a disposable PostgreSQL schema."""

from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
import json
from multiprocessing import get_context
import os
import sys
from threading import Barrier
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from alembic.migration import MigrationContext
from alembic.operations import Operations
from dotenv import load_dotenv
import requests
from sqlalchemy import event, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from scripts import run_worker
from scripts.check_database import create_database_engine
from scripts.sync_catalog import load_airtable_destination
from src.vertex.models import SyncAttempt, SyncJob
from src.vertex.sync_attempts import SyncAttemptError, finish_sync_attempt
from src.vertex.sync_jobs import (
    claim_sync_job, enqueue_sync_job, fail_sync_job, finish_sync_job,
)
from src.vertex.sync_worker import run_one_sync_job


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
class PostgresQueueCase(unittest.TestCase):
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

    def enqueue(self, product=PRODUCT):
        with Session(self.worker) as session, session.begin():
            return enqueue_sync_job(session, product, "manual")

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


class SyncJobTests(PostgresQueueCase):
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


class SyncWorkerTests(PostgresQueueCase):
    def setUp(self):
        super().setUp()
        self.shopify = Mock(spec=requests.Session)
        self.airtable = Mock(spec=requests.Session)
        self.fetch = self.enterContext(patch(
            "src.vertex.sync_worker.fetch_product"
        ))
        self.fetch.return_value = {
            "id": PRODUCT, "title": "Wax", "handle": "wax",
            "vendor": "Shop", "productType": "Wax", "status": "ACTIVE",
            "tags": [], "updatedAt": "2026-12-14T00:00:00Z",
            "variants": {"nodes": [{
                "id": "gid://shopify/ProductVariant/456", "title": "Blue",
                "sku": "B", "price": "10", "inventoryQuantity": 2,
                "inventoryItem": None,
            }]},
        }
        self.destination = self.enterContext(patch(
            "src.vertex.sync_worker.load_airtable_destination",
            return_value=("products", "variants", {"ACTIVE"}),
        ))
        self.enterContext(patch("scripts.sync_catalog.sleep"))
        self.airtable.patch.side_effect = self.saved

    def saved(self, url, *, json, timeout):
        record_id = "recParent" if url == "products" else "recChild"
        response = Mock()
        response.status_code = 200
        response.json.return_value = {
            "createdRecords": [record_id], "updatedRecords": [],
            "records": [{"id": record_id, **json["records"][0]}],
        }
        return response

    def execute_one(self):
        return run_one_sync_job(
            self.worker, self.shopify, self.airtable, apply=True
        )

    def check_rows(self, job_status, attempt_status):
        with Session(self.worker) as session:
            attempt = session.scalars(select(SyncAttempt)).one()
            job = session.get(SyncJob, attempt.sync_job_id)
            self.assertEqual(job.shopify_product_id, PRODUCT)
            self.assertEqual(attempt.shopify_product_id, PRODUCT)
            self.assertEqual(job.status, job_status)
            self.assertEqual(attempt.status, attempt_status)
            self.assertEqual(
                attempt.finished_at is None, attempt_status == "running"
            )
            return job.id, attempt.id, attempt.error_message

    def test_empty_queue_and_missing_permission(self):
        self.assertIsNone(self.execute_one())
        job_id = self.enqueue()
        with self.assertRaises(ValueError):
            run_one_sync_job(
                self.worker, self.shopify, self.airtable, apply=False
            )
        self.fetch.assert_not_called()
        self.destination.assert_not_called()
        self.airtable.patch.assert_not_called()
        with Session(self.worker) as session:
            self.assertIsNone(session.scalar(select(SyncAttempt)))
            self.assertEqual(session.get(SyncJob, job_id).status, "pending")

    def test_one_committed_claim_and_linked_variant(self):
        first = self.enqueue()
        second = self.enqueue(PRODUCT + "4")
        product = self.fetch.return_value

        def fetch(session, gid):
            self.assertEqual(self.worker.pool.checkedout(), 0)
            self.check_rows("running", "running")
            return product

        self.fetch.side_effect = fetch
        with self.assertLogs("src.vertex.sync_jobs", "INFO") as logs:
            claim, status = self.execute_one()
        record, = logs.records
        outcome = json.loads(record.getMessage())
        self.assertEqual(outcome["job_status"], "succeeded")
        self.assertIsNone(outcome["error_message"])
        self.fetch.assert_called_once_with(self.shopify, PRODUCT)
        self.assertEqual(status, "succeeded")
        self.assertEqual(claim.job_id, first)
        self.assertEqual(
            self.check_rows(status, status), (first, claim.attempt_id, None)
        )
        with Session(self.worker) as session:
            self.assertEqual(session.get(SyncJob, second).status, "pending")
        parent, child = self.airtable.patch.call_args_list
        parent_fields = parent.kwargs["json"]["records"][0]["fields"]
        self.assertEqual(parent_fields["Shopify Product ID"], PRODUCT)
        fields = child.kwargs["json"]["records"][0]["fields"]
        self.assertEqual(fields["Product"], ["recParent"])

    def check_invalid_variant(self, reason):
        job_id = self.enqueue()

        def fetch(session, gid):
            nonlocal successor
            successor = self.enqueue()
            return self.fetch.return_value

        successor = None
        self.fetch.side_effect = fetch
        with self.assertLogs("src.vertex.sync_jobs", "ERROR") as logs:
            claim, status = self.execute_one()
        self.airtable.patch.assert_not_called()
        self.assertEqual(status, "failed")
        self.assertEqual(claim.job_id, job_id)
        self.assertEqual(
            self.check_rows("failed", "failed"),
            (job_id, claim.attempt_id, reason),
        )
        event, = logs.records
        outcome = json.loads(event.getMessage())
        self.assertEqual(outcome["operation"], "shopify_read")
        self.assertEqual(outcome["error_message"], reason)
        self.assertFalse(outcome["retryable"])
        self.assertEqual(claim_sync_job(self.worker).job_id, successor)

    def test_null_price(self):
        self.fetch.return_value["variants"]["nodes"][0]["price"] = None
        self.check_invalid_variant(
            "Shopify variant 1 price must be a finite number."
        )

    def test_missing_price(self):
        del self.fetch.return_value["variants"]["nodes"][0]["price"]
        self.check_invalid_variant("Shopify variant 1 is missing price.")

    def test_nonnumeric_price_on_later_variant(self):
        nodes = self.fetch.return_value["variants"]["nodes"]
        nodes.append({**nodes[0], "id": "gid://shopify/ProductVariant/457",
                      "price": "private text"})
        self.check_invalid_variant(
            "Shopify variant 2 price must be a finite number."
        )

    def test_missing_variant_id(self):
        del self.fetch.return_value["variants"]["nodes"][0]["id"]
        self.check_invalid_variant("Shopify variant 1 is missing id.")

    def test_failed_fetch(self):
        self.enqueue()
        self.fetch.side_effect = requests.ReadTimeout()
        with self.assertLogs("src.vertex.sync_jobs", "ERROR") as logs:
            self.assertEqual(self.execute_one()[1], "retry_pending")
        record, = logs.records
        self.assertTrue(json.loads(record.getMessage())["retryable"])
        _, _, message = self.check_rows("retry_pending", "failed")
        self.assertEqual(message, "shopify_read: ReadTimeout")
        self.destination.assert_not_called()
        self.airtable.patch.assert_not_called()

    def test_failed_schema_read(self):
        self.enqueue()
        self.destination.side_effect = requests.ReadTimeout()
        self.assertEqual(self.execute_one()[1], "retry_pending")
        _, _, message = self.check_rows("retry_pending", "failed")
        self.assertEqual(message, "airtable_read: ReadTimeout")
        self.airtable.patch.assert_not_called()

    def test_missing_table_is_reported_and_saved_before_writes(self):
        job_id = self.enqueue()
        self.destination.side_effect = load_airtable_destination
        self.airtable.headers = {}
        self.airtable.get.return_value.json.return_value = {"tables": []}
        with (
            patch("scripts.sync_catalog.os") as config,
            self.assertLogs("src.vertex.sync_jobs", "ERROR") as logs,
        ):
            config.environ = {
                "AIRTABLE_TOKEN": "private", "AIRTABLE_BASE_ID": "base",
            }
            claim, status = self.execute_one()
        self.assertEqual(status, "failed")
        self.airtable.patch.assert_not_called()
        _, _, reason = self.check_rows("failed", "failed")
        self.assertIn("table Products is missing", reason)
        record, = logs.records
        self.assertEqual(json.loads(record.getMessage()), {
            "event": "sync_job_finalized", "job_id": job_id,
            "attempt_id": claim.attempt_id, "shopify_product_id": PRODUCT,
            "trigger_type": "manual", "operation": "airtable_read",
            "job_status": "failed", "attempt_status": "failed",
            "retryable": False, "error_message": reason,
        })

    def test_rejected_patch(self):
        self.enqueue()
        response = requests.Response()
        response.status_code = 422
        self.airtable.patch.side_effect = [response]
        self.assertEqual(self.execute_one()[1], "failed")
        self.assertEqual(self.check_rows("failed", "failed")[2],
                         "Airtable HTTP 422")

    def test_unknown_variant_write_after_saved_parent(self):
        self.enqueue()

        def save_parent(url, **kwargs):
            if url == "variants":
                raise requests.ReadTimeout()
            return self.saved(url, **kwargs)

        self.airtable.patch.side_effect = save_parent
        self.assertEqual(self.execute_one()[1], "recovery_pending")
        self.check_rows("recovery_pending", "outcome_unknown")
        self.assertEqual(self.airtable.patch.call_count, 2)

    def test_finalization_error_rolls_back_without_reclassifying(self):
        self.enqueue()
        with self.engine.begin() as conn:
            self.set_path(conn)
            conn.execute(text(
                "ALTER TABLE sync_attempts ADD CHECK (status = 'running')"
            ))
        with (
            patch("src.vertex.sync_worker.fail_sync_job") as fail,
            self.assertNoLogs("src.vertex.sync_jobs", "INFO"),
        ):
            with self.assertRaises(IntegrityError):
                self.execute_one()
            fail.assert_not_called()
        self.check_rows("running", "running")
        self.assertEqual(self.airtable.patch.call_count, 2)


def worker_process(schema, channel):
    """Run the CLI with a fresh engine and a controlled product PATCH."""
    engine = create_database_engine().execution_options(
        schema_translate_map={None: schema}
    )

    def fetch(session, gid):
        return {
            "id": gid, "title": "Wax", "handle": "wax", "vendor": "Shop",
            "productType": "Wax", "status": "ACTIVE", "tags": [],
            "updatedAt": "2026-12-14T00:00:00Z", "variants": {"nodes": []},
        }

    def write(url, *, json, timeout):
        channel.send(json["records"][0]["fields"]["Shopify Product ID"])
        if not channel.poll(60):
            raise AssertionError("Timed out awaiting simulated PATCH result")
        action = channel.recv()
        if action == "crash":
            os._exit(73)
        if action == "timeout":
            raise requests.ReadTimeout()
        if action != "save":
            raise AssertionError(action)
        response = Mock(status_code=200)
        response.json.return_value = {
            "createdRecords": ["recParent"], "updatedRecords": [],
            "records": [{"id": "recParent", **json["records"][0]}],
        }
        return response

    with (
        channel,
        patch.object(sys, "argv", ["run_worker.py", "--apply"]),
        patch.object(
            run_worker, "create_database_engine", return_value=engine
        ),
        patch("src.vertex.sync_worker.fetch_product", fetch),
        patch("src.vertex.sync_worker.load_airtable_destination",
              return_value=("products", "variants", {"ACTIVE"})),
        patch("requests.Session.request", side_effect=AssertionError),
        patch("requests.Session.patch", side_effect=write),
        patch("scripts.sync_catalog.sleep"),
    ):
        # Prime the independent connection before the parent starts a race.
        with engine.connect():
            pass
        channel.send("ready")
        if not channel.poll(60) or channel.recv() != "start":
            raise AssertionError("Worker start signal missing")
        code = run_worker.main()
        channel.send("done")
        raise SystemExit(code)


class WorkerProcessTests(PostgresQueueCase):
    def spawn_worker(self):
        context = get_context("spawn")
        parent, child = context.Pipe()
        process = context.Process(
            target=worker_process, args=(self.schema, child)
        )
        process.start()
        child.close()
        self.addCleanup(parent.close)
        self.addCleanup(self.stop_worker, process)
        return process, parent

    def stop_worker(self, process):
        if process.is_alive():
            process.terminate()
        process.join(10)
        process.close()

    def receive(self, worker):
        process, channel = worker
        self.assertTrue(channel.poll(30), f"Worker {process.pid} timed out")
        return channel.recv()

    def start_workers(self, count=1):
        workers = [self.spawn_worker() for _ in range(count)]
        for worker in workers:
            self.assertEqual(self.receive(worker), "ready")
        for _, channel in workers:
            channel.send("start")
        return workers

    def finish(self, worker, action=None, expected=0):
        process, channel = worker
        if action:
            channel.send(action)
            if action != "crash":
                self.assertEqual(self.receive(worker), "done")
        process.join(30)
        self.assertEqual(process.exitcode, expected)

    def rows(self):
        with Session(self.worker) as session:
            return session.execute(
                select(SyncJob.id, SyncJob.status, SyncAttempt.status)
                .outerjoin(SyncAttempt)
                .order_by(SyncJob.id)
            ).all()

    def test_competing_processes_claim_once(self):
        job = self.enqueue()
        workers = self.start_workers(2)
        results = [self.receive(worker) for worker in workers]
        self.assertCountEqual(results, [PRODUCT, "done"])
        self.finish(workers[results.index("done")])
        self.assertEqual(self.rows(), [(job, "running", "running")])
        self.finish(workers[results.index(PRODUCT)], "save")
        self.assertEqual(self.rows(), [(job, "succeeded", "succeeded")])

    def test_successor_waits_while_other_product_runs(self):
        first = self.enqueue()
        a, = self.start_workers()
        self.assertEqual(self.receive(a), PRODUCT)
        successor = self.enqueue()
        other = self.enqueue(PRODUCT + "4")
        b, = self.start_workers()
        self.assertEqual(self.receive(b), PRODUCT + "4")
        self.assertEqual(self.rows(), [
            (first, "running", "running"),
            (successor, "pending", None),
            (other, "running", "running"),
        ])
        self.finish(b, "save")
        self.finish(a, "save")
        c, = self.start_workers()
        self.assertEqual(self.receive(c), PRODUCT)
        self.finish(c, "save")
        self.assertEqual(self.rows(), [
            (job, "succeeded", "succeeded")
            for job in (first, successor, other)
        ])

    def check_blocked_successor(
        self, action, code, job_status, attempt_status
    ):
        first = self.enqueue()
        a, = self.start_workers()
        self.assertEqual(self.receive(a), PRODUCT)
        successor = self.enqueue()
        self.finish(a, action, code)
        b, = self.start_workers()
        self.assertEqual(self.receive(b), "done")
        self.finish(b)
        self.assertEqual(self.rows(), [
            (first, job_status, attempt_status),
            (successor, "pending", None),
        ])

    def test_crash_leaves_running_claim(self):
        self.check_blocked_successor("crash", 73, "running", "running")

    def test_unknown_patch_blocks_successor(self):
        self.check_blocked_successor(
            "timeout", 1, "recovery_pending", "outcome_unknown"
        )
