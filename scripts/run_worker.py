"""Process at most one pending product job from the PostgreSQL queue.

Requires --apply because claiming changes queue state and the worker
can write to Airtable. This command neither enqueues work nor polls.
"""

import argparse
import logging
import sys
from pathlib import Path

import requests
from dotenv import load_dotenv
from sqlalchemy.exc import SQLAlchemyError

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.check_database import create_database_engine
from src.vertex.sync_attempts import SyncAttemptError
from src.vertex.sync_worker import run_one_sync_job


def main():
    """Parse the command line and run one worker invocation.

    Require --apply before loading .env or opening the database. Pass
    a PostgreSQL engine and separate Shopify and Airtable sessions to
    run_one_sync_job(). Close both sessions and dispose of the engine
    even if execution raises an exception.

    Print the claim identifiers and job status after finalization,
    or report that no pending job was eligible.

    Returns:
        int: Exit code 0 for an idle run or a successful job. Code 1
            for a failed job or one awaiting retry or recovery.

    Raises:
        SystemExit: argparse displays help (0) or rejects invalid
            arguments, including a missing --apply (2).
        ValueError: Configuration or worker inputs are invalid.
        SQLAlchemyError: Database setup or a transaction failed.
        SyncAttemptError: The claim failed a finalization check.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply", action="store_true", required=True,
        help="Claim one pending job and allow Airtable writes.",
    )
    args = parser.parse_args()
    load_dotenv()
    engine = create_database_engine()
    try:
        with requests.Session() as shopify, requests.Session() as airtable:
            result = run_one_sync_job(
                engine, shopify, airtable, apply=args.apply
            )
    finally:
        engine.dispose()

    if result is None:
        print("No eligible pending job.")
        return 0
    claim, status = result
    print(
        f"Job {claim.job_id}, attempt {claim.attempt_id}, "
        f"{claim.shopify_product_id}: {status}"
    )
    return 0 if status == "succeeded" else 1


if __name__ == "__main__":
    logging.basicConfig(format="%(message)s")
    logging.getLogger("src.vertex.sync_jobs").setLevel(logging.INFO)
    try:
        raise SystemExit(main())
    except (SQLAlchemyError, SyncAttemptError, ValueError) as error:
        raise SystemExit(
            f"Worker stopped ({type(error).__name__}). "
            "Check configuration and job history before rerunning."
        ) from None
