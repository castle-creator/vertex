"""Run one eligible Vertex product job and exit."""

import argparse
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
    """Return zero for idle or successful execution, one for failure."""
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
    try:
        raise SystemExit(main())
    except (SQLAlchemyError, SyncAttemptError, ValueError) as error:
        raise SystemExit(
            f"Worker stopped ({type(error).__name__}). "
            "Check configuration and job history before rerunning."
        ) from None
