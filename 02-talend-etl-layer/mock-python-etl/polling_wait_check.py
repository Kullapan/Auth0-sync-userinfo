#!/usr/bin/env python3
"""
polling_wait_check.py
=====================
Hop 2 — Talend ETL Layer mock: DailyIncrementalSync — polling & mirror upsert

Responsibilities
----------------
1. Load configuration from environment / .env file.
2. Read run_state.json (written by chunking_payload.py) to get the list of
   submitted chunk job_ids.
3. For each job_id:
   a. Poll  GET /api/v1/jobs/{job_id}/status  every POLL_INTERVAL_SECS seconds.
   b. Continue until status is 'completed' or 'failed', or until
      POLL_TIMEOUT_SECS is exceeded.
   c. If the job completed with partial errors:
      - Call  GET /api/v1/jobs/{job_id}/errors  to retrieve failed rows.
      - Insert each failed row into stg_auth0_sync_error_logs.
   d. Collect the list of successfully synced user IDs.
   e. Upsert those users into stg_auth0_sent_mirror via INSERT ... ON CONFLICT.
4. After all job_ids are processed, POST a summary to
   POST /api/v1/notifications/email-summary.
5. Print a full run summary (total synced, total errors, per-job durations).

Dependencies
------------
    pip install requests psycopg2-binary python-dotenv

Environment Variables (.env)
-----------------------------
    DB_HOST              PostgreSQL host           (default: localhost)
    DB_PORT              PostgreSQL port           (default: 5432)
    DB_NAME              Database name             (default: auth0sync)
    DB_USER              Database user             (default: postgres)
    DB_PASSWORD          Database password         (required)
    API_BASE_URL         Middle API base URL       (default: http://localhost:8080)
    POLL_INTERVAL_SECS   Seconds between polls     (default: 5)
    POLL_TIMEOUT_SECS    Max poll duration (s)     (default: 600)
    RUN_STATE_FILE       Path to state JSON file   (default: ./run_state.json)
    MAX_RETRIES          HTTP retry attempts       (default: 3)
    RETRY_BACKOFF_SECS   Initial retry backoff (s) (default: 2)

Usage
-----
    python polling_wait_check.py

Must be run AFTER chunking_payload.py has created run_state.json.
"""

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg2
import psycopg2.extras
import requests
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Load environment variables from .env (if present)
# ---------------------------------------------------------------------------
load_dotenv()


# ---------------------------------------------------------------------------
# Configuration helpers
# ---------------------------------------------------------------------------

def _env(key: str, default: str | None = None, required: bool = False) -> str:
    """Read an environment variable, optionally raising if missing."""
    value = os.getenv(key, default)
    if required and not value:
        log.error("Required environment variable '%s' is not set.", key)
        sys.exit(1)
    return value  # type: ignore[return-value]


def load_config() -> dict[str, Any]:
    """Build and return the runtime configuration dictionary."""
    return {
        "db_host":            _env("DB_HOST", "localhost"),
        "db_port":            int(_env("DB_PORT", "5432")),
        "db_name":            _env("DB_NAME", "auth0sync"),
        "db_user":            _env("DB_USER", "postgres"),
        "db_password":        _env("DB_PASSWORD", required=True),
        "api_base_url":       _env("API_BASE_URL", "http://localhost:8080").rstrip("/"),
        "poll_interval_secs": float(_env("POLL_INTERVAL_SECS", "5")),
        "poll_timeout_secs":  float(_env("POLL_TIMEOUT_SECS", "600")),
        "run_state_file":     _env("RUN_STATE_FILE", "./run_state.json"),
        "max_retries":        int(_env("MAX_RETRIES", "3")),
        "retry_backoff_secs": float(_env("RETRY_BACKOFF_SECS", "2")),
    }


# ---------------------------------------------------------------------------
# State file helpers
# ---------------------------------------------------------------------------

def load_run_state(state_file_path: str) -> dict:
    """
    Load the run_state.json file written by chunking_payload.py.

    Raises
    ------
    SystemExit if the file does not exist (chunking must be run first).
    """
    path = Path(state_file_path)
    if not path.exists():
        log.error(
            "Run state file not found at '%s'.  "
            "Run chunking_payload.py before polling_wait_check.py.",
            path.resolve(),
        )
        sys.exit(1)
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def save_run_state(state_file_path: str, state: dict) -> None:
    """Persist updated run state JSON to disk."""
    path = Path(state_file_path)
    with path.open("w", encoding="utf-8") as fh:
        json.dump(state, fh, indent=2, default=str)


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------

def connect_db(cfg: dict[str, Any]) -> psycopg2.extensions.connection:
    """Open and return a psycopg2 connection."""
    log.info(
        "Connecting to PostgreSQL at %s:%s db=%s user=%s",
        cfg["db_host"], cfg["db_port"], cfg["db_name"], cfg["db_user"],
    )
    conn = psycopg2.connect(
        host=cfg["db_host"],
        port=cfg["db_port"],
        dbname=cfg["db_name"],
        user=cfg["db_user"],
        password=cfg["db_password"],
    )
    conn.autocommit = False
    return conn


def insert_error_rows(
    conn: psycopg2.extensions.connection,
    job_id: str,
    error_rows: list[dict],
    run_id: str,
) -> int:
    """
    Persist failed-row error records into stg_auth0_sync_error_logs.

    Parameters
    ----------
    conn       : active psycopg2 connection (autocommit=False)
    job_id     : the Auth0 / Middle API job identifier
    error_rows : list of error dicts from  GET /jobs/{job_id}/errors
    run_id     : the run identifier from run_state.json (for traceability)

    Returns
    -------
    int — number of rows inserted.
    """
    if not error_rows:
        return 0

    insert_sql = """
        INSERT INTO stg_auth0_sync_error_logs (
            job_id,
            run_id,
            userid,
            email,
            error_code,
            error_message,
            raw_payload,
            logged_at
        )
        VALUES (
            %(job_id)s,
            %(run_id)s,
            %(userid)s,
            %(email)s,
            %(error_code)s,
            %(error_message)s,
            %(raw_payload)s,
            NOW() AT TIME ZONE 'UTC'
        )
        ON CONFLICT (job_id, userid) DO UPDATE
            SET error_code    = EXCLUDED.error_code,
                error_message = EXCLUDED.error_message,
                logged_at     = EXCLUDED.logged_at
    """

    records = []
    for row in error_rows:
        records.append({
            "job_id":        job_id,
            "run_id":        run_id,
            "userid":        row.get("userid") or row.get("user_id") or "",
            "email":         row.get("email", ""),
            "error_code":    str(row.get("code") or row.get("error_code") or "UNKNOWN"),
            "error_message": str(row.get("message") or row.get("error_message") or ""),
            "raw_payload":   json.dumps(row),
        })

    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, insert_sql, records, page_size=500)
    conn.commit()
    log.info("Inserted %d error row(s) into stg_auth0_sync_error_logs.", len(records))
    return len(records)


def upsert_mirror_rows(
    conn: psycopg2.extensions.connection,
    synced_users: list[dict],
) -> int:
    """
    Upsert successfully synced users into stg_auth0_sent_mirror.

    Uses INSERT ... ON CONFLICT (userid) DO UPDATE to safely handle re-runs.
    The synced_users list comes from the chunk payload filtered to exclude
    error rows (i.e., only users whose records were successfully imported).

    Parameters
    ----------
    conn         : active psycopg2 connection (autocommit=False)
    synced_users : list of user dicts with keys matching mirror table columns

    Returns
    -------
    int — number of rows upserted.
    """
    if not synced_users:
        return 0

    upsert_sql = """
        INSERT INTO stg_auth0_sent_mirror (
            userid,
            email,
            mobileno,
            firstname,
            lastname,
            status,
            updated_at,
            synced_at
        )
        VALUES (
            %(userid)s,
            %(email)s,
            %(mobileno)s,
            %(firstname)s,
            %(lastname)s,
            %(status)s,
            %(updated_at)s,
            NOW() AT TIME ZONE 'UTC'
        )
        ON CONFLICT (userid) DO UPDATE
            SET email      = EXCLUDED.email,
                mobileno   = EXCLUDED.mobileno,
                firstname  = EXCLUDED.firstname,
                lastname   = EXCLUDED.lastname,
                status     = EXCLUDED.status,
                updated_at = EXCLUDED.updated_at,
                synced_at  = EXCLUDED.synced_at
    """

    records = []
    for user in synced_users:
        # Normalize: the user dict may come from either the original chunk
        # payload (Auth0 format) or a simplified success list from the API.
        app_meta  = user.get("app_metadata", {})
        user_meta = user.get("user_metadata", {})
        records.append({
            "userid":    app_meta.get("userid")    or user.get("userid", ""),
            "email":     user.get("email", ""),
            "mobileno":  user_meta.get("mobileno") or user.get("mobileno", ""),
            "firstname": app_meta.get("firstname") or user.get("firstname", ""),
            "lastname":  app_meta.get("lastname")  or user.get("lastname", ""),
            "status":    app_meta.get("lods_status") or user.get("status", "active"),
            "updated_at": user.get("updated_at") or datetime.now(timezone.utc).isoformat(),
        })

    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, upsert_sql, records, page_size=500)
    conn.commit()
    log.info("Upserted %d row(s) into stg_auth0_sent_mirror.", len(records))
    return len(records)


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def http_get_with_retry(
    url: str,
    label: str,
    max_retries: int,
    backoff: float,
) -> dict:
    """
    Perform a GET request with exponential-backoff retries.

    Parameters
    ----------
    url         : full URL to GET
    label       : human-readable label for log messages
    max_retries : maximum number of attempts
    backoff     : initial sleep duration in seconds (doubles each retry)

    Returns
    -------
    dict — parsed JSON response body.

    Raises
    ------
    RuntimeError if all attempts are exhausted.
    """
    headers = {"Accept": "application/json"}
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.get(url, headers=headers, timeout=30)
            if resp.status_code == 200:
                return resp.json()
            log.warning(
                "%s | GET %s | Attempt %d | HTTP %d | %s",
                label, url, attempt, resp.status_code, resp.text[:300],
            )
        except requests.exceptions.RequestException as exc:
            log.warning("%s | GET attempt %d failed: %s", label, attempt, exc)

        if attempt < max_retries:
            sleep = backoff * (2 ** (attempt - 1))
            log.info("%s | Retrying in %.1f s...", label, sleep)
            time.sleep(sleep)

    raise RuntimeError(f"{label}: all {max_retries} GET attempts to {url} exhausted.")


def post_with_retry(
    url: str,
    payload: dict,
    label: str,
    max_retries: int,
    backoff: float,
) -> dict:
    """
    Perform a POST request with exponential-backoff retries.

    Returns
    -------
    dict — parsed JSON response body (or empty dict on non-JSON response).
    """
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.post(url, json=payload, headers=headers, timeout=30)
            if resp.status_code in (200, 201, 202):
                try:
                    return resp.json()
                except ValueError:
                    return {}
            log.warning(
                "%s | POST attempt %d | HTTP %d | %s",
                label, attempt, resp.status_code, resp.text[:300],
            )
        except requests.exceptions.RequestException as exc:
            log.warning("%s | POST attempt %d failed: %s", label, attempt, exc)

        if attempt < max_retries:
            sleep = backoff * (2 ** (attempt - 1))
            log.info("%s | Retrying in %.1f s...", label, sleep)
            time.sleep(sleep)

    raise RuntimeError(f"{label}: all {max_retries} POST attempts to {url} exhausted.")


# ---------------------------------------------------------------------------
# Job polling logic
# ---------------------------------------------------------------------------

def poll_job_until_done(
    job_id: str,
    api_base_url: str,
    poll_interval: float,
    poll_timeout: float,
    max_retries: int,
    backoff: float,
) -> dict:
    """
    Poll  GET /api/v1/jobs/{job_id}/status  until 'completed' or 'failed'.

    Parameters
    ----------
    job_id        : the job identifier returned by sync-incremental
    api_base_url  : Middle API base URL
    poll_interval : seconds between status checks
    poll_timeout  : maximum total seconds to wait
    max_retries   : retry attempts per individual HTTP request
    backoff       : initial backoff for retries

    Returns
    -------
    dict — the final status response body.

    Raises
    ------
    TimeoutError if the job does not finish within poll_timeout seconds.
    """
    url = f"{api_base_url}/api/v1/jobs/{job_id}/status"
    label = f"job={job_id}"
    deadline = time.monotonic() + poll_timeout
    poll_count = 0

    log.info("%s | Starting polling (interval=%.0fs, timeout=%.0fs)", label, poll_interval, poll_timeout)

    while time.monotonic() < deadline:
        poll_count += 1
        status_body = http_get_with_retry(url, label, max_retries, backoff)
        status = status_body.get("status", "unknown").lower()
        progress = status_body.get("progress_percent", "?")

        log.info(
            "%s | Poll #%d | status=%s | progress=%s%%",
            label, poll_count, status, progress,
        )

        if status in ("completed", "failed"):
            return status_body

        time.sleep(poll_interval)

    raise TimeoutError(
        f"Job {job_id} did not complete within {poll_timeout:.0f} seconds "
        f"({poll_count} polls)."
    )


def fetch_job_errors(
    job_id: str,
    api_base_url: str,
    max_retries: int,
    backoff: float,
) -> list[dict]:
    """
    Retrieve error rows for a completed job from
    GET /api/v1/jobs/{job_id}/errors.

    Returns
    -------
    list[dict] — list of error records (empty if no errors).
    """
    url = f"{api_base_url}/api/v1/jobs/{job_id}/errors"
    label = f"job={job_id} errors"
    body = http_get_with_retry(url, label, max_retries, backoff)
    errors = body.get("errors") or body.get("failed_rows") or []
    log.info("job=%s | %d error row(s) returned.", job_id, len(errors))
    return errors


# ---------------------------------------------------------------------------
# Email summary notification
# ---------------------------------------------------------------------------

def send_email_summary(
    api_base_url: str,
    run_id: str,
    total_jobs: int,
    total_synced: int,
    total_errors: int,
    failed_jobs: list[str],
    timed_out_jobs: list[str],
    elapsed_seconds: float,
    max_retries: int,
    backoff: float,
) -> None:
    """
    POST a summary payload to  POST /api/v1/notifications/email-summary.

    The Middle API is responsible for generating the HTML email body and
    writing it to its local email log file.  This script only constructs
    the structured data payload; formatting is the API's concern.
    """
    url = f"{api_base_url}/api/v1/notifications/email-summary"
    payload = {
        "run_id":          run_id,
        "run_type":        "DailyIncrementalSync",
        "completed_at":    datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": round(elapsed_seconds, 2),
        "total_jobs":      total_jobs,
        "total_synced":    total_synced,
        "total_errors":    total_errors,
        "failed_jobs":     failed_jobs,
        "timed_out_jobs":  timed_out_jobs,
        "status":          "success" if not (failed_jobs or timed_out_jobs) else "partial_failure",
    }
    label = "email-summary"
    try:
        post_with_retry(url, payload, label, max_retries, backoff)
        log.info("Email summary notification sent to Middle API.")
    except RuntimeError as exc:
        log.warning("Failed to send email summary: %s", exc)


# ---------------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------------

def run(cfg: dict[str, Any]) -> None:
    """
    Main entry point for the polling and mirror-upsert script.

    Reads run_state.json, iterates all submitted job_ids, polls each to
    completion, captures errors, upserts the mirror, and sends a final
    email summary.
    """
    poll_start = datetime.now(timezone.utc)

    log.info("=" * 70)
    log.info("DailyIncrementalSync — polling_wait_check.py")
    log.info("=" * 70)

    # Load state produced by chunking_payload.py
    state = load_run_state(cfg["run_state_file"])
    run_id = state.get("run_id", "UNKNOWN")
    chunks: list[dict] = state.get("chunks", [])

    log.info("run_id=%s | %d chunk job(s) to poll.", run_id, len(chunks))

    # Filter to only submitted chunks (skip ones that already failed at send)
    submitted_chunks = [c for c in chunks if c.get("status") == "submitted" and c.get("job_id")]

    if not submitted_chunks:
        log.warning("No submitted chunks found in run_state.json.  Nothing to poll.")
        return

    # Open DB connection (used for error log inserts and mirror upserts)
    conn = connect_db(cfg)

    # Tracking across all jobs
    total_synced  = 0
    total_errors  = 0
    failed_jobs:   list[str] = []
    timed_out_jobs: list[str] = []

    for chunk_meta in submitted_chunks:
        job_id      = chunk_meta["job_id"]
        chunk_index = chunk_meta.get("chunk_index", "?")
        chunk_size  = chunk_meta.get("chunk_size", 0)

        log.info("-" * 60)
        log.info("Processing chunk_index=%s | job_id=%s | chunk_size=%d",
                 chunk_index, job_id, chunk_size)

        job_start = datetime.now(timezone.utc)

        # ----------------------------------------------------------------
        # Poll until done
        # ----------------------------------------------------------------
        try:
            final_status = poll_job_until_done(
                job_id=job_id,
                api_base_url=cfg["api_base_url"],
                poll_interval=cfg["poll_interval_secs"],
                poll_timeout=cfg["poll_timeout_secs"],
                max_retries=cfg["max_retries"],
                backoff=cfg["retry_backoff_secs"],
            )
        except TimeoutError as exc:
            log.error("job=%s | TIMED OUT: %s", job_id, exc)
            timed_out_jobs.append(job_id)
            chunk_meta["poll_status"] = "timeout"
            save_run_state(cfg["run_state_file"], state)
            continue

        job_status = final_status.get("status", "unknown").lower()
        job_elapsed = (datetime.now(timezone.utc) - job_start).total_seconds()
        chunk_meta["poll_status"]       = job_status
        chunk_meta["poll_elapsed_secs"] = round(job_elapsed, 2)

        log.info("job=%s | Final status: %s | Duration: %.2fs", job_id, job_status, job_elapsed)

        if job_status == "failed":
            log.error("job=%s | Job reported a hard failure.  Skipping mirror upsert.", job_id)
            failed_jobs.append(job_id)
            save_run_state(cfg["run_state_file"], state)
            continue

        # ----------------------------------------------------------------
        # Capture error rows (partial failures within a 'completed' job)
        # ----------------------------------------------------------------
        error_count = 0
        error_row_ids: set[str] = set()

        has_errors = final_status.get("has_errors", False) or final_status.get("error_count", 0) > 0

        if has_errors:
            log.info("job=%s | Partial errors detected — fetching error details.", job_id)
            try:
                error_rows = fetch_job_errors(
                    job_id=job_id,
                    api_base_url=cfg["api_base_url"],
                    max_retries=cfg["max_retries"],
                    backoff=cfg["retry_backoff_secs"],
                )
                error_count = insert_error_rows(conn, job_id, error_rows, run_id)
                # Collect userids that failed so we exclude them from the mirror upsert
                for er in error_rows:
                    uid = er.get("userid") or er.get("user_id") or ""
                    if uid:
                        error_row_ids.add(uid)
            except RuntimeError as exc:
                log.error("job=%s | Could not retrieve error rows: %s", job_id, exc)

        total_errors += error_count
        chunk_meta["error_count"] = error_count

        # ----------------------------------------------------------------
        # Upsert successfully synced rows into stg_auth0_sent_mirror
        #
        # The 'successful_users' list comes from the job status response
        # if the API provides it.  If not, we reconstruct from chunk
        # metadata minus the known error userids.
        # ----------------------------------------------------------------
        successful_users: list[dict] = final_status.get("successful_users", [])

        if not successful_users:
            # Fallback: reconstruct from the chunk payload stored in state.
            # The chunk payload itself is not stored in run_state.json to
            # keep the file small, so we log a warning and skip the upsert
            # unless the API provided the success list.
            log.warning(
                "job=%s | No 'successful_users' in status response.  "
                "Mirror upsert will be skipped for this chunk.  "
                "Ensure the Middle API returns successful_users in the "
                "status body, or re-run with a mechanism to replay chunk payloads.",
                job_id,
            )
        else:
            # Filter out error rows
            to_upsert = [
                u for u in successful_users
                if (u.get("app_metadata", {}).get("userid") or u.get("userid", ""))
                   not in error_row_ids
            ]
            synced_count = upsert_mirror_rows(conn, to_upsert)
            total_synced += synced_count
            chunk_meta["mirror_upserted"] = synced_count

        save_run_state(cfg["run_state_file"], state)

    # Close DB
    conn.close()

    # ----------------------------------------------------------------
    # Send email summary
    # ----------------------------------------------------------------
    total_elapsed = (datetime.now(timezone.utc) - poll_start).total_seconds()
    state["poll_finished_at"]    = datetime.now(timezone.utc).isoformat()
    state["poll_elapsed_seconds"] = round(total_elapsed, 2)
    state["total_synced"]        = total_synced
    state["total_errors"]        = total_errors
    save_run_state(cfg["run_state_file"], state)

    send_email_summary(
        api_base_url=cfg["api_base_url"],
        run_id=run_id,
        total_jobs=len(submitted_chunks),
        total_synced=total_synced,
        total_errors=total_errors,
        failed_jobs=failed_jobs,
        timed_out_jobs=timed_out_jobs,
        elapsed_seconds=total_elapsed,
        max_retries=cfg["max_retries"],
        backoff=cfg["retry_backoff_secs"],
    )

    # ----------------------------------------------------------------
    # Final summary to console
    # ----------------------------------------------------------------
    log.info("=" * 70)
    log.info("POLLING SUMMARY")
    log.info("  run_id            : %s", run_id)
    log.info("  jobs polled       : %d", len(submitted_chunks))
    log.info("  jobs completed OK : %d",
             len(submitted_chunks) - len(failed_jobs) - len(timed_out_jobs))
    log.info("  jobs failed       : %d  %s", len(failed_jobs),
             str(failed_jobs) if failed_jobs else "")
    log.info("  jobs timed out    : %d  %s", len(timed_out_jobs),
             str(timed_out_jobs) if timed_out_jobs else "")
    log.info("  mirror upserted   : %d rows", total_synced)
    log.info("  error rows logged : %d rows", total_errors)
    log.info("  total elapsed     : %.2f s", total_elapsed)
    log.info("=" * 70)

    if failed_jobs or timed_out_jobs:
        log.warning(
            "Run completed with issues.  "
            "Review stg_auth0_sync_error_logs and run_state.json."
        )
        sys.exit(1)

    log.info("Run completed successfully.")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    config = load_config()

    log.info("Runtime config:")
    log.info("  DB_HOST            = %s", config["db_host"])
    log.info("  DB_PORT            = %s", config["db_port"])
    log.info("  DB_NAME            = %s", config["db_name"])
    log.info("  DB_USER            = %s", config["db_user"])
    log.info("  API_BASE_URL       = %s", config["api_base_url"])
    log.info("  POLL_INTERVAL_SECS = %s", config["poll_interval_secs"])
    log.info("  POLL_TIMEOUT_SECS  = %s", config["poll_timeout_secs"])
    log.info("  RUN_STATE_FILE     = %s", config["run_state_file"])
    log.info("  MAX_RETRIES        = %s", config["max_retries"])

    run(config)
