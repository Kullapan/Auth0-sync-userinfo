#!/usr/bin/env python3
"""
chunking_payload.py
===================
Hop 2 — Talend ETL Layer mock: DailyIncrementalSync

Responsibilities
----------------
1. Load configuration from environment / .env file.
2. Connect to PostgreSQL and execute the daily-diff-query.sql to obtain the
   delta set of users (NEW, UPDATED, DELETED) that must be acted upon.
3. Split the delta into chunks of CHUNK_SIZE records (default 15,000).
4. For each chunk:
   a. Format records into the Auth0 bulk-import JSON schema.
   b. POST the chunk to the Middle API  POST /api/v1/users/sync-incremental.
   c. Capture the returned job_id and append it to run_state.json so that
      polling_wait_check.py can poll each job independently.
5. Print and log a post-send summary.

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
    CHUNK_SIZE           Records per chunk         (default: 15000)
    RUN_STATE_FILE       Path to state JSON file   (default: ./run_state.json)
    LAST_RUN_TIMESTAMP   ISO-8601 lower bound for incremental filter
                         (default: 1970-01-01T00:00:00+00:00 = full re-sync)
    MAX_RETRIES          HTTP retry attempts       (default: 3)
    RETRY_BACKOFF_SECS   Initial retry backoff (s) (default: 2)

Usage
-----
    python chunking_payload.py

Run this script first, then run polling_wait_check.py.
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
# Logging setup — include timestamps and level in every line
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
        "db_host":             _env("DB_HOST", "localhost"),
        "db_port":             int(_env("DB_PORT", "5432")),
        "db_name":             _env("DB_NAME", "auth0sync"),
        "db_user":             _env("DB_USER", "postgres"),
        "db_password":         _env("DB_PASSWORD", required=True),
        "api_base_url":        _env("API_BASE_URL", "http://localhost:8080").rstrip("/"),
        "chunk_size":          int(_env("CHUNK_SIZE", "15000")),
        "run_state_file":      _env("RUN_STATE_FILE", "./run_state.json"),
        "last_run_timestamp":  _env("LAST_RUN_TIMESTAMP", "1970-01-01T00:00:00+00:00"),
        "max_retries":         int(_env("MAX_RETRIES", "3")),
        "retry_backoff_secs":  float(_env("RETRY_BACKOFF_SECS", "2")),
        "connection_name":     _env("AUTH0_CONNECTION", "Username-Password-Authentication"),
    }


# ---------------------------------------------------------------------------
# SQL query
# ---------------------------------------------------------------------------

# Inline version of daily-diff-query.sql.  The :last_run_timestamp parameter
# is replaced with %(last_run_timestamp)s for psycopg2 named-parameter binding.
DAILY_DIFF_SQL = """
SELECT
    lods.userid,
    lods.email,
    lods.mobileno,
    lods.firstname,
    lods.lastname,
    lods.status,
    lods.updated_at,
    'NEW' AS change_type
FROM mock_lods_users AS lods
LEFT JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = lods.userid
WHERE mirror.userid IS NULL
  AND lods.status  != 'deleted'
  AND lods.updated_at >= %(last_run_timestamp)s

UNION ALL

SELECT
    lods.userid,
    lods.email,
    lods.mobileno,
    lods.firstname,
    lods.lastname,
    lods.status,
    lods.updated_at,
    'UPDATED' AS change_type
FROM mock_lods_users AS lods
INNER JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = lods.userid
WHERE lods.updated_at > mirror.updated_at
  AND lods.status     != 'deleted'
  AND lods.updated_at >= %(last_run_timestamp)s

UNION ALL

SELECT
    lods.userid,
    lods.email,
    lods.mobileno,
    lods.firstname,
    lods.lastname,
    lods.status,
    lods.updated_at,
    'DELETED' AS change_type
FROM mock_lods_users AS lods
INNER JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = lods.userid
WHERE lods.status     = 'deleted'
  AND lods.updated_at >= %(last_run_timestamp)s

ORDER BY
    CASE change_type
        WHEN 'DELETED' THEN 1
        WHEN 'NEW'     THEN 2
        WHEN 'UPDATED' THEN 3
    END,
    updated_at ASC
"""


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------

def connect_db(cfg: dict[str, Any]) -> psycopg2.extensions.connection:
    """Open and return a psycopg2 connection using the given config."""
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
    conn.autocommit = True
    return conn


def fetch_delta(conn: psycopg2.extensions.connection, cfg: dict[str, Any]) -> list[dict]:
    """
    Execute the daily diff SQL and return all delta rows as a list of dicts.

    Returns
    -------
    list[dict]  — each dict has keys: userid, email, mobileno, firstname,
                  lastname, status, updated_at, change_type
    """
    log.info("Executing daily-diff-query with last_run_timestamp=%s", cfg["last_run_timestamp"])
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(DAILY_DIFF_SQL, {"last_run_timestamp": cfg["last_run_timestamp"]})
        rows = [dict(r) for r in cur.fetchall()]
    log.info("Delta query returned %d rows total.", len(rows))
    return rows


# ---------------------------------------------------------------------------
# Payload formatting
# ---------------------------------------------------------------------------

def format_auth0_user(row: dict, connection_name: str) -> dict:
    """
    Transform a LODS delta row into the Auth0 bulk-import JSON schema.

    Auth0 bulk import format (per user):
    {
        "email":     "user@example.com",
        "blocked":   false,          # true for DELETED records
        "connection": "Username-Password-Authentication",
        "user_metadata": {
            "mobileno": "0812345678"
        },
        "app_metadata": {
            "userid":    "U001",
            "firstname": "John",
            "lastname":  "Doe",
            "change_type": "NEW"     # internal metadata for traceability
        }
    }
    """
    is_deleted = row.get("change_type") == "DELETED"
    return {
        "email":      row["email"],
        "blocked":    is_deleted,
        "connection": connection_name,
        "user_metadata": {
            "mobileno": row.get("mobileno") or "",
        },
        "app_metadata": {
            "userid":      row["userid"],
            "firstname":   row.get("firstname") or "",
            "lastname":    row.get("lastname") or "",
            "change_type": row.get("change_type", ""),
            "lods_status": row.get("status", ""),
        },
    }


def build_chunks(rows: list[dict], chunk_size: int, connection_name: str) -> list[list[dict]]:
    """
    Split delta rows into formatted Auth0 payload chunks.

    Parameters
    ----------
    rows            : raw delta rows from fetch_delta()
    chunk_size      : max records per chunk (15,000–20,000 recommended)
    connection_name : Auth0 connection name

    Returns
    -------
    list of chunks, where each chunk is a list of Auth0-formatted user dicts.
    """
    formatted = [format_auth0_user(r, connection_name) for r in rows]
    chunks = [formatted[i : i + chunk_size] for i in range(0, len(formatted), chunk_size)]
    log.info(
        "Delta split into %d chunk(s) of up to %d records each.",
        len(chunks), chunk_size,
    )
    return chunks


# ---------------------------------------------------------------------------
# HTTP helpers with retry
# ---------------------------------------------------------------------------

def post_chunk_with_retry(
    api_base_url: str,
    chunk: list[dict],
    chunk_index: int,
    max_retries: int,
    backoff: float,
) -> dict:
    """
    POST a single chunk to  POST /api/v1/users/sync-incremental  with retries.

    Parameters
    ----------
    api_base_url  : base URL of the Middle API (no trailing slash)
    chunk         : list of Auth0-formatted user dicts
    chunk_index   : 0-based index of this chunk (for logging)
    max_retries   : maximum number of HTTP attempts
    backoff       : initial backoff in seconds (doubles on each retry)

    Returns
    -------
    dict — the parsed JSON response body, expected to contain 'job_id'.

    Raises
    ------
    RuntimeError if all retry attempts are exhausted.
    """
    url = f"{api_base_url}/api/v1/users/sync-incremental"
    payload = {"users": chunk, "chunk_index": chunk_index, "chunk_size": len(chunk)}
    headers = {"Content-Type": "application/json", "Accept": "application/json"}

    for attempt in range(1, max_retries + 1):
        chunk_start = datetime.now(timezone.utc)
        log.info(
            "Chunk %d | Attempt %d/%d | Sending %d records to %s",
            chunk_index, attempt, max_retries, len(chunk), url,
        )
        try:
            resp = requests.post(url, json=payload, headers=headers, timeout=60)
            elapsed = (datetime.now(timezone.utc) - chunk_start).total_seconds()

            if resp.status_code in (200, 201, 202):
                body = resp.json()
                job_id = body.get("job_id", "UNKNOWN")
                log.info(
                    "Chunk %d | SUCCESS | HTTP %d | job_id=%s | %.2fs",
                    chunk_index, resp.status_code, job_id, elapsed,
                )
                return body

            # Non-2xx — log and potentially retry
            log.warning(
                "Chunk %d | Attempt %d | HTTP %d | Body: %s",
                chunk_index, attempt, resp.status_code, resp.text[:500],
            )

            if resp.status_code in (400, 422):
                # Bad request — retrying will not help
                raise RuntimeError(
                    f"Chunk {chunk_index}: non-retryable HTTP {resp.status_code}. "
                    f"Body: {resp.text[:300]}"
                )

        except requests.exceptions.ConnectionError as exc:
            log.warning("Chunk %d | Attempt %d | Connection error: %s", chunk_index, attempt, exc)
        except requests.exceptions.Timeout:
            log.warning("Chunk %d | Attempt %d | Request timed out.", chunk_index, attempt)
        except requests.exceptions.RequestException as exc:
            log.warning("Chunk %d | Attempt %d | Request error: %s", chunk_index, attempt, exc)

        if attempt < max_retries:
            sleep_time = backoff * (2 ** (attempt - 1))  # exponential backoff
            log.info("Chunk %d | Retrying in %.1f seconds...", chunk_index, sleep_time)
            time.sleep(sleep_time)

    raise RuntimeError(
        f"Chunk {chunk_index}: all {max_retries} retry attempts exhausted."
    )


# ---------------------------------------------------------------------------
# State file management
# ---------------------------------------------------------------------------

def load_run_state(state_file_path: str) -> dict:
    """Load existing run state JSON (or return an empty skeleton)."""
    path = Path(state_file_path)
    if path.exists():
        with path.open("r", encoding="utf-8") as fh:
            return json.load(fh)
    return {"run_id": None, "started_at": None, "chunks": []}


def save_run_state(state_file_path: str, state: dict) -> None:
    """Persist the run state JSON to disk."""
    path = Path(state_file_path)
    with path.open("w", encoding="utf-8") as fh:
        json.dump(state, fh, indent=2, default=str)
    log.debug("Run state written to %s", path.resolve())


# ---------------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------------

def run(cfg: dict[str, Any]) -> None:
    """
    Main entry point for the chunking script.

    Steps:
    1. Connect to PostgreSQL.
    2. Fetch the daily delta rows.
    3. Build Auth0-formatted chunks.
    4. POST each chunk to the Middle API.
    5. Write job_ids to run_state.json for polling_wait_check.py.
    """
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_start = datetime.now(timezone.utc)

    log.info("=" * 70)
    log.info("DailyIncrementalSync — chunking_payload.py  run_id=%s", run_id)
    log.info("=" * 70)

    # Initialize state file for this run
    state: dict[str, Any] = {
        "run_id": run_id,
        "started_at": run_start.isoformat(),
        "last_run_timestamp": cfg["last_run_timestamp"],
        "chunks": [],
    }
    save_run_state(cfg["run_state_file"], state)

    # Step 1 — Database connection
    conn = connect_db(cfg)

    # Step 2 — Fetch delta
    try:
        delta_rows = fetch_delta(conn, cfg)
    finally:
        conn.close()

    if not delta_rows:
        log.info("No delta rows found.  Nothing to sync.  Exiting.")
        state["total_delta_rows"] = 0
        state["total_chunks"] = 0
        state["finished_at"] = datetime.now(timezone.utc).isoformat()
        save_run_state(cfg["run_state_file"], state)
        return

    state["total_delta_rows"] = len(delta_rows)

    # Step 3 — Build chunks
    chunks = build_chunks(delta_rows, cfg["chunk_size"], cfg["connection_name"])
    state["total_chunks"] = len(chunks)
    save_run_state(cfg["run_state_file"], state)

    # Step 4 — POST each chunk
    success_count = 0
    failed_chunks: list[int] = []

    for idx, chunk in enumerate(chunks):
        chunk_meta: dict[str, Any] = {
            "chunk_index": idx,
            "chunk_size":  len(chunk),
            "sent_at":     datetime.now(timezone.utc).isoformat(),
            "job_id":      None,
            "status":      "pending",
        }

        try:
            response_body = post_chunk_with_retry(
                api_base_url=cfg["api_base_url"],
                chunk=chunk,
                chunk_index=idx,
                max_retries=cfg["max_retries"],
                backoff=cfg["retry_backoff_secs"],
            )
            job_id = response_body.get("job_id", f"UNKNOWN-chunk-{idx}")
            chunk_meta["job_id"] = job_id
            chunk_meta["status"] = "submitted"
            success_count += 1

        except RuntimeError as exc:
            log.error("Chunk %d FAILED permanently: %s", idx, exc)
            chunk_meta["status"] = "failed"
            chunk_meta["error"] = str(exc)
            failed_chunks.append(idx)

        finally:
            state["chunks"].append(chunk_meta)
            save_run_state(cfg["run_state_file"], state)

    # Step 5 — Final state
    run_elapsed = (datetime.now(timezone.utc) - run_start).total_seconds()
    state["finished_at"] = datetime.now(timezone.utc).isoformat()
    state["elapsed_seconds"] = round(run_elapsed, 2)
    state["chunks_submitted"] = success_count
    state["chunks_failed"] = len(failed_chunks)
    save_run_state(cfg["run_state_file"], state)

    # Summary
    log.info("=" * 70)
    log.info("CHUNKING SUMMARY")
    log.info("  run_id           : %s", run_id)
    log.info("  delta rows       : %d", len(delta_rows))
    log.info("  total chunks     : %d", len(chunks))
    log.info("  submitted        : %d", success_count)
    log.info("  failed chunks    : %d  %s", len(failed_chunks),
             str(failed_chunks) if failed_chunks else "")
    log.info("  elapsed          : %.2f s", run_elapsed)
    log.info("  state file       : %s", Path(cfg["run_state_file"]).resolve())
    log.info("=" * 70)

    if failed_chunks:
        log.warning(
            "%d chunk(s) failed to submit.  "
            "Review run_state.json and re-run or handle manually.",
            len(failed_chunks),
        )
        sys.exit(1)

    log.info("All chunks submitted successfully.  Run polling_wait_check.py next.")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    config = load_config()

    # Log non-sensitive config for diagnostics
    log.info("Runtime config:")
    log.info("  DB_HOST         = %s", config["db_host"])
    log.info("  DB_PORT         = %s", config["db_port"])
    log.info("  DB_NAME         = %s", config["db_name"])
    log.info("  DB_USER         = %s", config["db_user"])
    log.info("  API_BASE_URL    = %s", config["api_base_url"])
    log.info("  CHUNK_SIZE      = %s", config["chunk_size"])
    log.info("  LAST_RUN_TS     = %s", config["last_run_timestamp"])
    log.info("  RUN_STATE_FILE  = %s", config["run_state_file"])
    log.info("  MAX_RETRIES     = %s", config["max_retries"])

    run(config)
