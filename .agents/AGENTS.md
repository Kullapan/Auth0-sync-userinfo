# Workspace Rules: Auth0 Incremental ETL & Self-Healing Sync

These rules govern the development of the Auth0 Incremental ETL project. Any subagent or primary agent working on this codebase must adhere to these rules.

## Core Architecture Overview

The system consists of 4 main Hops:
- **Hop 1 (Database Layer)**: Uses PostgreSQL to store LODS (source of truth), Mirror table (tracks sent users), and Actual Snapshot (reconciliation cache).
- **Hop 2 (Talend ETL Layer)**: Handled by mock Python scripts for chunking (15,000 - 20,000 records) and polling.
- **Hop 3 (Middle API Layer)**: Kotlin + Spring Boot API to buffer requests, cache token, interact with Auth0 Management API, and handle email notifications.
- **Hop 4 (Postman Collections)**: Used for running demo flows.

---

## Architecture Rules & Specifications

### 1. Database Schema
- **LODS Users (`mock_lods_users`)**: Contains source user records with columns `userid`, `email`, `mobileno`, `firstname`, `lastname`, plus metadata (`updated_at`, status, etc.).
- **Mirror Users (`stg_auth0_sent_mirror`)**: Keeps track of successfully synchronized records. Contains columns matching LODS + sync timestamps.
- **Actual Snapshot (`stg_auth0_actual_snapshot`)**: Raw dump of Auth0 export.
- **Error Logs (`stg_auth0_sync_error_logs`)**: Records individual row errors.

### 2. Daily Incremental Sync & Auto-Heal Flow
- Daily job pulls data from LODS and calculates the delta using SQL Diff against `stg_auth0_sent_mirror`.
- If delta size > 20,000, payload must be chunked into **15,000 - 20,000 records per chunk**.
- For each chunk:
  1. Call `POST /api/v1/users/sync-incremental` (delivers JSON array).
  2. Call Auth0 bulk import endpoint `POST /api/v2/jobs/users-imports` (with `upsert=true`).
  3. Poll `GET /api/v1/jobs/{job_id}/status` until finished (`completed` or `failed`).
  4. If partial failures exist:
     - Call `GET /api/v1/jobs/{job_id}/errors` to get failed rows.
     - Store errors in local `stg_auth0_sync_error_logs`.
  5. Upsert **only the successfully synced records** into `stg_auth0_sent_mirror`.
- After all chunks run, send a summary email via `POST /api/v1/notifications/email-summary`.

### 3. Refresh Mirror Mode Flow (Self-Healing)
- Reconciles drift between Auth0 (source of truth for active state) and the local Mirror table.
- Steps:
  1. Trigger export snapshot via `GET /api/v1/users/export-snapshot`.
  2. Poll status `GET /api/v1/jobs/{job_id}/status` until `completed`.
  3. **60-Second Link Renewal**: Request fresh link via `GET /api/v1/jobs/{job_id}/download-link` immediately before downloading.
  4. Stream data back to Talend, which dumps it into `stg_auth0_actual_snapshot`.
  5. Run SQL Diff between `stg_auth0_actual_snapshot` and `stg_auth0_sent_mirror`.
  6. Perform a **Targeted Update** (only updating the rows that are out of sync/drifted) into `stg_auth0_sent_mirror`.
  7. Send a notification email summary listing corrected drifts.
  8. Drifted records are marked for correction in the next daily sync.

### 4. API Implementation Rules
- Tech Stack: **Kotlin + Spring Boot**.
- Caching: Auth0 Management API Access Tokens must be cached in memory with expiration tracking to avoid repeated token calls.
- Offline Mode: Setting the environment variable `MOCK_AUTH0=true` must bypass real Auth0 calls and simulate job creation, polling progress, error distribution, and snapshot streaming.
- Real Auth0 SaaS Compatibility: Ensure Middle API request and response structures match real Auth0 Management API v2 endpoints (specifically `/api/v2/jobs/users-imports` and `/api/v2/jobs/users-exports`) to allow running in production with real Auth0 SaaS.
- Email Notification: Implement a mock email gateway that logs HTML summaries to the console and writes them to a local log file, with no SMTP required.
