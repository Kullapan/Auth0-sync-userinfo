# Auth0 Incremental ETL & Self-Healing Sync – Demo

> **A complete 4-hop E2E architecture** demonstrating high-performance, rate-limit-safe user synchronization from a local LODS (Local Operational Data Store) to an Auth0 tenant, with built-in drift reconciliation and HTML email notifications.

---

## Architecture Overview

```
+------------------+      +--------------------+      +--------------------+      +-----------------+
|      Hop 1       |      |       Hop 2        |      |       Hop 3        |      |     Hop 4       |
|  Database Layer  | ───► |  Talend ETL Layer  | ───► |  Middle API Layer  | ───► | Test & Validate |
| (PostgreSQL RDS) |      |   (Python Mocks)   |      | (Kotlin+SpringBoot)|      |  (Postman)      |
+------------------+      +--------------------+      +--------------------+      +-----------------+
```

| Hop | Technology | Purpose |
|-----|-----------|---------|
| 1 | PostgreSQL 15 | LODS source, Mirror tracking, Error logs, Snapshot cache |
| 2 | Talend Studio (Python mock) | Delta computation, chunking (15k–20k), polling, error storage |
| 3 | Kotlin + Spring Boot | Auth0 API gateway, token caching, mock mode, email notifications |
| 4 | Postman Collections | E2E flow orchestration and API validation |

---

## Documentation

| Document | Description |
|---|---|
| [Talend ETL Build Guideline](docs/guidelines/talend-etl-build-guideline.md) | **Primary reference** — Talend Studio job construction, MD5 diff strategy, two-DB architecture, all SQL and Java snippets |
| [Row-by-Row Sync Guideline](docs/guidelines/auth0-update-by-row-guideline.md) | Architectural and design guidelines for synchronous row-by-row user updates |
| [Architecture Overview](docs/architecture-overview.md) | 4-hop system architecture and data flow summary |
| [Daily Sync Sequence Diagram](docs/sequence-diagrams/01-daily-sync-auto-heal.mmd) | Step-by-step sequence for Flow 01 |
| [Refresh Mirror Sequence Diagram](docs/sequence-diagrams/02-refresh-mirror.mmd) | Step-by-step sequence for Flow 02 |
| [Row-by-Row Sync Sequence Diagram](docs/sequence-diagrams/03-row-by-row-sync.mmd) | Step-by-step sequence for transactional row-by-row updates |

---

## Quick Start

### Prerequisites

| Tool | Version | Notes |
|------|---------|-------|
| Docker Desktop | ≥ 4.x | Required |
| Docker Compose | ≥ 2.x | Bundled with Docker Desktop |
| Python | ≥ 3.10 | For running ETL scripts (Hop 2) |
| Postman | Any | For running test collections (Hop 4) |

### 1 – Start All Services

```bash
docker-compose up -d
```

This will:
1. Start PostgreSQL 15 and auto-run all init SQL scripts (schema + 25,000 seed users)
2. Build and start the Kotlin Spring Boot API in **Mock Mode** (`MOCK_AUTH0=true`)

Verify services are up:
```bash
docker-compose ps
docker-compose logs -f api
```

### 2 – Verify Database Initialization

Connect to PostgreSQL and verify the data:
```bash
docker exec -it auth0sync_postgres psql -U auth0sync -d auth0sync_demo
```

```sql
-- Verify tables exist
\dt

-- Check seed data
SELECT COUNT(*) FROM mock_lods_users;
-- Expected: 25000

-- Check status distribution
SELECT status, COUNT(*) FROM mock_lods_users GROUP BY status;
-- Expected: ~22500 active, ~2000 inactive, ~500 deleted
```

### 3 – Run Daily Sync (Hop 2 Python Scripts)

Install Python dependencies:
```bash
cd 02-talend-etl-layer/mock-python-etl
pip install -r requirements.txt  # or: pip install requests psycopg2-binary python-dotenv
```

Create a `.env` file:
```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=auth0sync_demo
DB_USER=auth0sync
DB_PASSWORD=auth0sync_secret
API_BASE_URL=http://localhost:8080
CHUNK_SIZE=15000
```

Run the sync:
```bash
# Step 1: Compute diff & send chunks to Middle API
python chunking_payload.py

# Step 2: Poll job status & store results
python polling_wait_check.py
```

### 4 – Run Postman Collections (Hop 4)

Import both collections from `04-postman-collections/`:
- `Auth0_Incremental_ETL.postman_collection.json` — Full E2E daily sync + refresh mirror flows
- `Auth0_Mock_Responses.postman_collection.json` — Individual endpoint inspection with automated tests

Set the Postman environment variable:
- `baseUrl` → `http://localhost:8080`

Run in order:
1. **Flow 1** – Daily Sync & Auto-Heal
2. **Flow 2** – Refresh Mirror (Self-Healing)

---

## Sync Flows

### Flow 1: Daily Incremental Sync & Auto-Heal

Runs on a daily schedule to compute changes in LODS since the last sync and upload them in chunks to Auth0.

```
LODS ──► SQL Diff ──► Chunk (15k-20k) ──► POST /sync-incremental
                                               │
                           ┌───────────────────┘
                           ▼
                     GET /jobs/{id}/status  (poll until done)
                           │
                     GET /jobs/{id}/errors  (if partial failures)
                           │
                     INSERT stg_auth0_sync_error_logs
                           │
                     UPSERT stg_auth0_sent_mirror  (success only)
                           │
                     POST /notifications/email-summary
```

### Flow 2: Refresh Mirror Mode (Self-Healing)

Runs periodically to reconcile any state discrepancies (drift) between Auth0 and the local Mirror table.

```
GET /users/export-snapshot
        │
GET /jobs/{id}/status  (poll until completed)
        │
GET /jobs/{id}/download-link  ← 60-second TTL renewal
        │
Stream ──► stg_auth0_actual_snapshot
        │
SQL Diff (snapshot vs mirror) ──► Targeted UPDATE stg_auth0_sent_mirror
        │
POST /notifications/email-summary  (drift report)
```

---

## Project Structure

```
auth0-incremental-etl-demo/
│
├── docs/                               # Hop 0: Design & Tracking
│   ├── architecture-overview.md
│   ├── plan.md
│   ├── task.md
│   ├── guidelines/
│   │   ├── talend-etl-build-guideline.md
│   │   └── auth0-update-by-row-guideline.md
│   └── sequence-diagrams/
│       ├── 01-daily-sync-auto-heal.mmd
│       ├── 02-refresh-mirror.mmd
│       └── 03-row-by-row-sync.mmd
│
├── 01-database-layer/                  # Hop 1: PostgreSQL
│   ├── init-scripts/
│   │   ├── 01-create-lods-mock.sql
│   │   ├── 02-create-mirror-tables.sql
│   │   └── 03-create-error-logs.sql
│   └── mock-data/
│       └── seed-users.sql
│
├── 02-talend-etl-layer/                # Hop 2: Python ETL Mocks
│   ├── sql-diff-scripts/
│   │   ├── daily-diff-query.sql
│   │   └── reconcile-diff-query.sql
│   ├── job-exports/
│   │   └── README.md
│   └── mock-python-etl/
│       ├── chunking_payload.py
│       └── polling_wait_check.py
│
├── 03-middle-api-layer/                # Hop 3: Kotlin + Spring Boot
│   ├── build.gradle.kts
│   ├── settings.gradle.kts
│   ├── Dockerfile
│   └── src/main/
│       ├── resources/application.yml
│       └── kotlin/com/example/auth0sync/
│           ├── Auth0SyncApplication.kt
│           ├── controller/
│           │   ├── SyncController.kt
│           │   ├── ExportController.kt
│           │   └── NotificationController.kt
│           └── service/
│               ├── Auth0Service.kt
│               └── EmailGatewayService.kt
│
├── 04-postman-collections/             # Hop 4: API Testing
│   ├── Auth0_Incremental_ETL.postman_collection.json
│   └── Auth0_Mock_Responses.postman_collection.json
│
├── docker-compose.yml
└── README.md                           ← This file
```

---

## Configuration Reference

### Switching from Mock to Real Auth0

Edit `docker-compose.yml` and change:

```yaml
environment:
  MOCK_AUTH0: "false"                                    # ← Change this
  AUTH0_DOMAIN: "your-real-tenant.auth0.com"             # ← Fill these
  AUTH0_CLIENT_ID: "your-real-client-id"
  AUTH0_CLIENT_SECRET: "your-real-client-secret"
  AUTH0_AUDIENCE: "https://your-real-tenant.auth0.com/api/v2/"
  AUTH0_MANAGEMENT_API_BASE_URL: "https://your-real-tenant.auth0.com"
```

Then restart:
```bash
docker-compose up -d api
```

### Email Notification Logs

HTML email summaries are written to `/app/logs/email-notifications.log` inside the container (mapped to a Docker volume `api_logs`).

To read them from the host:
```bash
docker exec auth0sync_api cat /app/logs/email-notifications.log
```

---

## API Reference (Middle API – Hop 3)

The Middle API acts as a **gateway and buffer** in front of Auth0 Management API v2.
Each endpoint maps directly to one or more Auth0 operations, with added logic for
token caching, chunking, mock mode, and email notifications.

> **Base URL (local demo):** `http://localhost:8080`
> **Auth0 Management API v2 Base:** `https://{YOUR_DOMAIN}.auth0.com`

---

### 1. Submit User Chunk for Bulk Import

| | Middle API | Auth0 Management API v2 |
|---|---|---|
| **Method** | `POST` | `POST` |
| **Endpoint** | `/api/v1/users/sync-incremental` | `/api/v2/jobs/users-imports` |
| **Content-Type** | `application/json` | `multipart/form-data` |
| **Body** | JSON array of user objects | Form fields: `users` (NDJSON file) + `connection_id` + `upsert=true` + `send_completion_email=false` |
| **Returns** | `{ jobId, status, totalRecords }` | `{ id, type, status, connection, connection_id, ... }` |
| **Notes** | Middle API converts JSON → NDJSON multipart internally before calling Auth0 | Auth0 expects `upsert: true` to allow updates to existing users |

📖 Auth0 Docs: [Bulk Import Users](https://auth0.com/docs/manage-users/user-migration/bulk-user-imports) · [POST /api/v2/jobs/users-imports](https://auth0.com/docs/api/management/v2#!/Jobs/post_users_imports)

---

### 2. Poll Job Status

| | Middle API | Auth0 Management API v2 |
|---|---|---|
| **Method** | `GET` | `GET` |
| **Endpoint** | `/api/v1/jobs/{jobId}/status` | `/api/v2/jobs/{id}` |
| **Returns** | `{ jobId, status, summary: { total, processed, failed } }` | `{ id, type, status, summary: { total, inserted, updated, unchanged, failed }, ... }` |
| **Status values** | `queued` → `processing` → `completed` / `failed` | `pending` → `processing` → `completed` / `failed` |
| **Notes** | Poll every 5s until terminal state; mock mode advances 10% per call | Auth0 does not push webhooks; polling is the only mechanism |

📖 Auth0 Docs: [GET /api/v2/jobs/{id}](https://auth0.com/docs/api/management/v2#!/Jobs/get_jobs_by_id)

---

### 3. Get Job Errors

| | Middle API | Auth0 Management API v2 |
|---|---|---|
| **Method** | `GET` | `GET` |
| **Endpoint** | `/api/v1/jobs/{jobId}/errors` | `/api/v2/jobs/{id}/errors` |
| **Returns** | `[{ userId, email, errorCode, message }]` | `[{ user: {...}, errors: [{ code, message, path }] }]` |
| **Notes** | Only available after job reaches `completed` status; empty array if no failures | Auth0 returns per-user error arrays; Middle API flattens to a simpler list |

📖 Auth0 Docs: [GET /api/v2/jobs/{id}/errors](https://auth0.com/docs/api/management/v2#!/Jobs/get_errors)

---

### 4. Trigger Snapshot Export

| | Middle API | Auth0 Management API v2 |
|---|---|---|
| **Method** | `GET` | `POST` |
| **Endpoint** | `/api/v1/users/export-snapshot` | `/api/v2/jobs/users-exports` |
| **Body** | _(none — simplified for demo)_ | `{ "connection_id": "...", "format": "json", "fields": [{...}] }` |
| **Returns** | `{ jobId, status, message }` | `{ id, type, status, connection_id, format, location, ... }` |
| **Notes** | Export runs asynchronously; poll `/jobs/{jobId}/status` to check completion | Auth0 exports as a `.zip` containing NDJSON; `format` can be `json` or `csv` |

📖 Auth0 Docs: [Export Users](https://auth0.com/docs/manage-users/user-migration/bulk-user-exports) · [POST /api/v2/jobs/users-exports](https://auth0.com/docs/api/management/v2#!/Jobs/post_users_exports)

---

### 5. Get Fresh Download Link (60-second TTL)

| | Middle API | Auth0 Management API v2 |
|---|---|---|
| **Method** | `GET` | `GET` (re-call job endpoint) |
| **Endpoint** | `/api/v1/jobs/{jobId}/download-link` | `/api/v2/jobs/{id}` (re-fetch `location` field) |
| **Returns** | `{ jobId, downloadUrl, expiresAt }` | Job object with `location` pre-signed URL |
| **Notes** | Auth0 pre-signed S3 URLs expire after ~60 seconds; always call this endpoint immediately before downloading, never cache the URL | The `location` field is only populated after export `status: completed` |

📖 Auth0 Docs: [Download Exported Users](https://auth0.com/docs/manage-users/user-migration/bulk-user-exports#download-the-export-file) · [GET /api/v2/jobs/{id}](https://auth0.com/docs/api/management/v2#!/Jobs/get_jobs_by_id)

---

### 6. Send Email Summary

| | Middle API | Auth0 / External |
|---|---|---|
| **Method** | `POST` | _(No Auth0 equivalent — internal notification only)_ |
| **Endpoint** | `/api/v1/notifications/email-summary` | — |
| **Body** | `{ totalSynced, totalErrors, durationSeconds, chunksProcessed, errorDetails[] }` | — |
| **Returns** | `{ sent: true, logPath }` | — |
| **Notes** | Generates a styled HTML report; appends to local log file; no SMTP required | In production, replace `EmailGatewayService` with your SMTP/SES/SendGrid client |

📖 Reference: [Auth0 Email Provider Setup](https://auth0.com/docs/customize/email) _(optional, for production integration)_

---

### Auth0 Management API – Quick Reference Links

| Resource | Link |
|----------|------|
| Management API v2 Explorer | https://auth0.com/docs/api/management/v2 |
| Bulk User Imports Guide | https://auth0.com/docs/manage-users/user-migration/bulk-user-imports |
| Bulk User Exports Guide | https://auth0.com/docs/manage-users/user-migration/bulk-user-exports |
| Jobs Endpoint Reference | https://auth0.com/docs/api/management/v2#!/Jobs |
| Rate Limits | https://auth0.com/docs/troubleshoot/customer-support/operational-policies/rate-limit-policy/management-api-endpoint-rate-limits |
| Get a Management API Token | https://auth0.com/docs/secure/tokens/access-tokens/get-management-api-access-tokens-for-testing |

---

## Stopping the Demo

```bash
# Stop containers (keep volumes)
docker-compose down

# Stop containers AND remove all data
docker-compose down -v
```

---

## License

This project is for demonstration purposes only.
