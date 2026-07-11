# Architecture Overview: Auth0 Incremental ETL & Self-Healing Sync

This document describes the design, data flows, and integration patterns of the 4-part architecture built for high-performance user synchronization and rate-limit preservation.

## 4-Hop Architecture Structure

```
+------------------+      +--------------------+      +--------------------+      +------------------+
|      Hop 1       |      |       Hop 2        |      |       Hop 3        |      |      Hop 4       |
|  Database Layer  | ---> |  Talend ETL Layer  | ---> |  Middle API Layer  | ---> |  Target & Test   |
| (PostgreSQL RDS) |      |   (Python Mock)    |      | (Kotlin+SpringBoot)|      |  (Auth0 API &    |
|                  |      |                    |      |                    |      |     Postman)     |
+------------------+      +--------------------+      +--------------------+      +------------------+
```

### Hop 1: Database Layer (PostgreSQL)
- **Role**: Maintains local data states, tracks synchronized records, and holds data drift snapshots.
- **Key Tables**:
  - `mock_lods_users`: Simulates the source operational database containing columns `userid`, `email`, `mobileno`, `firstname`, `lastname`, and sync metadata.
  - `stg_auth0_sent_mirror`: Mirrors the users successfully synced to Auth0.
  - `stg_auth0_actual_snapshot`: Temporary staging table containing real data pulled from Auth0 during reconciliation.
  - `stg_auth0_sync_error_logs`: Stores individual row-level errors from bulk import jobs.

### Hop 2: Talend ETL Layer (Python Mocks)
- **Role**: Computes deltas (SQL diffs) between tables, splits large batches, coordinates sync executions, and processes job error lists.
- **Key Scripts**:
  - `chunking_payload.py`: Reads LODS vs Mirror diff, chunks records in batches of 15,000 to 20,000, and posts chunks to the Middle API.
  - `polling_wait_check.py`: Polls job statuses, identifies partial failures, retrieves detailed row errors, and stores them in the error logs.

### Hop 3: Middle API Layer (Kotlin + Spring Boot)
- **Role**: Safeguards Auth0 Management API rate limits, caches tokens, initiates bulk import/export jobs, streams snapshot files, and sends notification summary reports.
- **Auth0 SaaS Alignment**: API payload structures and responses are designed to strictly align with Auth0 Management API v2 specs, allowing seamless connection to the real SaaS environment.
- **Offline / Mock Mode**: Configurable via `MOCK_AUTH0=true` environment variable to simulate Auth0 Management API responses, permitting local demonstration without live Auth0 credentials.

### Hop 4: Target & Test Layer
- **Role**: Target Identity Platform (Auth0) and validation suite (Postman).
- **Key Components**:
  - **Auth0 Tenant**: Receives bulk user import files and generates user export zip/json streams.
  - **Postman Collections**: Orchestrates daily sync, status checking, snapshot exporting, and email dispatch testing.

---

## Data Synchronization Modes

### 1. Daily Incremental Sync & Auto-Heal
This flow is run on a daily schedule to compute changes in `LODS` since the last sync and upload them in chunks to Auth0.
- Sequence Diagram: [01-daily-sync-auto-heal.mmd](./sequence-diagrams/01-daily-sync-auto-heal.mmd)

### 2. Refresh Mirror Mode (Self-Healing)
This flow is run periodically to reconcile any state discrepancies (drift) between Auth0 and our local `stg_auth0_sent_mirror`.
- Sequence Diagram: [02-refresh-mirror.mmd](./sequence-diagrams/02-refresh-mirror.mmd)

### 3. Row-by-Row User Synchronization
This flow is run near-real-time or transactionally to synchronize individual user changes from LODS into Auth0 and log errors synchronously.
- Sequence Diagram: [03-row-by-row-sync.mmd](./sequence-diagrams/03-row-by-row-sync.mmd)

