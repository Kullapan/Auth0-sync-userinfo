# Auth0 Incremental ETL Demo Implementation Plan

This plan tracks the design decisions, target folder structure, and verification plan for the E2E Auth0 Sync monorepo.

## E2E Component Folder Structure

```
auth0-incremental-etl-demo/
│
├── docs/                               # Hop 0: Design, Presentation & Tracking
│   ├── architecture-overview.md
│   ├── plan.md                         # This plan document
│   ├── task.md                         # Task checklist & tracking
│   ├── guidelines/
│   │   ├── talend-etl-build-guideline.md
│   │   └── auth0-update-by-row-guideline.md
│   └── sequence-diagrams/
│       ├── 01-daily-sync-auto-heal.mmd
│       ├── 02-refresh-mirror.mmd
│       └── 03-row-by-row-sync.mmd
│
├── 01-database-layer/                  # Hop 1: Database & SQL Scripts
│   ├── init-scripts/
│   │   ├── 01-create-lods-mock.sql
│   │   ├── 02-create-mirror-tables.sql
│   │   └── 03-create-error-logs.sql
│   └── mock-data/
│       └── seed-users.sql
│
├── 02-talend-etl-layer/                # Hop 2: Talend ETL Logic & Mocks
│   ├── sql-diff-scripts/
│   │   ├── daily-diff-query.sql
│   │   └── reconcile-diff-query.sql
│   ├── job-exports/
│   │   └── README.md
│   └── mock-python-etl/
│       ├── chunking_payload.py
│       └── polling_wait_check.py
│
├── 03-middle-api-layer/                # Hop 3: Middle API Layer (Kotlin + Spring Boot)
│   ├── build.gradle.kts
│   ├── settings.gradle.kts
│   ├── src/main/resources/application.yml
│   ├── src/main/kotlin/com/example/auth0sync/
│   │   ├── Auth0SyncApplication.kt
│   │   ├── controller/
│   │   │   ├── SyncController.kt
│   │   │   ├── ExportController.kt
│   │   │   └── NotificationController.kt
│   │   └── service/
│   │       ├── Auth0Service.kt
│   │       └── EmailGatewayService.kt
│   └── Dockerfile
│
├── 04-postman-collections/             # Hop 4: API Testing & Demo scripts
│   ├── Auth0_Incremental_ETL.postman_collection.json
│   └── Auth0_Mock_Responses.postman_collection.json
│
├── docker-compose.yml
└── README.md
```

## Architectural & Design Decisions

### 1. Database Choice & Mock Data
- **Database**: PostgreSQL (provides native JSON support and `generate_series()` for lightweight mock data seeding).
- **LODS Users Schema**: Contains fields: `userid` (PK), `email`, `mobileno`, `firstname`, `lastname`, and sync metadata (`updated_at`, `status`, etc.).
- **Mirror Users Schema**: Tracks successfully synced records, containing columns identical to LODS plus a `synced_at` timestamp.
- **Error Logs Schema**: `stg_auth0_sync_error_logs` tracks individual row errors.

### 2. Talend ETL Mocking
- **Talend Job Exports README**: Written first inside `02-talend-etl-layer/job-exports/` before placing export files.
- **Python Mocks**: Simulates chunking of 15,000 to 20,000 records, posting chunks to Middle API, polling status, and storing errors.

### 3. Middle API Layer (Kotlin + Spring Boot)
- **Real Auth0 Alignment**: The REST endpoints, query params, headers, and request body formats strictly align with Auth0 Management API v2 specifications (Multipart Form-Data for bulk imports, Job exports connections, etc.) to ensure seamless production compatibility.
- **Mock Mode**: Setting `MOCK_AUTH0=true` enables complete offline simulation of Auth0 API responses.
- **Email Notification**: Logs HTML summaries to files and console (no SMTP or Mailhog needed).

## Verification Steps
1. Execute `docker-compose up -d` to launch PostgreSQL and Middle API.
2. Connect to Database and verify schemas and seeded records.
3. Use Postman to trigger Daily Sync and Refresh Mirror flows.
4. Verify console/log file outputs for email notifications.
