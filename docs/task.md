# E2E Project Implementation Tasks

This file tracks the implementation progress of the Auth0 Incremental ETL Demo project.

- [x] **Hop 0: Design & Tracking Setup**
  - [x] Create sequence diagrams in `docs/sequence-diagrams/`
  - [x] Create workspace rule file `.agents/AGENTS.md`
  - [x] Create architectural overview `docs/architecture-overview.md`
  - [x] Create `docs/plan.md`
  - [x] Create `docs/task.md`

- [x] **Hop 1: Database Layer (01-database-layer)**
  - [x] Write `01-create-lods-mock.sql` (Schema for LODS source users)
  - [x] Write `02-create-mirror-tables.sql` (Schema for Mirror and Actual Snapshot)
  - [x] Write `03-create-error-logs.sql` (Schema for stg_auth0_sync_error_logs)
  - [x] Write `seed-users.sql` (PostgreSQL generate_series script for 25k users)

- [x] **Hop 2: Talend ETL Layer (02-talend-etl-layer)**
  - [x] Write `README.md` in `job-exports/` first
  - [x] Write `daily-diff-query.sql` (Finds new/updated/deleted records)
  - [x] Write `reconcile-diff-query.sql` (Finds drift between Mirror and Actual Snapshot)
  - [x] Implement `chunking_payload.py` (Reads diffs, chunks records 15k-20k, posts to API)
  - [x] Implement `polling_wait_check.py` (Polls status, checks error endpoints, saves errors to DB)

- [x] **Hop 3: Middle API Layer (03-middle-api-layer)**
  - [x] Create Gradle configuration (`build.gradle.kts` & `settings.gradle.kts`)
  - [x] Setup configurations (`application.yml`)
  - [x] Create Spring Boot Entrypoint (`Auth0SyncApplication.kt`)
  - [x] Implement `SyncController.kt` (Incremental sync endpoint, status polling, error retrieval)
  - [x] Implement `ExportController.kt` (Snapshot export trigger, fresh download link getter)
  - [x] Implement `NotificationController.kt` (Email summary receiver)
  - [x] Implement `Auth0Service.kt` (Management API token cache, bulk job triggers, offline mocks)
  - [x] Implement `EmailGatewayService.kt` (HTML formatting, log outputs)
  - [x] Create `Dockerfile` for Middle API containerization

- [x] **Hop 4: Postman & Orchestration**
  - [x] Create `Auth0_Incremental_ETL.postman_collection.json`
  - [x] Create `Auth0_Mock_Responses.postman_collection.json`
  - [x] Write Root `docker-compose.yml` (Pre-configures PostgreSQL and Spring Boot containers)
  - [x] Write Root `README.md` (Quickstart instruction guide)

- [ ] **Verification & Validation**
  - [ ] Run docker-compose and verify containers boot up
  - [ ] Verify database initialization and seeding of 25k records
  - [ ] Run daily sync python script and verify chunks are processed
  - [ ] Run refresh mirror python script and verify drifts are corrected
  - [ ] Test real Auth0 SaaS format compliance
  - [ ] Generate HTML email summary logs and verify error listings
