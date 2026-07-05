# Talend ETL Build Guideline
## Auth0 Hybrid ETL Pipeline — Hop 2: Talend Studio
> **Author**: Expert Data Architect & Talend Developer
> **Last Updated**: 2026-07-05
> **Status**: Active — source of truth for all Talend Studio job construction
> **Location**: `docs/guidelines/talend-etl-build-guideline.md`

---

> **Role**: Expert Data Architect & Talend Developer  
> **Revision Notes**: Updated to reflect that **LODS DB and Mirror DB are separate databases**. The ETL layer must first load LODS records into a landing table inside Mirror DB, then run the MD5 diff comparison locally within Mirror DB.

---

## 1. Core Architecture: Two-Database Design

> [!IMPORTANT]
> **LODS DB and Mirror DB are on separate database servers (or separate databases).** Talend **cannot** run a single SQL JOIN across both. The correct ETL pattern is:
> 1. **Extract** all LODS records from LODS DB
> 2. **Land** them into a staging table (`stg_lods_landing`) inside Mirror DB
> 3. **Compare** `stg_lods_landing` vs `stg_auth0_sent_mirror` using MD5 — all within Mirror DB

```
┌──────────────────────┐          ┌─────────────────────────────────────────────────────────┐
│      LODS DB         │  Talend  │                     Mirror DB                           │
│                      │  Extract │                                                         │
│  mock_lods_users     │ ────────▶│  stg_lods_landing      (LODS copy, refreshed each run) │
│  (source of truth)   │          │         ↓  MD5 diff (SQL JOIN within same DB)           │
│                      │          │  stg_auth0_sent_mirror  (what we sent to Auth0)         │
│                      │          │  stg_auth0_actual_snapshot  (Auth0 export dump)         │
│                      │          │  stg_auth0_sync_error_logs  (row-level errors)          │
└──────────────────────┘          └─────────────────────────────────────────────────────────┘
```

### Why Load to Landing Table First?

| Option | Cross-DB JOIN? | Performance | Correct? |
|---|---|---|---|
| Direct SQL JOIN across two DBs | Not supported in PostgreSQL | N/A | ❌ |
| Load all LODS → landing table in Mirror DB → diff | No cross-DB | Fast local JOIN | ✅ **This approach** |
| Extract delta in LODS DB, stream to Talend, compare in memory | No DB join | Memory-bound | ⚠️ Not scalable for 200k rows |

### MD5 Hash Formula

All change detection uses a **single MD5 fingerprint** combining all syncable columns:

```
md5_hash = MD5( email || '|' || COALESCE(mobileno,'') || '|' || firstname || '|' || lastname || '|' || status )
```

This replaces 5 individual `IS DISTINCT FROM` comparisons with **one `!=` check** on the hash column.

---

## 2. Database Schema — All Tables (Fresh CREATE)

> [!NOTE]
> No tables exist yet — all scripts below are **clean `CREATE TABLE`** statements with `md5_hash` built in from the start. No `ALTER TABLE` or backfill needed.

### Table Map: Which DB Each Table Lives In

| Table | Database | Purpose |
|---|---|---|
| `mock_lods_users` | **LODS DB** | Source of truth — operational user records |
| `stg_lods_landing` | **Mirror DB** | Local copy of LODS loaded each run (bridge for cross-DB diff) |
| `stg_auth0_sent_mirror` | **Mirror DB** | What we have successfully synced to Auth0 |
| `stg_auth0_actual_snapshot` | **Mirror DB** | Raw Auth0 export dump (used in Refresh Mirror flow) |
| `stg_auth0_sync_error_logs` | **Mirror DB** | Row-level error log from bulk import jobs |

---

### 2.1 `mock_lods_users` — Run on **LODS DB**

```sql
-- File: 01-create-lods-mock.sql  (run on LODS DB)
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS mock_lods_users (
    userid      UUID            NOT NULL DEFAULT gen_random_uuid(),
    email       VARCHAR(255)    NOT NULL,
    mobileno    VARCHAR(20),
    firstname   VARCHAR(100)    NOT NULL,
    lastname    VARCHAR(100)    NOT NULL,
    status      VARCHAR(20)     NOT NULL DEFAULT 'active'
                    CONSTRAINT chk_lods_status CHECK (status IN ('active', 'inactive', 'deleted')),
    updated_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    created_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    md5_hash    VARCHAR(32)     GENERATED ALWAYS AS (
                    MD5(
                        COALESCE(email, '')     || '|' ||
                        COALESCE(mobileno, '')  || '|' ||
                        COALESCE(firstname, '') || '|' ||
                        COALESCE(lastname, '')  || '|' ||
                        COALESCE(status, '')
                    )
                ) STORED,

    CONSTRAINT pk_mock_lods_users PRIMARY KEY (userid),
    CONSTRAINT uq_mock_lods_users_email UNIQUE (email)
);

CREATE INDEX IF NOT EXISTS idx_lods_updated_at ON mock_lods_users (updated_at);
CREATE INDEX IF NOT EXISTS idx_lods_email      ON mock_lods_users (email);
CREATE INDEX IF NOT EXISTS idx_lods_md5_hash   ON mock_lods_users (md5_hash);
CREATE INDEX IF NOT EXISTS idx_lods_status     ON mock_lods_users (status);
```

> [!TIP]
> `md5_hash` uses PostgreSQL **GENERATED ALWAYS AS ... STORED** — the database computes and stores it automatically on every INSERT/UPDATE. No trigger needed. Formula: `MD5(email|mobileno|firstname|lastname|status)`.

---

### 2.2 `stg_lods_landing` — Run on **Mirror DB**

```sql
-- File: 02-create-lods-landing.sql  (run on Mirror DB)
-- Landing table: full copy of LODS extracted each ETL run.
-- Enables MD5 diff to run as a local JOIN within Mirror DB.

CREATE TABLE IF NOT EXISTS stg_lods_landing (
    userid      VARCHAR(100)    NOT NULL,
    email       VARCHAR(255)    NOT NULL,
    mobileno    VARCHAR(20),
    firstname   VARCHAR(100)    NOT NULL,
    lastname    VARCHAR(100)    NOT NULL,
    status      VARCHAR(20)     NOT NULL DEFAULT 'active'
                    CONSTRAINT chk_landing_status CHECK (status IN ('active', 'inactive', 'deleted')),
    updated_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    created_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    md5_hash    VARCHAR(32),        -- copied as-is from mock_lods_users.md5_hash
    landed_at   TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_stg_lods_landing PRIMARY KEY (userid)
);

CREATE INDEX IF NOT EXISTS idx_landing_userid ON stg_lods_landing (userid);
CREATE INDEX IF NOT EXISTS idx_landing_email  ON stg_lods_landing (email);
CREATE INDEX IF NOT EXISTS idx_landing_md5    ON stg_lods_landing (md5_hash);
CREATE INDEX IF NOT EXISTS idx_landing_status ON stg_lods_landing (status);
```

---

### 2.3 `stg_auth0_sent_mirror` — Run on **Mirror DB**

```sql
-- File: 03-create-mirror-tables.sql  (run on Mirror DB)

CREATE TABLE IF NOT EXISTS stg_auth0_sent_mirror (
    userid      VARCHAR(100)    NOT NULL,
    email       VARCHAR(255)    NOT NULL,
    mobileno    VARCHAR(20),
    firstname   VARCHAR(100)    NOT NULL,
    lastname    VARCHAR(100)    NOT NULL,
    status      VARCHAR(20)     NOT NULL DEFAULT 'active'
                    CONSTRAINT chk_mirror_status CHECK (status IN ('active', 'inactive', 'deleted')),
    updated_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    created_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    md5_hash    VARCHAR(32),        -- copied from LODS at sync time; NULL forces re-sync
    synced_at   TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    sync_job_id VARCHAR(100),

    CONSTRAINT pk_stg_auth0_sent_mirror PRIMARY KEY (userid),
    CONSTRAINT uq_mirror_email UNIQUE (email)
);

CREATE INDEX IF NOT EXISTS idx_mirror_userid   ON stg_auth0_sent_mirror (userid);
CREATE INDEX IF NOT EXISTS idx_mirror_email    ON stg_auth0_sent_mirror (email);
CREATE INDEX IF NOT EXISTS idx_mirror_md5_hash ON stg_auth0_sent_mirror (md5_hash);
CREATE INDEX IF NOT EXISTS idx_mirror_synced_at ON stg_auth0_sent_mirror (synced_at);
```

> [!IMPORTANT]
> `md5_hash` here is the **baseline fingerprint** for next-run change detection. It must be set to the LODS `md5_hash` value after every successful upsert. If `md5_hash IS NULL`, the diff query will always treat the row as `UPDATED` and re-push it — which is the intended self-heal behavior for `MISSING` and `DRIFTED` records.

---

### 2.4 `stg_auth0_actual_snapshot` — Run on **Mirror DB**

```sql
-- File: 03-create-mirror-tables.sql  (continued — run on Mirror DB)
-- Raw dump of Auth0 export. Used only by Refresh Mirror (Flow 02).

CREATE TABLE IF NOT EXISTS stg_auth0_actual_snapshot (
    snapshot_id          BIGSERIAL       NOT NULL,
    userid               VARCHAR(100),
    email                VARCHAR(255),
    firstname            VARCHAR(100),
    lastname             VARCHAR(100),
    phone_number         VARCHAR(50),
    app_metadata         JSONB,
    user_metadata        JSONB,
    created_at           TIMESTAMPTZ,
    updated_at           TIMESTAMPTZ,
    md5_hash             VARCHAR(32),    -- computed on load by Talend (same formula, adjusted fields)
    snapshot_captured_at TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_stg_auth0_actual_snapshot PRIMARY KEY (snapshot_id)
);

CREATE INDEX IF NOT EXISTS idx_snapshot_userid ON stg_auth0_actual_snapshot (userid);
CREATE INDEX IF NOT EXISTS idx_snapshot_email  ON stg_auth0_actual_snapshot (email);
CREATE INDEX IF NOT EXISTS idx_snapshot_md5    ON stg_auth0_actual_snapshot (md5_hash);
```

---

### 2.5 `stg_auth0_sync_error_logs` — Run on **Mirror DB**

```sql
-- File: 04-create-error-logs.sql  (run on Mirror DB)

CREATE TABLE IF NOT EXISTS stg_auth0_sync_error_logs (
    log_id        BIGSERIAL       NOT NULL,
    job_id        VARCHAR(100),
    chunk_index   INTEGER,
    run_id        VARCHAR(50),
    userid        VARCHAR(100),
    email         VARCHAR(255),
    error_code    VARCHAR(100),
    error_message TEXT,
    drift_type    VARCHAR(20),    -- PHANTOM / MISSING / DRIFTED (for Refresh Mirror errors)
    logged_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_sync_error_logs PRIMARY KEY (log_id)
);

CREATE INDEX IF NOT EXISTS idx_err_run_id  ON stg_auth0_sync_error_logs (run_id);
CREATE INDEX IF NOT EXISTS idx_err_job_id  ON stg_auth0_sync_error_logs (job_id);
CREATE INDEX IF NOT EXISTS idx_err_userid  ON stg_auth0_sync_error_logs (userid);
```

---

### 2.6 MD5 Formula — Must Be Identical Everywhere

> [!CAUTION]
> The MD5 formula **must use the exact same field order and delimiter** in all three places below. A mismatch means the diff will always show false positives.

| Location | Formula |
|---|---|
| `mock_lods_users.md5_hash` (GENERATED ALWAYS) | `MD5(email\|mobileno\|firstname\|lastname\|status)` |
| `stg_auth0_sent_mirror.md5_hash` (written by Talend upsert) | Copied directly from `stg_lods_landing.md5_hash` — no recompute |
| `stg_auth0_actual_snapshot.md5_hash` (computed by Talend on load) | `MD5(email\|phone_number\|firstname\|lastname)` — status omitted (not in Auth0 export) |

```
Delimiter: pipe character  |
NULL handling: COALESCE(field, '')   so NULL becomes empty string
```




## 3. Talend Studio Project Setup

### 3.1 Context Variables

Define **two sets** of DB connection variables — one for each database:

```
# ── LODS DB (Source) ──────────────────────────────
LODS_DB_HOST        = lods-db-host
LODS_DB_PORT        = 5432
LODS_DB_NAME        = lods_db
LODS_DB_USER        = lods_readonly_user
LODS_DB_PASSWORD    = (secure)

# ── Mirror DB (Working DB) ────────────────────────
MIRROR_DB_HOST      = mirror-db-host
MIRROR_DB_PORT      = 5432
MIRROR_DB_NAME      = auth0sync
MIRROR_DB_USER      = postgres
MIRROR_DB_PASSWORD  = (secure)

# ── Middle API ────────────────────────────────────
API_BASE_URL        = http://localhost:8080
CHUNK_SIZE          = 15000
POLL_INTERVAL_SECS  = 5
POLL_TIMEOUT_SECS   = 600
MAX_RETRIES         = 3
RETRY_BACKOFF_SECS  = 2
AUTH0_CONNECTION    = Username-Password-Authentication
LAST_RUN_TIMESTAMP  = 1970-01-01T00:00:00+00:00
MOCK_AUTH0          = true
```

### 3.2 DB Connections — Register TWO Connections in Talend Metadata

#### Connection 1: `Conn_LODS_DB` (Source — Read Only)

| Parameter | Value |
|---|---|
| **Name** | `Conn_LODS_DB` |
| **DB Type** | PostgreSQL |
| **Host** | `context.LODS_DB_HOST` |
| **Port** | `context.LODS_DB_PORT` |
| **Database** | `context.LODS_DB_NAME` |
| **Username** | `context.LODS_DB_USER` |
| **Password** | `context.LODS_DB_PASSWORD` |
| **Role** | Read-only — used only by `tDBInput` to extract LODS records |

#### Connection 2: `Conn_Mirror_DB` (Working DB — Read/Write)

| Parameter | Value |
|---|---|
| **Name** | `Conn_Mirror_DB` |
| **DB Type** | PostgreSQL |
| **Host** | `context.MIRROR_DB_HOST` |
| **Port** | `context.MIRROR_DB_PORT` |
| **Database** | `context.MIRROR_DB_NAME` |
| **Username** | `context.MIRROR_DB_USER` |
| **Password** | `context.MIRROR_DB_PASSWORD` |
| **Role** | Read/Write — all staging tables, mirror, snapshot, error logs live here |

> [!NOTE]
> In Talend Studio: **Metadata → Db Connections → New**. Create both connections. In each job, use `tDBConnection` components with the correct connection reference rather than embedding credentials per-component.

---

## 4. Flow 01 — Daily Incremental Sync & Auto-Heal

> **Source diagram**: `docs/sequence-diagrams/01-daily-sync-auto-heal.mmd`

### 4.1 `Job_01_DailySync_Main` — Master Orchestrator

```
[tRunJob: Job_01a_FetchDelta]          ← SQL diff using MD5 comparison
    → OnSubjobOk → [tRunJob: Job_01b_ChunkAndPost]
    → OnSubjobOk → [tRunJob: Job_01c_PollJobStatus]
    → OnSubjobOk → [tRunJob: Job_01d_HandleErrors]
    → OnSubjobOk → [tRunJob: Job_01e_UpsertMirror]
    → OnSubjobOk → [tRunJob: Job_01f_SendEmailSummary]
    → OnComponentError → [tLogCatcher] → [tDBOutput: error_logs]
```

---

### 4.2 `Job_01a_FetchDelta` — Extract → Land → MD5 Diff (3-Step Flow)

> [!IMPORTANT]
> **LODS DB and Mirror DB are separate.** You **must** load LODS records into a landing table (`stg_lods_landing`) inside Mirror DB first. Once the data is local, the MD5 diff runs entirely within Mirror DB — no cross-DB join needed.

#### The 3-Step Flow

```
Step 1 — EXTRACT from LODS DB:
[tDBConnection: Conn_LODS_DB]
    → [tDBInput: SELECT * FROM mock_lods_users]

Step 2 — LAND into Mirror DB:
    → [tDBRow: TRUNCATE stg_lods_landing  (Conn_Mirror_DB)]
    → [tDBOutput: INSERT INTO stg_lods_landing  (Conn_Mirror_DB)]
            (bulk insert, batch size 1000)

Step 3 — MD5 DIFF within Mirror DB:
    → [tDBInput: MD5 Diff SQL on stg_lods_landing vs stg_auth0_sent_mirror  (Conn_Mirror_DB)]
        → [tMap: LODS_cols → Auth0_JSON_schema]
            → [tFlowToIterate: pass rows to Job_01b chunker]
```

**Why TRUNCATE before load?** The landing table is a full refresh every run. It reflects the complete current state of LODS so that `NEW` (no mirror row) and `UPDATED` (md5 changed) detection is always accurate, even if rows were deleted in LODS without a status flag change.

#### MD5 Diff SQL Query (replaces old column-by-column diff)

```sql
-- ============================================================
-- SECTION 1: NEW users (exist in LODS, not in Mirror)
-- ============================================================
SELECT
    lods.userid,
    lods.email,
    lods.mobileno,
    lods.firstname,
    lods.lastname,
    lods.status,
    lods.updated_at,
    lods.md5_hash,
    'NEW' AS change_type
FROM mock_lods_users AS lods
LEFT JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = lods.userid
WHERE mirror.userid IS NULL                     -- no mirror record = never synced
  AND lods.status != 'deleted'
  AND lods.updated_at >= :last_run_timestamp

UNION ALL

-- ============================================================
-- SECTION 2: UPDATED users (md5_hash changed = data changed)
-- ============================================================
SELECT
    lods.userid,
    lods.email,
    lods.mobileno,
    lods.firstname,
    lods.lastname,
    lods.status,
    lods.updated_at,
    lods.md5_hash,
    'UPDATED' AS change_type
FROM mock_lods_users AS lods
INNER JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = lods.userid
WHERE lods.md5_hash != mirror.md5_hash          -- ← MD5 comparison: any field changed
  AND lods.status    != 'deleted'
  AND lods.updated_at >= :last_run_timestamp

UNION ALL

-- ============================================================
-- SECTION 3: DELETED users (soft-delete flag set in LODS)
-- ============================================================
SELECT
    lods.userid,
    lods.email,
    lods.mobileno,
    lods.firstname,
    lods.lastname,
    lods.status,
    lods.updated_at,
    lods.md5_hash,
    'DELETED' AS change_type
FROM mock_lods_users AS lods
INNER JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = lods.userid
WHERE lods.status     = 'deleted'
  AND lods.updated_at >= :last_run_timestamp

ORDER BY
    CASE change_type
        WHEN 'DELETED' THEN 1
        WHEN 'NEW'     THEN 2
        WHEN 'UPDATED' THEN 3
    END,
    updated_at ASC;
```

> [!NOTE]
> `lods.md5_hash != mirror.md5_hash` in Section 2 is the **single comparison** that replaces all 5 individual `IS DISTINCT FROM` checks. If ANY of `email`, `mobileno`, `firstname`, `lastname`, or `status` changes in LODS, the MD5 changes, and the row is picked as `UPDATED`.

---

### 4.3 `tMap` Configuration — LODS Columns → Auth0 JSON Schema

> **This is the explicit column-to-JSON mapping your team needs for building the tMap component.**

#### Input Schema (from `tDBInput` — `mock_lods_users` via MD5 diff query)

| Column | Java Type | Description |
|---|---|---|
| `userid` | `String` | UUID — internal primary key |
| `email` | `String` | User email — Auth0 login identifier |
| `mobileno` | `String` | Phone number — nullable |
| `firstname` | `String` | Given name |
| `lastname` | `String` | Family name |
| `status` | `String` | `active` / `inactive` / `deleted` |
| `updated_at` | `java.util.Date` | LODS last-modified timestamp |
| `md5_hash` | `String` | Pre-computed fingerprint |
| `change_type` | `String` | `NEW` / `UPDATED` / `DELETED` |

#### Output Schema (to chunking flow)

| Output Column | Java Type | Source Expression (tMap) |
|---|---|---|
| `chunk_userid` | `String` | `input_row.userid` |
| `chunk_email` | `String` | `input_row.email` |
| `chunk_change_type` | `String` | `input_row.change_type` |
| `chunk_md5_hash` | `String` | `input_row.md5_hash` |
| `auth0_json_payload` | `String` | See JSON builder below |

#### tMap Expression: `auth0_json_payload` (complete JSON per user)

```java
// Build complete Auth0 bulk-import JSON for one user record
// Mapping:   LODS column          → Auth0 JSON field path
//            email                → .email
//            status == 'deleted'  → .blocked = true
//            AUTH0_CONNECTION     → .connection
//            mobileno             → .user_metadata.mobileno
//            userid               → .app_metadata.userid
//            firstname            → .app_metadata.firstname
//            lastname             → .app_metadata.lastname
//            change_type          → .app_metadata.change_type  (traceability)
//            status               → .app_metadata.lods_status  (traceability)
//            md5_hash             → .app_metadata.lods_md5     (traceability)

"{"
+ "\"email\":\""       + input_row.email + "\","
+ "\"blocked\":"       + ("DELETED".equals(input_row.change_type) ? "true" : "false") + ","
+ "\"connection\":\""  + context.AUTH0_CONNECTION + "\","
+ "\"user_metadata\":{"
+     "\"mobileno\":\""  + (input_row.mobileno != null ? input_row.mobileno : "") + "\""
+ "},"
+ "\"app_metadata\":{"
+     "\"userid\":\""       + input_row.userid + "\","
+     "\"firstname\":\""    + (input_row.firstname != null ? input_row.firstname : "") + "\","
+     "\"lastname\":\""     + (input_row.lastname  != null ? input_row.lastname  : "") + "\","
+     "\"change_type\":\""  + input_row.change_type + "\","
+     "\"lods_status\":\""  + input_row.status + "\","
+     "\"lods_md5\":\""     + input_row.md5_hash + "\""
+ "}"
+ "}"
```

#### Column Mapping Reference Table

| LODS Column | Auth0 JSON Path | Auth0 Notes |
|---|---|---|
| `email` | `.email` | Primary login identifier; must be unique |
| `status = 'deleted'` | `.blocked = true` | Soft-delete: blocks login in Auth0 |
| `context.AUTH0_CONNECTION` | `.connection` | Connection name, e.g. `Username-Password-Authentication` |
| `mobileno` | `.user_metadata.mobileno` | **User-editable** metadata — user can update themselves |
| `userid` | `.app_metadata.userid` | **Admin-controlled** — internal LODS ID for traceability |
| `firstname` | `.app_metadata.firstname` | **Admin-controlled** — cannot be changed by the user |
| `lastname` | `.app_metadata.lastname` | **Admin-controlled** — cannot be changed by the user |
| `change_type` | `.app_metadata.change_type` | Talend-internal: `NEW` / `UPDATED` / `DELETED` |
| `status` | `.app_metadata.lods_status` | Raw LODS status for audit |
| `md5_hash` | `.app_metadata.lods_md5` | Fingerprint stored in Auth0 for drift tracing |

> [!NOTE]
> **`user_metadata` vs `app_metadata`**:  
> - `user_metadata` → user can edit (mobileno, preferences)  
> - `app_metadata` → only admins/application can write (userid, names, roles)

---

### 4.4 `Job_01b_ChunkAndPost` — Chunk & POST to Middle API

**Chunking logic**: Accumulate JSON payloads row-by-row, flush each chunk when `CHUNK_SIZE` (15,000–20,000) is reached.

```
[tFlowToIterate: delta rows]
    → [tJavaFlex: accumulate & flush chunks]
        → [tRESTClient: POST /api/v1/users/sync-incremental]
            → [tExtractJSONFields: job_id]
                → [tDBOutput: write job_id + chunk metadata to run_state table]
```

#### tJavaFlex — Chunk Accumulator

```java
// ── START CODE (runs once before first row) ──
java.util.List<String> chunkBuffer = new java.util.ArrayList<>();
java.util.List<String> chunkUserIds = new java.util.ArrayList<>();
java.util.List<String> chunkMd5s = new java.util.ArrayList<>();
int chunkIndex = 0;
int chunkSize  = Integer.parseInt(context.CHUNK_SIZE);

// ── MAIN CODE (runs for each row) ──
chunkBuffer.add(input_row.auth0_json_payload);
chunkUserIds.add(input_row.chunk_userid);
chunkMd5s.add(input_row.chunk_md5_hash);

if (chunkBuffer.size() >= chunkSize) {
    output_row.chunk_json     = "[" + String.join(",", chunkBuffer) + "]";
    output_row.chunk_userids  = String.join(",", chunkUserIds);   // for mirror upsert
    output_row.chunk_md5s     = String.join(",", chunkMd5s);      // for mirror upsert
    output_row.chunk_index    = chunkIndex;
    output_row.chunk_size     = chunkBuffer.size();
    chunkBuffer.clear();
    chunkUserIds.clear();
    chunkMd5s.clear();
    chunkIndex++;
}

// ── END CODE (flush last partial chunk) ──
if (!chunkBuffer.isEmpty()) {
    output_row.chunk_json     = "[" + String.join(",", chunkBuffer) + "]";
    output_row.chunk_userids  = String.join(",", chunkUserIds);
    output_row.chunk_md5s     = String.join(",", chunkMd5s);
    output_row.chunk_index    = chunkIndex;
    output_row.chunk_size     = chunkBuffer.size();
}
```

#### tRESTClient — POST /api/v1/users/sync-incremental

| Field | Value |
|---|---|
| **URL** | `context.API_BASE_URL + "/api/v1/users/sync-incremental"` |
| **Method** | POST |
| **Content-Type** | `application/json` |
| **Body** | `"{\"users\":" + input.chunk_json + ",\"chunk_index\":" + input.chunk_index + ",\"chunk_size\":" + input.chunk_size + "}"` |
| **Timeout** | 60,000 ms |

#### Retry with tLoop (Exponential Backoff)

```java
// tJava: check HTTP status and decide retry/abort
int status = Integer.parseInt(
    globalMap.get("tRESTClient_1_HTTP_STATUS_CODE").toString()
);
if (status == 200 || status == 201 || status == 202) {
    // success — break the loop
} else if (status == 400 || status == 422) {
    throw new RuntimeException("Non-retryable HTTP " + status + " for chunk " + input.chunk_index);
}
// else: 5xx — loop will retry with backoff
```

---

### 4.5 `Job_01c_PollJobStatus` — Job Status Polling Loop

```
[tDBInput: run_state WHERE status='submitted']
    → [tFlowToIterate: each job_id]
        → [tJava: init_poll_timer]
        → [tLoop: until completed/failed/timeout]
            → [tRESTClient: GET /api/v1/jobs/{job_id}/status]
                → [tExtractJSONFields: status, failed_count, success_count]
                    → [tJava: evaluate_status + timeout_guard]
            → [tSleep: POLL_INTERVAL_SECS * 1000 ms]
        → [tDBOutput: update run_state status]
```

#### Status Evaluation Logic

```java
// tJava: evaluate_status
String jobStatus    = input_row.job_status;  // from tExtractJSONFields
int failedCount     = input_row.failed_count;
int successCount    = input_row.success_count;

long elapsed = System.currentTimeMillis() - (Long)globalMap.get("POLL_START_" + input_row.job_id);
long timeout  = Long.parseLong(context.POLL_TIMEOUT_SECS) * 1000L;

if (elapsed > timeout) {
    throw new RuntimeException("Poll timeout for job_id=" + input_row.job_id);
}

if ("completed".equals(jobStatus)) {
    globalMap.put("JOB_" + input_row.job_id + "_STATUS",   "completed");
    globalMap.put("JOB_" + input_row.job_id + "_SUCCESS",  successCount);
    globalMap.put("JOB_" + input_row.job_id + "_FAILED",   failedCount);
    // break tLoop
}
```

---

### 4.6 `Job_01d_HandleErrors` — Partial Failure Extraction

```
[tDBInput: run_state WHERE failed_count > 0]
    → [tRESTClient: GET /api/v1/jobs/{job_id}/errors]
        → [tJavaFlex: parse error array from JSON]
            → [tMap: map to stg_auth0_sync_error_logs schema]
                → [tDBOutput: INSERT stg_auth0_sync_error_logs]
```

---

### 4.7 `Job_01e_UpsertMirror` — Mirror Update (Success Records Only, with MD5)

**Purpose**: Upsert only successfully synced records into `stg_auth0_sent_mirror`, **including the `md5_hash` column** from LODS so future diff scans work correctly.

```
[tDBInput: successfully synced userids from run_state]
    → [tDBInput: join back to mock_lods_users to get full row + md5_hash]
        → [tMap: map to mirror schema]
            → [tDBOutput: UPSERT into stg_auth0_sent_mirror]
```

#### Upsert SQL (include md5_hash)

```sql
INSERT INTO stg_auth0_sent_mirror
    (userid, email, mobileno, firstname, lastname, status,
     updated_at, created_at, synced_at, sync_job_id, md5_hash)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, NOW() AT TIME ZONE 'UTC', ?, ?)
ON CONFLICT (userid) DO UPDATE SET
    email        = EXCLUDED.email,
    mobileno     = EXCLUDED.mobileno,
    firstname    = EXCLUDED.firstname,
    lastname     = EXCLUDED.lastname,
    status       = EXCLUDED.status,
    updated_at   = EXCLUDED.updated_at,
    synced_at    = NOW() AT TIME ZONE 'UTC',
    sync_job_id  = EXCLUDED.sync_job_id,
    md5_hash     = EXCLUDED.md5_hash    -- ← must update hash to reflect new state
```

> [!IMPORTANT]
> **Always write `md5_hash` from LODS into the mirror.** This is the baseline fingerprint for the next daily diff. If `md5_hash` is not updated in the mirror, every subsequent diff will incorrectly flag these records as `UPDATED` again.

---

### 4.8 `Job_01f_SendEmailSummary` — Email Notification

```java
// tJava: build email payload
String payload = "{"
    + "\"run_id\": \""       + globalMap.get("RUN_ID") + "\","
    + "\"mode\": \"DailyIncrementalSync\","
    + "\"total_delta_rows\": " + globalMap.get("TOTAL_DELTA_ROWS") + ","
    + "\"total_chunks\": "     + globalMap.get("TOTAL_CHUNKS") + ","
    + "\"total_success\": "    + globalMap.get("TOTAL_SUCCESS_ROWS") + ","
    + "\"total_failed\": "     + globalMap.get("TOTAL_ERROR_ROWS") + ","
    + "\"run_date\": \""       + new java.util.Date() + "\""
    + "}";
```

---

## 5. Flow 02 — Refresh Mirror Mode (Self-Healing with MD5)

> **Source diagram**: `docs/sequence-diagrams/02-refresh-mirror.mmd`

### 5.1 `Job_02_RefreshMirror_Main` — Master Orchestrator

```
[tRunJob: Job_02a_TriggerExport]
    → OnSubjobOk → [tRunJob: Job_02b_PollExportStatus]
    → OnSubjobOk → [tRunJob: Job_02c_RenewDownloadLink]   ← 60-sec link renewal
    → OnSubjobOk → [tRunJob: Job_02d_DownloadAndLoad]     ← compute MD5 on load
    → OnSubjobOk → [tRunJob: Job_02e_RunMD5Diff]          ← MD5 comparison
    → OnSubjobOk →  (drift_count > 0?)
        → Yes → [tRunJob: Job_02f_TargetedUpdateMirror]
              → [tRunJob: Job_02g_SendDriftEmailSummary]
        → No  → [tLogRow: "No drift. Mirror is in sync."]
```

---

### 5.2 `Job_02a_TriggerExport` — Initiate Auth0 Bulk Export

```
[tJava: set_run_id → globalMap.put("REFRESH_RUN_ID", ...)]
    → [tRESTClient: GET /api/v1/users/export-snapshot]
        → [tExtractJSONFields: job_id]
            → [tJava: globalMap.put("EXPORT_JOB_ID", job_id)]
```

| Field | Value |
|---|---|
| **URL** | `context.API_BASE_URL + "/api/v1/users/export-snapshot"` |
| **Method** | GET |
| **Expected Response** | HTTP 202 `{ "job_id": "exp_abc123" }` |

---

### 5.3 `Job_02b_PollExportStatus` — Poll Export Job

```
[tLoop: until 'completed' or timeout]
    → [tRESTClient: GET /api/v1/jobs/{EXPORT_JOB_ID}/status]
        → [tExtractJSONFields: status]
            → [tJava: evaluate + timeout_guard]
    → [tSleep: POLL_INTERVAL_SECS * 1000 ms]
```

---

### 5.4 `Job_02c_RenewDownloadLink` — 60-Second Link Renewal

> [!CAUTION]
> **Always renew the download link immediately before download.** Auth0 export download URLs expire within 60 seconds. Never reuse the URL from the poll response — always request a fresh one here.

```
[tRESTClient: GET /api/v1/jobs/{EXPORT_JOB_ID}/download-link]
    → [tExtractJSONFields: download_url]
        → [tJava: globalMap.put("SNAPSHOT_DOWNLOAD_URL", download_url)]
```

---

### 5.5 `Job_02d_DownloadAndLoad` — Stream & Load Snapshot with MD5

**Purpose**: Download Auth0 export, compute `md5_hash` for each record during load, and write to `stg_auth0_actual_snapshot`.

```
[tDBRow: TRUNCATE stg_auth0_actual_snapshot]
    → [tRESTClient: GET snapshot via SNAPSHOT_DOWNLOAD_URL]
        → [tJavaFlex: parse NDJSON lines]
            → [tMap: map fields + compute MD5]
                → [tDBOutput: INSERT into stg_auth0_actual_snapshot]
```

#### tMap — Compute MD5 for Snapshot Records

```java
// tMap expression for md5_hash column (snapshot side)
// Mirror the same formula used in LODS trigger:
// MD5( email | mobileno | firstname | lastname )
// Note: 'status' is not in Auth0 export; use app_metadata.lods_status if available

org.apache.commons.codec.digest.DigestUtils.md5Hex(
    (input_row.email        != null ? input_row.email        : "") + "|" +
    (input_row.phone_number != null ? input_row.phone_number : "") + "|" +
    (input_row.firstname    != null ? input_row.firstname    : "") + "|" +
    (input_row.lastname     != null ? input_row.lastname     : "")
)
```

> [!NOTE]
> If `phone_number` from Auth0 export maps to `mobileno` in LODS, use `input_row.phone_number`. Adjust the MD5 formula to match **exactly** what is used in the LODS trigger (`fn_compute_lods_md5`). Fields and delimiter order must be identical for hashes to be comparable.

#### Auth0 Export → Snapshot Column Mapping

| Auth0 Export Field | `stg_auth0_actual_snapshot` Column | Notes |
|---|---|---|
| `user_id` | `userid` | e.g. `auth0|abc123` |
| `email` | `email` | Primary join key with mirror |
| `phone_number` | `phone_number` | Maps to `mobileno` in LODS |
| `app_metadata.userid` | `app_metadata->>'userid'` | LODS internal ID |
| `app_metadata.firstname` | extracted → `firstname` (computed) | Parse from JSONB |
| `app_metadata.lastname` | extracted → `lastname` (computed) | Parse from JSONB |
| computed | `md5_hash` | Compute during load (see above) |
| `NOW()` | `snapshot_captured_at` | Load timestamp |

---

### 5.6 `Job_02e_RunMD5Diff` — MD5-Based Reconcile Diff

> [!IMPORTANT]
> **Answer to your comment**: The reconcile diff also uses MD5 comparison. Instead of comparing each column with `IS DISTINCT FROM`, we compare `mirror.md5_hash != snapshot.md5_hash` to detect drifted records efficiently.

```
[tDBRow: TRUNCATE talend_drift_staging]
    → [tDBInput: MD5 Reconcile Diff Query]
        → [tFilterRow: split by drift_type]
            → PHANTOM → increment counter
            → MISSING → increment counter
            → DRIFTED → increment counter
        → [tDBOutput: INSERT all into talend_drift_staging]
            → [tJava: store counts in globalMap]
```

#### MD5 Reconcile Diff Query (replaces column-by-column IS DISTINCT FROM)

```sql
-- ============================================================
-- PHANTOM: in Auth0 snapshot but NOT in our mirror
-- ============================================================
SELECT
    snap.userid         AS userid_source,
    NULL::VARCHAR       AS email_source,
    snap.email          AS email_auth0,
    snap.md5_hash       AS md5_snapshot,
    NULL::VARCHAR       AS md5_mirror,
    'PHANTOM'           AS drift_type,
    NOW() AT TIME ZONE 'UTC' AS detected_at
FROM stg_auth0_actual_snapshot AS snap
LEFT JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = snap.userid          -- join on userid first
    OR mirror.email  = snap.email           -- fallback: join on email
WHERE mirror.userid IS NULL

UNION ALL

-- ============================================================
-- MISSING: in our mirror but NOT in Auth0 snapshot
-- ============================================================
SELECT
    mirror.userid       AS userid_source,
    mirror.email        AS email_source,
    NULL::VARCHAR       AS email_auth0,
    NULL::VARCHAR       AS md5_snapshot,
    mirror.md5_hash     AS md5_mirror,
    'MISSING'           AS drift_type,
    NOW() AT TIME ZONE 'UTC' AS detected_at
FROM stg_auth0_sent_mirror AS mirror
LEFT JOIN stg_auth0_actual_snapshot AS snap
    ON snap.userid = mirror.userid
    OR snap.email  = mirror.email
WHERE snap.userid IS NULL

UNION ALL

-- ============================================================
-- DRIFTED: present in BOTH but MD5 differs (any field changed)
-- ============================================================
SELECT
    mirror.userid       AS userid_source,
    mirror.email        AS email_source,
    snap.email          AS email_auth0,
    snap.md5_hash       AS md5_snapshot,
    mirror.md5_hash     AS md5_mirror,
    'DRIFTED'           AS drift_type,
    NOW() AT TIME ZONE 'UTC' AS detected_at
FROM stg_auth0_sent_mirror AS mirror
INNER JOIN stg_auth0_actual_snapshot AS snap
    ON snap.userid = mirror.userid
    OR snap.email  = mirror.email
WHERE mirror.md5_hash != snap.md5_hash      -- ← MD5 comparison: any field changed

ORDER BY
    CASE drift_type
        WHEN 'MISSING'  THEN 1
        WHEN 'DRIFTED'  THEN 2
        WHEN 'PHANTOM'  THEN 3
    END,
    userid_source ASC;
```

#### Store Drift Counts (tJava)

```java
// After tDBInput finishes
int driftTotal   = (Integer) globalMap.get("NB_LINE_tDBInput_MD5Diff");
int phantomCount = (Integer) globalMap.getOrDefault("PHANTOM_COUNT", 0);
int missingCount = (Integer) globalMap.getOrDefault("MISSING_COUNT", 0);
int driftedCount = (Integer) globalMap.getOrDefault("DRIFTED_COUNT", 0);

globalMap.put("DRIFT_COUNT",   driftTotal);
globalMap.put("HAS_DRIFT",     driftTotal > 0);
globalMap.put("PHANTOM_COUNT", phantomCount);
globalMap.put("MISSING_COUNT", missingCount);
globalMap.put("DRIFTED_COUNT", driftedCount);

System.out.println("[RefreshMirror][MD5 Diff] Total drift: " + driftTotal);
System.out.println("  PHANTOM = " + phantomCount + "  MISSING = " + missingCount + "  DRIFTED = " + driftedCount);
```

---

### 5.7 `Job_02f_TargetedUpdateMirror` — Targeted MD5 Correction

**Purpose**: Only correct `MISSING` and `DRIFTED` rows in the mirror. `PHANTOM` rows go to the error log only.

```
[tDBInput: talend_drift_staging]
    → [tFilterRow: route by drift_type]
        ├── DRIFTED → [tDBRow: UPDATE mirror with Auth0 state + reset updated_at for re-push]
        ├── MISSING → [tDBRow: RESET updated_at to epoch for forced re-push on next daily sync]
        └── PHANTOM → [tDBOutput: INSERT into stg_auth0_sync_error_logs]
```

#### DRIFTED — Targeted Mirror Update

```sql
-- Update mirror to reflect actual Auth0 state.
-- Also reset md5_hash to NULL to force re-sync on next daily job
-- (next daily sync will compare LODS md5 vs NULL → always UPDATED → re-push LODS values)
UPDATE stg_auth0_sent_mirror
SET
    email      = ?,              -- Auth0's current email (from snapshot)
    md5_hash   = NULL,           -- ← force LODS values to re-push on next daily sync
    synced_at  = NOW() AT TIME ZONE 'UTC',
    updated_at = '1970-01-01T00:00:00+00'  -- epoch forces UPDATED delta on next run
WHERE userid = ?
```

#### MISSING — Reset for Forced Re-Push

```sql
-- Mirror says synced, but Auth0 doesn't have the user.
-- Reset updated_at to epoch so next daily diff picks it up as UPDATED.
UPDATE stg_auth0_sent_mirror
SET
    md5_hash   = NULL,           -- ← force re-detect as UPDATED on next daily diff
    updated_at = '1970-01-01T00:00:00+00',
    synced_at  = NOW() AT TIME ZONE 'UTC'
WHERE userid = ?
```

> [!IMPORTANT]
> Setting `md5_hash = NULL` in the mirror is the cleanest way to force the next daily sync to detect the row as `UPDATED`. The diff query `lods.md5_hash != mirror.md5_hash` will always be TRUE when `mirror.md5_hash IS NULL`, so the record is guaranteed to be re-pushed.

---

### 5.8 `Job_02g_SendDriftEmailSummary` — Drift Email

```java
// tJava: build drift email payload
String payload = "{"
    + "\"run_id\": \""                   + globalMap.get("REFRESH_RUN_ID") + "\","
    + "\"mode\": \"RefreshMirrorMode\","
    + "\"total_drift_detected\": "       + globalMap.get("DRIFT_COUNT") + ","
    + "\"phantom_count\": "              + globalMap.get("PHANTOM_COUNT") + ","
    + "\"missing_count\": "              + globalMap.get("MISSING_COUNT") + ","
    + "\"drifted_count\": "              + globalMap.get("DRIFTED_COUNT") + ","
    + "\"targeted_updates_applied\": "   + globalMap.get("TARGETED_UPDATE_COUNT") + ","
    + "\"note\": \"MISSING and DRIFTED records queued for correction in next Daily Sync.\","
    + "\"run_date\": \""                 + new java.util.Date() + "\""
    + "}";
globalMap.put("DRIFT_EMAIL_PAYLOAD", payload);
```

---

## 6. globalMap State Key Reference

| Key | Set By | Used By | Description |
|---|---|---|---|
| `RUN_ID` | `Job_01a` | All sub-jobs | Daily sync run identifier |
| `REFRESH_RUN_ID` | `Job_02a` | All sub-jobs | Refresh run identifier |
| `TOTAL_DELTA_ROWS` | `Job_01a` | `Job_01f` | Total rows in delta set |
| `TOTAL_CHUNKS` | `Job_01b` | `Job_01f` | Number of chunks posted |
| `TOTAL_SUCCESS_ROWS` | `Job_01e` | `Job_01f` | Successfully upserted to mirror |
| `TOTAL_ERROR_ROWS` | `Job_01d` | `Job_01f` | Rows in error log |
| `EXPORT_JOB_ID` | `Job_02a` | `Job_02b`, `Job_02c` | Auth0 export job ID |
| `SNAPSHOT_DOWNLOAD_URL` | `Job_02c` | `Job_02d` | Fresh 60-sec download link |
| `DRIFT_COUNT` | `Job_02e` | `Job_02_Main` | Total drift row count |
| `HAS_DRIFT` | `Job_02e` | `Job_02_Main` | Boolean branch condition |
| `PHANTOM_COUNT` | `Job_02e` | `Job_02g` | Count by drift type |
| `MISSING_COUNT` | `Job_02e` | `Job_02g` | Count by drift type |
| `DRIFTED_COUNT` | `Job_02e` | `Job_02g` | Count by drift type |
| `TARGETED_UPDATE_COUNT` | `Job_02f` | `Job_02g` | Mirror rows actually updated |

---

## 7. Component Quick Reference

| Talend Component | Role in This Pipeline |
|---|---|
| `tDBInput` | Execute MD5 diff queries, read staging tables |
| `tDBOutput` | Upsert mirror (with md5_hash), insert error logs |
| `tDBRow` | DDL/DML without row flow: TRUNCATE, UPDATE by PK |
| `tRESTClient` | All HTTP calls to Middle API |
| `tExtractJSONFields` | Parse `job_id`, `status`, `download_url` from responses |
| `tJavaFlex` | Chunking accumulator, NDJSON parser, MD5 builder |
| `tJava` | globalMap operations, timeout guards, branch logic |
| `tLoop` | Retry + polling loop |
| `tSleep` | Wait between poll intervals |
| `tFlowToIterate` | Convert batch → per-row iteration |
| `tFilterRow` | Route by `drift_type`, `change_type`, error status |
| `tMap` | Transform LODS schema → Auth0 JSON; map snapshot → staging |
| `tRunJob` | Sub-job orchestration in master job |
| `tLogCatcher` | Catch & route component-level errors |
| `tLogRow` | Console/file progress logging |

---

## 8. Verification Checklist

### MD5 Setup
- [ ] `md5_hash` column added to `mock_lods_users`, `stg_auth0_sent_mirror`, `stg_auth0_actual_snapshot`
- [ ] LODS trigger `trg_lods_compute_md5` fires on INSERT and UPDATE and produces correct hash
- [ ] MD5 formula is **identical** in LODS trigger and Talend snapshot tMap (same fields, same delimiter `|`, same COALESCE)
- [ ] Backfill UPDATE ran successfully on all existing rows in both tables

### Flow 01 — Daily Sync
- [ ] MD5 diff SQL correctly returns `NEW` (no mirror row), `UPDATED` (md5_hash differs), `DELETED` (status flag)
- [ ] NO full staging table load — diff runs directly via JOIN
- [ ] tMap correctly builds complete Auth0 JSON including `lods_md5` in `app_metadata`
- [ ] Chunking accumulator flushes both at `CHUNK_SIZE` and at end of stream (last partial chunk)
- [ ] Upsert to mirror writes `md5_hash` from LODS — not recomputed in Talend
- [ ] Failed rows are excluded from mirror upsert
- [ ] Email summary sent with correct totals

### Flow 02 — Refresh Mirror
- [ ] Snapshot load computes `md5_hash` using same formula as LODS (adjusted for Auth0 field names)
- [ ] MD5 reconcile diff correctly identifies PHANTOM / MISSING / DRIFTED
- [ ] DRIFTED rows: mirror `md5_hash` set to NULL + `updated_at` reset to epoch
- [ ] MISSING rows: mirror `md5_hash` set to NULL + `updated_at` reset to epoch
- [ ] PHANTOM rows: logged to error log only — not written to mirror
- [ ] 60-second download link renewed in dedicated `Job_02c` — never skipped
- [ ] Drift email sent only when `DRIFT_COUNT > 0`

