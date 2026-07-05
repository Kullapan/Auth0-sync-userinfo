# API Specification: Local Middle API & Auth0 Management API

This document provides a comprehensive technical specification for the **Hop 3 Middle API Layer** (Kotlin + Spring Boot) and its upstream integration with the **Auth0 Management API v2**. It serves as the single source of truth for developing, testing, and verifying the incremental user synchronization and self-healing engine.

---

## 1. Architectural Role & Execution Flow

The Middle API acts as a rate-limiting buffer, security gateway, and simulation boundary between the local Talend ETL jobs (Hop 2) and the real Auth0 SaaS environment (Hop 4).

### Key Architectural Responsibilities
1. **Rate Limit Preservation**: Wraps Auth0 bulk job submissions. Auth0 enforces strict rate limits on transactional user creation (e.g., 2-10 requests/sec depending on tier), but allows bulk import/export jobs which can process up to 500,000 users per execution.
2. **Access Token Caching**: Obtains and caches the OAuth2 client credentials token, auto-renewing only when close to expiration (30 seconds buffer).
3. **Simulation Separation**: Under `MOCK_AUTH0=true`, the API functions completely offline, mocking all Auth0 endpoints with progress states and error profiles.
4. **Link Renewal**: Renews export links on-demand with a 60-second TTL immediately prior to downloading to avoid download expiry.
5. **Notification Delivery**: Standardizes E2E synchronization reports into HTML format and writes them to a console/log gateway.

---

## 2. Configuration & Runtime Environment

The API is configured via environment variables or `application.yml` properties:

| YAML Property | Environment Variable | Default Value | Description |
| :--- | :--- | :--- | :--- |
| `server.port` | `PORT` | `8080` | Port on which the Middle API runs |
| `mock.auth0` | `MOCK_AUTH0` | `false` | Enables offline simulation of Auth0 Management API |
| `auth0.domain` | `AUTH0_DOMAIN` | `your-tenant.auth0.com` | Live Auth0 tenant domain |
| `auth0.client-id` | `AUTH0_CLIENT_ID` | `your-client-id` | Auth0 M2M Client ID |
| `auth0.client-secret`| `AUTH0_CLIENT_SECRET` | `your-client-secret` | Auth0 M2M Client Secret |
| `auth0.audience` | `AUTH0_AUDIENCE` | `https://.../api/v2/` | Auth0 Management API v2 Audience |
| `auth0.management-api-base-url` | `AUTH0_MANAGEMENT_API_BASE_URL` | `https://your-tenant.auth0.com` | Auth0 Management Base URL |
| `email.log.path` | `EMAIL_LOG_PATH` | `./email-notifications.log` | Path for the file-based mock email logger |

---

## 3. Auth0 Authentication & Token Caching

To communicate with the Auth0 Management API, the Middle API uses the **OAuth 2.0 Client Credentials Grant**.

### Auth0 Token Endpoint
* **URL**: `POST https://{AUTH0_DOMAIN}/oauth/token`
* **Content-Type**: `application/json`
* **Request Payload**:
  ```json
  {
    "grant_type": "client_credentials",
    "client_id": "YOUR_CLIENT_ID",
    "client_secret": "YOUR_CLIENT_SECRET",
    "audience": "https://YOUR_TENANT.auth0.com/api/v2/"
  }
  ```
* **Response Payload**:
  ```json
  {
    "access_token": "eyJhbGciOi...",
    "expires_in": 86400,
    "token_type": "Bearer"
  }
  ```

### Cache & Renewal Strategy
* **Storage**: In-memory variable `tokenCache` containing `token: String` and `expiresAt: Instant`.
* **Strategy**: Every outbound Auth0 request calls `getManagementToken()`.
  1. Checks if `tokenCache` is non-null.
  2. If `Instant.now() < expiresAt - 30 seconds`, returns the cached token.
  3. Otherwise, requests a new token from `/oauth/token` and updates the cache.
* **Mock Mode (`MOCK_AUTH0=true`)**: Bypasses the network request entirely, immediately returning `mock_mgmt_token_{UUID}`.

---

## 4. Local Middle API Specifications (Hop 3)

All Local API endpoints are prefixed with `/api/v1`.

### 4.1. Submit Bulk Import Job
Accepts a JSON array of user records and initiates a bulk import job.

* **Endpoint**: `POST /api/v1/users/sync-incremental`
* **Accepts**: `application/json`
* **Headers**:
  * `Content-Type: application/json`
* **Request Schema**:
  ```json
  {
    "users": [
      {
        "user_id": "auth0|lods_user_00001",
        "email": "user1@example.com",
        "phone_number": "+66812345678",
        "given_name": "John",
        "family_name": "Doe",
        "name": "John Doe",
        "email_verified": true,
        "phone_verified": true
      }
    ]
  }
  ```
* **Response (Accepted - 202)**:
  ```json
  {
    "jobId": "job_0000000000000001",
    "status": "pending",
    "totalRecords": 1
  }
  ```
* **Response (Bad Request - 400)**: Sent if the `users` list is empty or invalid.

---

### 4.2. Get Job Status
Polls the status of an active user import or export job.

* **Endpoint**: `GET /api/v1/jobs/{jobId}/status`
* **Headers**: None required.
* **Path Parameters**:
  * `jobId` (string, required): The ID of the import/export job.
* **Response (OK - 200)**:
  ```json
  {
    "jobId": "job_0000000000000001",
    "status": "completed",
    "summary": {
      "total": 1,
      "processed": 1,
      "failed": 0
    }
  }
  ```
  * **Possible status values**: `queued`, `pending`, `processing`, `completed`, `failed`.

---

### 4.3. Get Import Job Errors
Retrieves the list of failed records and their corresponding error details for a completed import job.

* **Endpoint**: `GET /api/v1/jobs/{jobId}/errors`
* **Headers**: None required.
* **Path Parameters**:
  * `jobId` (string, required): The completed job ID.
* **Response (OK - 200)**:
  ```json
  [
    {
      "userId": "auth0|lods_user_00001",
      "email": "user1@example.com",
      "errorCode": "ERR_DUPLICATE_EMAIL",
      "message": "User already exists with this email address in the connection."
    }
  ]
  ```

---

### 4.4. Trigger Export Snapshot
Triggers a full user snapshot export job in Auth0 to enable mirror reconciliation.

* **Endpoint**: `GET /api/v1/users/export-snapshot`
* **Headers**: None required.
* **Response (Accepted - 202)**:
  ```json
  {
    "jobId": "job_export_000001",
    "status": "pending",
    "message": "Export job queued successfully"
  }
  ```

---

### 4.5. Request Fresh Download Link
Requests a fresh, short-lived (60-second TTL) URL to download the export file. Per security requirements, this must be called immediately prior to download.

* **Endpoint**: `GET /api/v1/jobs/{jobId}/download-link`
* **Headers**: None required.
* **Path Parameters**:
  * `jobId` (string, required): The completed export job ID.
* **Response (OK - 200)**:
  ```json
  {
    "jobId": "job_export_000001",
    "downloadUrl": "https://tenant-exports.s3.amazonaws.com/job_export_000001.json.gz?AWSAccessKeyId=...",
    "expiresAt": "2026-07-05T08:50:00Z"
  }
  ```

---

### 4.6. Direct Streaming Download
Downloads and streams the user export snapshot directly back to the client as a gzipped file attachment (`application/octet-stream`). This avoids complex client-side download logic and DNS resolution problems during mock execution.

* **Endpoint**: `GET /api/v1/jobs/{jobId}/download`
* **Headers**: None required.
* **Path Parameters**:
  * `jobId` (string, required): The completed export job ID.
* **Response (OK - 200)**:
  * **Content-Type**: `application/octet-stream`
  * **Content-Disposition**: `attachment; filename="users-export-{jobId}.json.gz"`
  * **Payload**: Raw binary stream of the Gzipped Newline-Delimited JSON (NDJSON) user records.

---

### 4.7. Deliver E2E Run Email Summary
Accepts a sync run summary payload and logs an HTML email layout. No SMTP is utilized; the HTML is logged to console and appended to a local file.

* **Endpoint**: `POST /api/v1/notifications/email-summary`
* **Headers**:
  * `Content-Type: application/json`
* **Request Schema**:
  ```json
  {
    "totalSynced": 19500,
    "totalErrors": 2,
    "durationSeconds": 45,
    "chunksProcessed": 1,
    "errorDetails": [
      {
        "userId": "auth0|lods_user_00001",
        "email": "user1@example.com",
        "errorCode": "ERR_DUPLICATE_EMAIL",
        "message": "User already exists with this email address."
      }
    ]
  }
  ```
* **Response (OK - 200)**:
  ```json
  {
    "sent": true,
    "logPath": "/app/email-notifications.log"
  }
  ```

---

## 5. Auth0 Management API v2 Specifications

When the Middle API operates in `MOCK_AUTH0=false`, it delegates all calls to the following real Auth0 endpoints:

### 5.1. Bulk User Import Job
Submits a user import payload. Auth0 processes this asynchronously.

* **Endpoint**: `POST /api/v2/jobs/users-imports`
* **Headers**:
  * `Authorization: Bearer <token>`
  * `Content-Type: multipart/form-data`
* **Multipart Form Fields**:
  * `users`: File payload containing users in **NDJSON** (Newline Delimited JSON) format.
  * `connection_id`: Target database connection name (e.g. `Username-Password-Authentication`).
  * `upsert`: `true` (overwrites existing user records with matching email or user_id).
  * `send_completion_email`: `false` (suppresses default Auth0 admin emails).
* **NDJSON Formatting Example**:
  ```json
  {"user_id":"auth0|lods_1","email":"user1@test.com","name":"John Doe","given_name":"John","family_name":"Doe","phone_number":"+66812345678"}
  {"user_id":"auth0|lods_2","email":"user2@test.com","name":"Jane Doe","given_name":"Jane","family_name":"Doe"}
  ```
* **Auth0 Response**:
  ```json
  {
    "id": "job_import_0001",
    "status": "pending",
    "type": "users_import",
    "connection_id": "Username-Password-Authentication",
    "created_at": "2026-07-05T08:45:00.000Z"
  }
  ```

---

### 5.2. Fetch Job Details (Import & Export Status)
Polls metadata of a specific asynchronous job.

* **Endpoint**: `GET /api/v2/jobs/{id}`
* **Headers**:
  * `Authorization: Bearer <token>`
* **Auth0 Response (Import Job)**:
  ```json
  {
    "id": "job_import_0001",
    "status": "completed",
    "type": "users_import",
    "created_at": "2026-07-05T08:45:00.000Z",
    "summary": {
      "failed": 0,
      "inserted": 1,
      "total": 1
    }
  }
  ```
* **Auth0 Response (Export Job)**:
  ```json
  {
    "id": "job_export_0001",
    "status": "completed",
    "type": "users_export",
    "created_at": "2026-07-05T08:46:00.000Z",
    "location": "https://tenant-exports.s3.amazonaws.com/job_export_0001.json.gz?Signature=..."
  }
  ```

---

### 5.3. Fetch Import Job Errors
Retrieves individual row-level compilation and upsert failures.

* **Endpoint**: `GET /api/v2/jobs/{id}/errors`
* **Headers**:
  * `Authorization: Bearer <token>`
* **Auth0 Response**:
  ```json
  [
    {
      "code": "ERR_DUPLICATE_EMAIL",
      "message": "User already exists with this email address in the connection.",
      "user": {
        "user_id": "auth0|lods_1",
        "email": "user1@test.com"
      }
    }
  ]
  ```

---

### 5.4. Trigger User Export Job
Requests a background export file containing selected fields for all users.

* **Endpoint**: `POST /api/v2/jobs/users-exports`
* **Headers**:
  * `Authorization: Bearer <token>`
  * `Content-Type: application/json`
* **Request Payload**:
  ```json
  {
    "format": "json",
    "limit": 500000,
    "fields": [
      {"name": "user_id"},
      {"name": "email"},
      {"name": "name"},
      {"name": "given_name"},
      {"name": "family_name"},
      {"name": "phone_number"},
      {"name": "updated_at"},
      {"name": "created_at"}
    ]
  }
  ```
* **Auth0 Response**:
  ```json
  {
    "id": "job_export_0001",
    "status": "pending",
    "type": "users_export",
    "created_at": "2026-07-05T08:46:00.000Z"
  }
  ```

---

## 6. Mock Mode Simulation Engine (`MOCK_AUTH0=true`)

When offline mode is active, the Middle API simulates the Auth0 Management API entirely in memory using a `ConcurrentHashMap` database (`jobStore`).

### Simulation Behaviors
1. **Asynchronous Processing State Transition**:
   * Jobs start with `status = "queued"` or `"pending"`.
   * For every status check poll request on `GET /api/v1/jobs/{jobId}/status`, the `pollCount` is incremented.
   * Progress percent is computed as `min(polls * 10, 100)`.
   * The status transitions to `processing` (progress < 100%) and then `completed` (progress == 100%).
2. **Deterministic Error Profiles**:
   * Bulk imports automatically generate a **2% failure rate** from the submitted payload size (rounded up, min 0).
   * The last 2% of the submitted user array are flagged as failures.
   * Failures are seeded with the error code `ERR_DUPLICATE_EMAIL` and message `"User already exists with this email address in the connection."` in the job error store.
   * When `status = "completed"`, `failed` count matches the size of these simulated error details.
3. **Synthetic Links**:
   * Export jobs return a mock AWS S3 presigned URL with an expiry time of 60 seconds from the request time:
     `https://mock-storage.auth0.com/exports/{jobId}/users-export.json.gz?token={UUID}&expires={EPOCH_TIMESTAMP}`
