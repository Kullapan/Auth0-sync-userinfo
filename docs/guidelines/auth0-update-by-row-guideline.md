# Auth0 Row-by-Row User Sync Guideline
## Auth0 Hybrid ETL Pipeline — Row-by-Row Sync Architecture
> **Author**: Expert Identity Architect & Integration Engineer  
> **Last Updated**: 2026-07-11  
> **Status**: Active — Design & Implementation Guideline for Transactional Sync  
> **Location**: `docs/guidelines/auth0-update-by-row-guideline.md`  

---

This document outlines the architectural patterns, API specifications, and Talend ETL configurations required to implement **Row-by-Row User Synchronization** to Auth0.

This mode provides near-real-time synchronization, immediate E2E error feedback, and simplified pipeline state tracking for transactional integrations.

---

## 1. Core Row-by-Row Sync Principles

Before implementing the row-by-row flow, engineers must understand the core principles of this synchronization method:

* **API Endpoints**: Uses `POST /api/v2/users` (Create) or `PATCH /api/v2/users/{id}` (Update).
* **Execution Pattern**: Synchronous (Direct request $\rightarrow$ Immediate response).
* **Rate Limit Impact**: Consumes **1 Management API request per user sync**. Throttling and retry logic must be configured to respect Auth0 Management API limits.
* **Error Handling**: Immediate. Failures are captured and logged on the fly for each specific row.
* **Talend Complexity**: Low. Uses standard row loops, eliminating the need for polling loops, job status checks, and error file downloads.
* **Best Used For**: Real-time sync triggers, immediate data correction, and low-volume sync jobs.

---

## 2. Upstream Auth0 Management API Specs (Hop 4)

Row-by-row synchronization maps local records directly to Auth0 profile fields. The Middle API acts as a gateway proxy for these calls.

### 2.1. Update User (Existing Users)
* **HTTP Method**: `PATCH`
* **Upstream URL**: `https://{AUTH0_DOMAIN}/api/v2/users/{id}`
* **Headers**:
  * `Authorization: Bearer <token>`
  * `Content-Type: application/json`
* **Request Payload**:
  ```json
  {
    "email": "user1@example.com",
    "phone_number": "+66812345678",
    "given_name": "John",
    "family_name": "Doe",
    "name": "John Doe",
    "verify_email": false,
    "connection": "Username-Password-Authentication"
  }
  ```
* **Response (200 OK)**: Returns the complete updated user profile.

### 2.2. Create User (New Users)
* **HTTP Method**: `POST`
* **Upstream URL**: `https://{AUTH0_DOMAIN}/api/v2/users`
* **Request Payload**:
  ```json
  {
    "email": "user1@example.com",
    "phone_number": "+66812345678",
    "user_id": "lods_user_00001",
    "connection": "Username-Password-Authentication",
    "password": "GeneratedSecureRandomPassword123!",
    "given_name": "John",
    "family_name": "Doe",
    "name": "John Doe",
    "email_verified": true,
    "phone_verified": true
  }
  ```
* **Response (201 Created)**: Returns the newly created user profile.

---

## 3. Middle API Proxy Layer Design (Hop 3)

To insulate Talend from Auth0's identity-level details (such as determining if a user needs an insert vs. an update, or generating default secure passwords), the Middle API exposes a **Unified Row Sync Endpoint**.

```
+------------+               +--------------+               +-----------+
| Talend ETL | --(Sync row)-->|  Middle API  | --(PATCH)---->| Auth0 API |
| (Hop 2)    |               |  (Hop 3)     |               | (Hop 4)   |
+------------+               +--------------+               +-----------+
                                    |
                               (If 404 User Not Found)
                                    |
                                    v
                                 (POST)
```

### 3.1. Unified Sync Endpoint: `POST /api/v1/users/sync-row`

* **Request Headers**:
  * `Content-Type: application/json`
* **Request Body**:
  ```json
  {
    "user_id": "auth0|lods_user_00001",
    "email": "user1@example.com",
    "phone_number": "+66812345678",
    "given_name": "John",
    "family_name": "Doe",
    "name": "John Doe",
    "status": "active"
  }
  ```
* **Internal API Routing Logic**:
  1. The Middle API extracts the `user_id` from the payload.
  2. It attempts to call the Auth0 `PATCH /api/v2/users/{user_id}` endpoint.
  3. If Auth0 returns `200 OK`, the Middle API returns `200 OK` (with body `{"action": "update", "status": "success"}`).
  4. If Auth0 returns `404 Not Found` (meaning the user does not exist in Auth0 yet), the Middle API intercepts the 404 and falls back to calling `POST /api/v2/users` to create the user.
     - *Note*: It automatically generates a cryptographically secure random password for the creation payload to satisfy Auth0 requirements.
     - Returns `201 Created` (with body `{"action": "create", "status": "success"}`).
  5. If Auth0 returns `429 Too Many Requests`, the Middle API forwards the `429` status code and includes the original rate-limit headers:
     * `X-RateLimit-Limit`: Maximum requests allowed.
     * `X-RateLimit-Remaining`: Remaining requests.
     * `X-RateLimit-Reset`: Unix epoch time when the limit resets.

### 3.2. Mock Mode Simulation Engine (`MOCK_AUTH0=true`)

When operating in offline simulation mode, the Middle API must mock the transactional endpoint behavior realistically:

1. **Successful Execution**:
   - If the request body is valid, return `200 OK` (simulated update) or `201 Created` (simulated create based on a deterministic check).
2. **Deterministic Failures**:
   - **Validation Error (400)**: If `email` contains `@error.com`, return `400 Bad Request` with payload:
     ```json
     {
       "errorCode": "ERR_INVALID_EMAIL",
       "message": "The email format is invalid or blacklisted."
     }
     ```
   - **Rate Limiting (429)**: To allow Talend developers to test self-healing retry logic, if the client sends requests with a `user_id` ending in `_429` or if the rate of incoming requests exceeds **5 requests per second**, return `429 Too Many Requests` with headers:
     * `Retry-After`: `2` (seconds)
     * `X-RateLimit-Reset`: Current time + 2 seconds.

---

## 4. Talend ETL Layer Design (Hop 2)

### 4.1. The Row-by-Row Sync Flow

In contrast to the bulk flow, the row-by-row job retrieves the target delta, loops over each record, calls the Middle API, and updates the local databases dynamically.

```mermaid
graph TD
    A[Start Job] --> B[Job_FetchDelta: Extract LODS and compute MD5 Diff]
    B --> C[tFlowToIterate: Loop over each changed record]
    C --> D[tRESTClient: POST /api/v1/users/sync-row]
    D --> E{Response Status?}
    
    E -- 200 / 201 Success --> F[tDBRow: Upsert success to stg_auth0_sent_mirror]
    E -- 429 Too Many Requests --> G[tLoop/tSleep: Wait & Retry]
    E -- 400 / 500 Failure --> H[tDBRow: Insert row failure to stg_auth0_sync_error_logs]
    
    F --> I[Next Row]
    H --> I
    G --> D
```

### 4.2. Database Logging Integration

* **Mirror Updates**: On a successful sync, immediately execute a SQL query on the Mirror DB:
  ```sql
  INSERT INTO stg_auth0_sent_mirror (
      userid, email, mobileno, firstname, lastname, status, updated_at, synced_at, sync_job_id
  ) VALUES (
      ?, ?, ?, ?, ?, ?, ?, NOW(), 'row-by-row'
  )
  ON CONFLICT (userid) DO UPDATE SET
      email      = EXCLUDED.email,
      mobileno   = EXCLUDED.mobileno,
      firstname  = EXCLUDED.firstname,
      lastname   = EXCLUDED.lastname,
      status     = EXCLUDED.status,
      updated_at = EXCLUDED.updated_at,
      synced_at  = NOW(),
      sync_job_id = 'row-by-row';
  ```
  *(Note: `sync_job_id` is set to `'row-by-row'` to easily distinguish transactional syncs from batch jobs).*

* **Error Logging**: If the request fails, log the failure directly to `stg_auth0_sync_error_logs`:
  ```sql
  INSERT INTO stg_auth0_sync_error_logs (
      job_id, userid, email, error_code, error_message, raw_payload, chunk_index, created_at
  ) VALUES (
      'row-by-row-' || CURRENT_DATE, ?, ?, ?, ?, ?::jsonb, 0, NOW()
  );
  ```

---

## 5. Step-by-Step Talend Studio Configuration

### 5.1. Job Structure Design
In Talend Studio, create a job named `Job_01_RowByRowSync_Main`. This job is designed with **two sequential subjobs** connected by an `OnSubjobOk` trigger:

```
[Subjob 1: Extract & Land]
tDBConnection_LODS (Read source)
     |
  (OnSubjobOk)
     v
tDBConnection_Mirror (Write local)
     |
  (OnSubjobOk)
     v
tDBRow_Truncate (Truncate stg_lods_landing on Mirror DB)
     |
  (OnSubjobOk)
     v
tDBInput_LODS (SELECT with PostgreSQL MD5 computation)
     |
     v (row1)
tDBOutput_Landing (INSERT into stg_lods_landing on Mirror DB)
     |
  (OnSubjobOk)
     v
[Subjob 2: Reconcile & Push Row-by-Row]
tDBInput_Diff (Compute MD5 Diff)
     |
     v (row2)
tFlowToIterate
     |
     v (Iterate)
tLoop (Retry Loop)
     |
     v (Iterate)
tRESTClient (POST /api/v1/users/sync-row)
     |
  +--+--+ (Status Evaluation & Routing)
  |     |
  v     v
[Success Path]  [Failure Path]
  |     |
  |     +--> tExtractJSONFields_Error --> tMap_Error --> tDBOutput_Error (stg_auth0_sync_error_logs)
  v
tMap_Mirror --> tDBOutput_Mirror (stg_auth0_sent_mirror)
```

---

### 5.2. Subjob 1 Component Configuration (Extract & Land)

The landing phase ensures a complete, local copy of LODS is stored inside the Mirror DB before diffing.

#### 1. `tDBConnection_LODS` & `tDBConnection_Mirror`
* **Purpose**: Establish independent connection pools to the source LODS Database and working Mirror Database.
* **Database Type**: PostgreSQL.

#### 2. `tDBRow_Truncate`
* **Connection**: `Conn_Mirror_DB`
* **SQL Query**:
  ```sql
  TRUNCATE TABLE stg_lods_landing;
  ```
* **Purpose**: Performs a high-speed truncate to prepare the landing table for a fresh state snapshot.

#### 3. `tDBInput_LODS`
* **Connection**: `Conn_LODS_DB`
* **SQL Query**: Reads the source user list and computes the `md5_hash` using PostgreSQL's native `MD5()` function (Database Pushdown). This is highly optimized and avoids JVM overhead in Talend.
  ```sql
  SELECT 
      userid, 
      email, 
      mobileno, 
      firstname, 
      lastname, 
      status, 
      updated_at, 
      created_at,
      MD5(
          userid::text            || '|' ||
          email                   || '|' ||
          COALESCE(mobileno, '')  || '|' ||
          firstname               || '|' ||
          lastname
      ) AS md5_hash
  FROM mock_lods_users;
  ```
* **Schema Mapping**:
  * `userid` (UUID / String)
  * `email` (String)
  * `mobileno` (String)
  * `firstname` (String)
  * `lastname` (String)
  * `status` (String)
  * `updated_at` (Date / Timestamp)
  * `created_at` (Date / Timestamp)
  * `md5_hash` (String, length=32)

#### 4. `tDBOutput_Landing`
* **Connection**: `Conn_Mirror_DB`
* **Target Table**: `stg_lods_landing`
* **Action on Data**: `Insert`
* **Advanced Settings**: Configure **Use Batch Size** to `1000` to maximize ingestion throughput.

---

### 5.3. Subjob 2 Component Configuration (Reconcile & Push Row-by-Row)

Once data is local, the job diffs the tables, iterates through changed rows, and executes row-by-row updates.

#### 1. `tDBInput_Diff`
* **Connection**: `Conn_Mirror_DB`
* **SQL Query**: Runs the MD5 difference query locally within the Mirror DB by comparing pre-computed hashes in `stg_lods_landing` vs `stg_auth0_sent_mirror`.
  ```sql
  SELECT 
      l.userid,
      l.email,
      l.mobileno,
      l.firstname,
      l.lastname,
      l.status,
      l.updated_at,
      l.md5_hash
  FROM stg_lods_landing l
  LEFT JOIN stg_auth0_sent_mirror m ON l.userid::uuid = m.userid
  WHERE m.userid IS NULL OR l.md5_hash != m.md5_hash;
  ```

#### 2. `tFlowToIterate`
* **Purpose**: Evaluates incoming data stream rows and pushes their columns into Talend’s global context memory.
* **Global Key Map**:
  * `"row2.userid"` $\rightarrow$ `row2.userid`
  * `"row2.email"` $\rightarrow$ `row2.email`
  * `"row2.mobileno"` $\rightarrow$ `row2.mobileno`
  * `"row2.firstname"` $\rightarrow$ `row2.firstname`
  * `"row2.lastname"` $\rightarrow$ `row2.lastname`
  * `"row2.status"` $\rightarrow$ `row2.status`
  * `"row2.updated_at"` $\rightarrow$ `row2.updated_at`
  * `"row2.md5_hash"` $\rightarrow$ `row2.md5_hash`

#### 3. `tLoop` (Retry Loop)
* **Loop Type**: `For`
* **From**: `1`
* **To**: `context.max_retries` (Default: `3`)
* **Step**: `1`
* **Purpose**: Coordinates request retries specifically to handle temporary rate limits (`429`).

#### 4. `tRESTClient`
* **URL**: `context.middle_api_url` (e.g. `"http://localhost:8080/api/v1"`)
* **Relative Path**: `"/users/sync-row"`
* **HTTP Method**: `POST`
* **Headers**:
  * `Content-Type`: `"application/json"`
  * `Accept`: `"application/json"`
* **Body**:
  ```java
  "{\n" +
  "  \"user_id\": \"auth0|" + ((String)globalMap.get("row2.userid")) + "\",\n" +
  "  \"email\": \"" + ((String)globalMap.get("row2.email")) + "\",\n" +
  "  \"phone_number\": \"" + ((String)globalMap.get("row2.mobileno")) + "\",\n" +
  "  \"given_name\": \"" + ((String)globalMap.get("row2.firstname")) + "\",\n" +
  "  \"family_name\": \"" + ((String)globalMap.get("row2.lastname")) + "\",\n" +
  "  \"name\": \"" + ((String)globalMap.get("row2.firstname")) + " " + ((String)globalMap.get("row2.lastname")) + "\",\n" +
  "  \"status\": \"" + ((String)globalMap.get("row2.status")) + "\"\n" +
  "}"
  ```

#### 5. Rate Limit Evaluator (`tJavaFlex` or `tJava` inside the loop)
Evaluates `tRESTClient` response:
* **Java Logic**:
  ```java
  Integer statusCode = (Integer)globalMap.get("tRESTClient_1_STATUS_CODE");
  if (statusCode == 429) {
      // Exponential Backoff Sleep: wait = (2^attempt) * 1000 ms
      Integer currentIteration = (Integer)globalMap.get("tLoop_1_CURRENT_VALUE");
      int waitMs = (int) Math.pow(2, currentIteration) * 1000;
      System.out.println("Rate limited (429). Retrying in " + waitMs + " ms...");
      Thread.sleep(waitMs);
  } else {
      // Success (200/201) or standard error (400/404/500): Break retry loop
      globalMap.put("break_loop", true);
  }
  ```

#### 6. Success Path: `tMap_Mirror` & `tDBOutput_Mirror`

* **Prerequisite**: Ensure that **Die on error** is unchecked in `tRESTClient`. This keeps the Talend job alive to route and process HTTP status codes dynamically.
* **Routing Condition**: Configure the link from `tRESTClient` to `tMap_Mirror` to execute only if the status code is a success (200 or 201). In Talend, connect the `Response` output flow to `tMap_Mirror`.
* **tMap_Mirror Configuration**:
  Since `tRESTClient` operates within a row-by-row iterate loop, it does not pass the original database row schema downstream. You must extract the user columns stored in Talend's `globalMap` and map them to the `stg_auth0_sent_mirror` target schema.
  
  Set the output columns in `tMap_Mirror` to the following Java expressions:
  
  | Target Column | Java Mapping Expression | Java Type |
  |---|---|---|
  | `userid` | `java.util.UUID.fromString((String)globalMap.get("row2.userid"))` | `java.util.UUID` |
  | `email` | `(String)globalMap.get("row2.email")` | `String` |
  | `mobileno` | `(String)globalMap.get("row2.mobileno")` | `String` |
  | `firstname` | `(String)globalMap.get("row2.firstname")` | `String` |
  | `lastname` | `(String)globalMap.get("row2.lastname")` | `String` |
  | `status` | `(String)globalMap.get("row2.status")` | `String` |
  | `updated_at` | `(java.util.Date)globalMap.get("row2.updated_at")` | `java.util.Date` |
  | `created_at` | `(java.util.Date)globalMap.get("row2.created_at")` | `java.util.Date` |
  | `md5_hash` | `(String)globalMap.get("row2.md5_hash")` | `String` |
  | `synced_at` | `TalendDate.getCurrentDate()` | `java.util.Date` |
  | `sync_job_id` | `"row-by-row"` | `String` |

* **tDBOutput_Mirror Configuration**:
  * **Connection**: `Conn_Mirror_DB`
  * **Table**: `"stg_auth0_sent_mirror"`
  * **Action on Data**: `Insert or Update` (performs the ON CONFLICT upsert internally).
  * **Alternative SQL execution**: If configuring a raw SQL update via `tDBRow`, use this statement:
    ```sql
    INSERT INTO stg_auth0_sent_mirror (
        userid, email, mobileno, firstname, lastname, status, updated_at, md5_hash, synced_at, sync_job_id
    ) VALUES (
        ?::uuid, ?, ?, ?, ?, ?, ?, ?, NOW(), 'row-by-row'
    )
    ON CONFLICT (userid) DO UPDATE SET
        email      = EXCLUDED.email,
        mobileno   = EXCLUDED.mobileno,
        firstname  = EXCLUDED.firstname,
        lastname   = EXCLUDED.lastname,
        status     = EXCLUDED.status,
        updated_at = EXCLUDED.updated_at,
        md5_hash   = EXCLUDED.md5_hash,
        synced_at  = NOW(),
        sync_job_id = 'row-by-row';
    ```

---

#### 7. Failure Path: `tExtractJSONFields_Error` $\rightarrow$ `tMap_Error` $\rightarrow$ `tDBOutput_Error`

* **Routing Condition**: Connect the `Fault` output flow of `tRESTClient` to `tExtractJSONFields_Error`. Configure the trigger link to execute only if:
  `(Integer)globalMap.get("tRESTClient_1_STATUS_CODE") >= 400 && (Integer)globalMap.get("tRESTClient_1_STATUS_CODE") != 429`
  *(This avoids logging temporary 429 rate limits to the error log, allowing the retry loop to resolve them).*
  
* **tExtractJSONFields_Error Configuration**:
  This component parses the raw JSON error string returned by the Middle API to extract error specifics.
  * **JSON Field**: Select `faultString` from the incoming schema (this contains the HTTP response body).
  * **Read By**: `JsonPath`
  * **JSON Path Loop Query**: `"$"`
  * **Mapping Table**:
    * **Column**: `errorCode` $\rightarrow$ **JSON Path**: `"$.errorCode"`
    * **Column**: `message` $\rightarrow$ **JSON Path**: `"$.message"`

* **tMap_Error Configuration**:
  Combines the parsed API error fields with the user identity context from the global map to structure the database log entry.
  
  Set the output columns in `tMap_Error` to the following Java expressions:
  
  | Target Column | Java Mapping Expression | Java Type |
  |---|---|---|
  | `job_id` | `"row-by-row-" + TalendDate.getDate("yyyy-MM-dd")` | `String` |
  | `userid` | `(String)globalMap.get("row2.userid")` | `String` |
  | `email` | `(String)globalMap.get("row2.email")` | `String` |
  | `error_code` | `row5.errorCode` *(from tExtractJSONFields)* | `String` |
  | `error_message`| `row5.message` *(from tExtractJSONFields)* | `String` |
  | `raw_payload` | `row4.faultString` *(saves the full JSON error response)*| `String` (JSON type in DB) |
  | `chunk_index` | `0` | `Integer` |
  | `created_at` | `TalendDate.getCurrentDate()` | `java.util.Date` |

* **tDBOutput_Error Configuration**:
  * **Connection**: `Conn_Mirror_DB`
  * **Table**: `"stg_auth0_sync_error_logs"`
  * **Action on Data**: `Insert`
  * **Alternative SQL execution**: If executing via `tDBRow`, use this statement:
    ```sql
    INSERT INTO stg_auth0_sync_error_logs (
        job_id, userid, email, error_code, error_message, raw_payload, chunk_index, created_at
    ) VALUES (
        ?, ?, ?, ?, ?, ?::jsonb, 0, NOW()
    );
    ```

---

## 6. Rate Limit Preservation & Safety Best Practices

1. **Controlled Throttling**: Even if rate limits are not exceeded, it is highly recommended to add a static sleep of `50ms` to `100ms` between iterations using a `tSleep` component at the end of the loop. This preserves Auth0's rate limit runway for live applications.
2. **Retry Limitation**: Ensure `context.max_retries` is capped at `3` to `5` to prevent endless retry loops on permanent error responses.

---

## 7. Performance & Scaling Analysis (200,000 Row Daily Ingestion)

When running a daily extraction of **200,000 records**, you must analyze the performance impact of each stage of the pipeline to avoid bottlenecks.

### 7.1. In-Memory Hashing (`tMap_MD5`)
* **Is there a CPU Bottleneck?** **No.** Java's MD5 implementation (via `org.apache.commons.codec.digest.DigestUtils`) is extremely fast. Processing 200,000 rows in memory takes **less than 150 milliseconds** on standard JVM runtimes. It is CPU-bound, in-memory, and will not cause performance issues.
* **Alternative (DB Pushdown)**: If you want to conserve JVM memory and CPU cycles entirely, and the source database is PostgreSQL, you can compute the MD5 in the SQL SELECT query directly:
  ```sql
  SELECT 
      userid, email, mobileno, firstname, lastname, status, updated_at, created_at,
      MD5(userid::text || '|' || email || '|' || COALESCE(mobileno,'') || '|' || firstname || '|' || lastname) AS md5_hash
  FROM mock_lods_users;
  ```

### 7.2. Landing Ingestion (`tDBOutput_Landing`)
* **The Actual Bottleneck**: The primary bottleneck in Subjob 1 is network latency and write I/O on the Mirror DB.
* **Optimization**:
  * Ensure `tDBOutput_Landing` is configured to use **Batch Insert** (Batch Size: `1000` to `5000`).
  * Ensure the connection is committed once at the end of the subjob or every `10000` rows.
  * Loading 200,000 rows locally via batching should complete in **3 to 5 seconds**.

### 7.3. Sync Phase (Row-by-Row API Ingestion Warning)
* **The Critical Bottleneck**: While computing MD5 and landing 200,000 rows is extremely fast (under 5 seconds), **syncing 200,000 rows row-by-row to Auth0 sequentially is extremely slow and must be avoided**.
* **Sequential Latency Math**: If 200,000 rows are drifted/updated and you attempt to sync them sequentially at an Auth0 rate limit of 10 requests per second:
  $$\text{Execution Time} = \frac{200,000 \text{ requests}}{10 \text{ req/sec}} = 20,000 \text{ seconds} \approx \mathbf{5.5 \text{ hours}}$$
* **Architectural Strategy**:
  1. The 200,000 rows are loaded to the local landing table to perform the MD5 diff comparison.
  2. The diff query will return only the **changed (drifted) records** (which must be kept low, e.g. $< 100$ rows per day, for this row-by-row integration).
  3. If the diff count is small ($< 100$ rows), the row-by-row sync runs immediately and completes in seconds.
  4. If a large-scale data change is expected (e.g., a batch update to thousands of records in LODS), the updates should be metered/throttled or broken into smaller daily cohorts to prevent hitting Auth0 Management API rate limits.


