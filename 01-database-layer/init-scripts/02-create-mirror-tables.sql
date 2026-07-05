-- =============================================================================
-- File   : 02-create-mirror-tables.sql
-- Layer  : Hop 1 – Database Layer
-- Purpose: Create the two staging / mirror tables used by the ETL pipeline:
--
--   1. stg_auth0_sent_mirror    – authoritative record of every user row that
--                                 has been successfully upserted into Auth0.
--                                 Used as the left-hand side of the daily SQL
--                                 Diff that produces the incremental delta.
--
--   2. stg_auth0_actual_snapshot – raw dump of the Auth0 user-export job.
--                                  Used during the Refresh Mirror / Self-Heal
--                                  mode to detect drift between Auth0 state and
--                                  the local Mirror table.
-- =============================================================================

-- =============================================================================
-- 1. stg_auth0_sent_mirror
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg_auth0_sent_mirror (
    userid       UUID            NOT NULL,
    email        VARCHAR(255)    NOT NULL,
    mobileno     VARCHAR(20),
    firstname    VARCHAR(100)    NOT NULL,
    lastname     VARCHAR(100)    NOT NULL,
    status       VARCHAR(20)     NOT NULL DEFAULT 'active'
                     CONSTRAINT chk_mirror_status CHECK (status IN ('active', 'inactive', 'deleted')),
    updated_at   TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    created_at   TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    -- Sync-specific metadata columns (not present in LODS)
    synced_at    TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    sync_job_id  VARCHAR(100),

    CONSTRAINT pk_stg_auth0_sent_mirror PRIMARY KEY (userid),
    CONSTRAINT uq_mirror_email UNIQUE (email)
);

-- ---------------------------------------------------------------------------
-- Table comment
-- ---------------------------------------------------------------------------
COMMENT ON TABLE stg_auth0_sent_mirror IS
    'Mirror / tracking table that holds an exact copy of every user record '
    'that has been successfully synchronised to Auth0. '
    'The ETL pipeline computes the daily incremental delta by running a '
    'SQL Diff (EXCEPT / MINUS) between mock_lods_users and this table. '
    'Only successfully delivered records are upserted here; failed rows '
    'are captured in stg_auth0_sync_error_logs instead. '
    'During Refresh Mirror (Self-Heal) mode this table is reconciled '
    'against stg_auth0_actual_snapshot to correct any drift.';

-- ---------------------------------------------------------------------------
-- Column comments – stg_auth0_sent_mirror
-- ---------------------------------------------------------------------------
COMMENT ON COLUMN stg_auth0_sent_mirror.userid IS
    'UUID primary key, copied directly from mock_lods_users.userid. '
    'Used as the join key in the SQL Diff and drift-detection queries.';

COMMENT ON COLUMN stg_auth0_sent_mirror.email IS
    'User e-mail address as it was successfully sent to Auth0. '
    'Unique; acts as the natural business key for Auth0 upsert operations.';

COMMENT ON COLUMN stg_auth0_sent_mirror.mobileno IS
    'Mobile / phone number copied from LODS at the time of the sync.';

COMMENT ON COLUMN stg_auth0_sent_mirror.firstname IS
    'User given name as sent to Auth0.';

COMMENT ON COLUMN stg_auth0_sent_mirror.lastname IS
    'User family name as sent to Auth0.';

COMMENT ON COLUMN stg_auth0_sent_mirror.status IS
    'Lifecycle status of the record at the time it was last synced. '
    'Allowed values mirror mock_lods_users.status: active, inactive, deleted.';

COMMENT ON COLUMN stg_auth0_sent_mirror.updated_at IS
    'The updated_at value from mock_lods_users at the time of the last '
    'successful sync. Used for high-water mark comparisons during diff.';

COMMENT ON COLUMN stg_auth0_sent_mirror.created_at IS
    'The created_at value from mock_lods_users at the time of the last '
    'successful sync.';

COMMENT ON COLUMN stg_auth0_sent_mirror.synced_at IS
    'Wall-clock timestamp of when this row was last upserted into this '
    'Mirror table. Set to NOW() by the ETL upsert statement after a '
    'successful Auth0 import job completes.';

COMMENT ON COLUMN stg_auth0_sent_mirror.sync_job_id IS
    'Auth0 import job ID (returned by POST /api/v2/jobs/users-imports) '
    'that successfully processed this user record. Useful for tracing a '
    'record back to a specific bulk import job in Auth0 audit logs.';

-- ---------------------------------------------------------------------------
-- Indexes – stg_auth0_sent_mirror
-- ---------------------------------------------------------------------------

CREATE INDEX IF NOT EXISTS idx_mirror_synced_at
    ON stg_auth0_sent_mirror (synced_at);

COMMENT ON INDEX idx_mirror_synced_at IS
    'Supports queries that filter or sort by the last sync timestamp, '
    'e.g. listing recently synced records in monitoring dashboards.';

CREATE INDEX IF NOT EXISTS idx_mirror_email
    ON stg_auth0_sent_mirror (email);

COMMENT ON INDEX idx_mirror_email IS
    'Supports fast email-based lookups used in SQL Diff joins, '
    'self-heal drift detection, and ON CONFLICT (email) resolution.';

CREATE INDEX IF NOT EXISTS idx_mirror_userid
    ON stg_auth0_sent_mirror (userid);

COMMENT ON INDEX idx_mirror_userid IS
    'Supports UUID-based joins between the Mirror table and '
    'mock_lods_users or stg_auth0_actual_snapshot during diff queries.';


-- =============================================================================
-- 2. stg_auth0_actual_snapshot
-- =============================================================================
CREATE TABLE IF NOT EXISTS stg_auth0_actual_snapshot (
    snapshot_id          BIGSERIAL       NOT NULL,
    userid               VARCHAR(100),
    email                VARCHAR(255),
    name                 VARCHAR(200),
    nickname             VARCHAR(100),
    picture              TEXT,
    phone_number         VARCHAR(50),
    app_metadata         JSONB,
    user_metadata        JSONB,
    created_at           TIMESTAMPTZ,
    updated_at           TIMESTAMPTZ,
    snapshot_captured_at TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_stg_auth0_actual_snapshot PRIMARY KEY (snapshot_id)
);

-- ---------------------------------------------------------------------------
-- Table comment
-- ---------------------------------------------------------------------------
COMMENT ON TABLE stg_auth0_actual_snapshot IS
    'Raw dump of the Auth0 user-export job result, loaded during the '
    'Refresh Mirror (Self-Heal) mode of the ETL pipeline. '
    'Every execution of the export flow truncates and replaces the contents '
    'of this table with the latest snapshot streamed from Auth0. '
    'A SQL Diff between this table and stg_auth0_sent_mirror identifies '
    'drifted records that must be corrected in the next daily sync.';

-- ---------------------------------------------------------------------------
-- Column comments – stg_auth0_actual_snapshot
-- ---------------------------------------------------------------------------
COMMENT ON COLUMN stg_auth0_actual_snapshot.snapshot_id IS
    'Surrogate primary key. Auto-incremented by the database; has no '
    'business meaning – used only to uniquely identify rows within the snapshot.';

COMMENT ON COLUMN stg_auth0_actual_snapshot.userid IS
    'Auth0 user_id value (e.g. "auth0|abc123"). Stored as VARCHAR because '
    'Auth0 user IDs include a connection-prefix string, not a plain UUID.';

COMMENT ON COLUMN stg_auth0_actual_snapshot.email IS
    'User e-mail address as recorded in Auth0. Used as the join key when '
    'diffing against stg_auth0_sent_mirror.';

COMMENT ON COLUMN stg_auth0_actual_snapshot.name IS
    'Full display name field from Auth0 (may be a concatenation of '
    'given_name and family_name, or a custom value set by the user).';

COMMENT ON COLUMN stg_auth0_actual_snapshot.nickname IS
    'Nickname / username field from Auth0 user profile.';

COMMENT ON COLUMN stg_auth0_actual_snapshot.picture IS
    'URL of the user profile picture stored in Auth0 (Gravatar or custom).';

COMMENT ON COLUMN stg_auth0_actual_snapshot.phone_number IS
    'Phone number stored in Auth0 user profile. May differ from LODS '
    'mobileno if the user updated their number directly in Auth0.';

COMMENT ON COLUMN stg_auth0_actual_snapshot.app_metadata IS
    'JSONB blob of app_metadata from Auth0. Contains application-controlled '
    'attributes such as roles, permissions, and custom claims.';

COMMENT ON COLUMN stg_auth0_actual_snapshot.user_metadata IS
    'JSONB blob of user_metadata from Auth0. Contains user-editable '
    'profile attributes such as preferences and display settings.';

COMMENT ON COLUMN stg_auth0_actual_snapshot.created_at IS
    'Timestamp when this user was originally created in Auth0.';

COMMENT ON COLUMN stg_auth0_actual_snapshot.updated_at IS
    'Timestamp of the most recent update to this user profile in Auth0. '
    'Compared against stg_auth0_sent_mirror.updated_at to detect drift.';

COMMENT ON COLUMN stg_auth0_actual_snapshot.snapshot_captured_at IS
    'Wall-clock timestamp when this row was loaded into the local snapshot '
    'table by the Talend ETL job that streamed the Auth0 export file.';

-- ---------------------------------------------------------------------------
-- Indexes – stg_auth0_actual_snapshot
-- ---------------------------------------------------------------------------

CREATE INDEX IF NOT EXISTS idx_snapshot_email
    ON stg_auth0_actual_snapshot (email);

COMMENT ON INDEX idx_snapshot_email IS
    'Supports email-based joins during the SQL Diff between the Auth0 '
    'snapshot and stg_auth0_sent_mirror in the Self-Heal flow.';

CREATE INDEX IF NOT EXISTS idx_snapshot_userid
    ON stg_auth0_actual_snapshot (userid);

COMMENT ON INDEX idx_snapshot_userid IS
    'Supports Auth0 user_id lookups when correlating snapshot rows '
    'with LODS records during drift detection and targeted updates.';
