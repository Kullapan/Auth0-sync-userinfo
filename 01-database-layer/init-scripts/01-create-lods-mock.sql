-- =============================================================================
-- File   : 01-create-lods-mock.sql
-- Layer  : Hop 1 – Database Layer
-- Purpose: Create the Local Operational Data Store (LODS) source table.
--          This table is the single source of truth for user records that
--          must be synchronised into Auth0 via the incremental ETL pipeline.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Enable pgcrypto extension so gen_random_uuid() is available on PG < 13.
-- On PG 13+ gen_random_uuid() is built-in, but the extension call is harmless.
-- ---------------------------------------------------------------------------
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- ---------------------------------------------------------------------------
-- Table: mock_lods_users
-- ---------------------------------------------------------------------------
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

    CONSTRAINT pk_mock_lods_users PRIMARY KEY (userid),
    CONSTRAINT uq_mock_lods_users_email UNIQUE (email)
);

-- ---------------------------------------------------------------------------
-- Table comment
-- ---------------------------------------------------------------------------
COMMENT ON TABLE mock_lods_users IS
    'Local Operational Data Store (LODS) – source of truth for user records. '
    'Records in this table are the canonical input to the Auth0 incremental '
    'ETL sync pipeline (Hop 1). All downstream Mirror and Snapshot tables '
    'are derived from or reconciled against this table.';

-- ---------------------------------------------------------------------------
-- Column comments
-- ---------------------------------------------------------------------------
COMMENT ON COLUMN mock_lods_users.userid IS
    'Primary key. Universally unique identifier for the user, generated automatically '
    'by gen_random_uuid() on insert. Matches the external Auth0 user identifier prefix.';

COMMENT ON COLUMN mock_lods_users.email IS
    'User e-mail address. Must be unique across the LODS. Used as the natural '
    'business key when upserting records into Auth0 (upsert=true).';

COMMENT ON COLUMN mock_lods_users.mobileno IS
    'User mobile / phone number in E.164 format (e.g. +66812345678). Nullable – '
    'not all source systems provide a phone number.';

COMMENT ON COLUMN mock_lods_users.firstname IS
    'User given / first name. Required field; cannot be NULL or empty.';

COMMENT ON COLUMN mock_lods_users.lastname IS
    'User family / last name. Required field; cannot be NULL or empty.';

COMMENT ON COLUMN mock_lods_users.status IS
    'Lifecycle status of the user record. Allowed values: '
    '"active" (default) – record is live and should be synced; '
    '"inactive" – soft-disabled; '
    '"deleted" – logically removed and should be blocked in Auth0.';

COMMENT ON COLUMN mock_lods_users.updated_at IS
    'Timestamp (with time zone) of the last modification to this row. '
    'Maintained automatically by the trg_lods_set_updated_at trigger. '
    'Used as the high-water mark for incremental ETL runs.';

COMMENT ON COLUMN mock_lods_users.created_at IS
    'Timestamp (with time zone) when this user record was first inserted. '
    'Set once on INSERT and never changed thereafter.';

-- ---------------------------------------------------------------------------
-- Indexes
-- ---------------------------------------------------------------------------

-- High-water mark index: the incremental ETL queries rows WHERE updated_at > ?
CREATE INDEX IF NOT EXISTS idx_lods_users_updated_at
    ON mock_lods_users (updated_at);

COMMENT ON INDEX idx_lods_users_updated_at IS
    'Supports incremental ETL delta queries that filter on the updated_at '
    'high-water mark to find newly modified LODS records.';

-- Email lookup index: used during conflict resolution and diff calculations
CREATE INDEX IF NOT EXISTS idx_lods_users_email
    ON mock_lods_users (email);

COMMENT ON INDEX idx_lods_users_email IS
    'Supports fast lookup by email when computing the SQL diff against '
    'stg_auth0_sent_mirror and during ON CONFLICT (email) upsert resolution.';

-- ---------------------------------------------------------------------------
-- Trigger: auto-update updated_at on every UPDATE
-- ---------------------------------------------------------------------------

CREATE OR REPLACE FUNCTION fn_set_updated_at()
    RETURNS TRIGGER
    LANGUAGE plpgsql
AS $$
BEGIN
    -- Only touch the column when actual data columns change, not when
    -- updated_at itself is explicitly set by the caller.
    IF NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at THEN
        NEW.updated_at := NOW();
    END IF;
    RETURN NEW;
END;
$$;

COMMENT ON FUNCTION fn_set_updated_at() IS
    'Generic trigger function that sets updated_at = NOW() on any UPDATE '
    'where the caller has not explicitly supplied a new updated_at value. '
    'Attached to mock_lods_users (and can be reused on other tables).';

-- Drop and recreate to keep the definition idempotent
DROP TRIGGER IF EXISTS trg_lods_set_updated_at ON mock_lods_users;

CREATE TRIGGER trg_lods_set_updated_at
    BEFORE UPDATE ON mock_lods_users
    FOR EACH ROW
    EXECUTE FUNCTION fn_set_updated_at();

COMMENT ON TRIGGER trg_lods_set_updated_at ON mock_lods_users IS
    'Fires BEFORE each UPDATE on mock_lods_users and delegates to '
    'fn_set_updated_at() to ensure updated_at always reflects the actual '
    'last-modification wall-clock time.';
