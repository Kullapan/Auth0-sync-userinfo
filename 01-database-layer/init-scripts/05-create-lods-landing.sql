-- =============================================================================
-- File   : 05-create-lods-landing.sql
-- Layer  : Hop 1 - Database Layer (Mirror DB side)
-- Run on : Mirror DB (auth0sync) - NOT on LODS DB
--
-- Purpose:
--   Creates the stg_lods_landing table inside Mirror DB.
--   This table acts as a local copy of mock_lods_users from the separate LODS DB.
--
--   Architecture reason:
--     LODS DB and Mirror DB are on separate database servers.
--     PostgreSQL cannot perform a JOIN across two different database connections
--     in a single query. To enable the MD5 diff, Talend must:
--       1. Extract all rows from LODS DB (mock_lods_users)
--       2. TRUNCATE + bulk INSERT into stg_lods_landing (Mirror DB)
--       3. Run MD5 diff: stg_lods_landing vs stg_auth0_sent_mirror
--          -- both tables now reside in the same Mirror DB.
--
-- Refresh strategy:
--   FULL REFRESH every run (TRUNCATE then INSERT all rows).
--   This guarantees the landing table is always a 1:1 copy of current LODS state.
--   Talend Job_01a_FetchDelta performs this refresh at the start of each run.
-- =============================================================================

CREATE TABLE IF NOT EXISTS stg_lods_landing (

    -- Core identity columns (mirror of mock_lods_users)
    userid      VARCHAR(100)    NOT NULL,
    email       VARCHAR(255)    NOT NULL,
    mobileno    VARCHAR(20),
    firstname   VARCHAR(100)    NOT NULL,
    lastname    VARCHAR(100)    NOT NULL,
    status      VARCHAR(20)     NOT NULL DEFAULT 'active'
                    CONSTRAINT chk_landing_status
                    CHECK (status IN ('active', 'inactive', 'deleted')),

    -- Timestamps copied from LODS
    updated_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    created_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    -- MD5 fingerprint (copied from LODS - pre-computed by LODS trigger)
    -- Formula: MD5( email || '|' || COALESCE(mobileno,'') || '|' || firstname || '|' || lastname || '|' || status )
    md5_hash    VARCHAR(32),

    -- ETL metadata
    landed_at   TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_stg_lods_landing PRIMARY KEY (userid)
);

COMMENT ON TABLE stg_lods_landing IS
    'Landing table inside Mirror DB. Full copy of mock_lods_users extracted from LODS DB each ETL run. '
    'TRUNCATED and reloaded by Talend Job_01a_FetchDelta. '
    'Enables MD5-based diff against stg_auth0_sent_mirror within the same Mirror DB '
    '-- no cross-database join required.';

COMMENT ON COLUMN stg_lods_landing.md5_hash IS
    'Pre-computed MD5 fingerprint copied directly from mock_lods_users.md5_hash. '
    'Formula: MD5( email || "|" || COALESCE(mobileno,"") || "|" || firstname || "|" || lastname || "|" || status ). '
    'Single comparison column: WHERE landing.md5_hash != mirror.md5_hash => UPDATED record.';

COMMENT ON COLUMN stg_lods_landing.landed_at IS
    'Timestamp when Talend wrote this row into the landing table.';

-- Indexes
CREATE INDEX IF NOT EXISTS idx_lods_landing_userid ON stg_lods_landing (userid);
CREATE INDEX IF NOT EXISTS idx_lods_landing_md5    ON stg_lods_landing (md5_hash);
CREATE INDEX IF NOT EXISTS idx_lods_landing_status ON stg_lods_landing (status);
CREATE INDEX IF NOT EXISTS idx_lods_landing_email  ON stg_lods_landing (email);
