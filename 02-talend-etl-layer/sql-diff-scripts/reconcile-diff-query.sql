-- =============================================================================
-- reconcile-diff-query.sql
-- Auth0 Incremental Sync — Hop 2 ETL Layer — RefreshMirrorMode
--
-- Purpose:
--   Detects "drift" between the raw Auth0 export (stg_auth0_actual_snapshot)
--   and the local mirror of what we believe is synced (stg_auth0_sent_mirror).
--
--   This query is the heart of the self-healing reconciliation pass.  It runs
--   AFTER the snapshot has been fully downloaded and loaded into
--   stg_auth0_actual_snapshot by the RefreshMirrorMode Talend job.
--
-- Drift Categories:
--   PHANTOM  — record present in Auth0 snapshot but absent from our mirror.
--              Auth0 has a user we never tracked — possibly created out-of-band
--              (e.g. via Auth0 Dashboard, social login, or another integration).
--
--   MISSING  — record present in our mirror but absent from the Auth0 snapshot.
--              We believe the user was synced, but Auth0 does not have them.
--              Candidates for forced re-sync in the next daily job.
--
--   DRIFTED  — record present in both tables, but key field values differ
--              (email, firstname, or lastname).  Auth0 holds a stale or
--              conflicting version.  The mirror's values are treated as the
--              desired state from LODS; the record is flagged for re-push.
--
-- Output Columns:
--   userid_source  — userid from whichever table has the record (coalesced)
--   email_source   — email as stored in our mirror (desired state from LODS)
--   email_auth0    — email as found in the Auth0 snapshot (current Auth0 state)
--   firstname      — from mirror (or snapshot if mirror row absent)
--   lastname       — from mirror (or snapshot if mirror row absent)
--   drift_type     — one of: 'PHANTOM', 'MISSING', 'DRIFTED'
--   detected_at    — wall-clock timestamp when this query ran (UTC)
--
-- Usage:
--   psql -d auth0sync -f reconcile-diff-query.sql
--   -- or executed programmatically by the Talend RefreshMirrorMode job /
--   -- the Python mock script's reconcile path.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- SECTION 1: PHANTOM records
--   Users that Auth0 knows about (in the snapshot) but we have NO mirror entry.
--   These could be:
--     • Users created directly in Auth0 by an admin.
--     • Users from social/enterprise connections captured in the export.
--     • Residual records from a previous tenant migration.
--   Action: Log them for review.  Depending on policy, either import them into
--   LODS or schedule a deletion from Auth0.
-- -----------------------------------------------------------------------------
SELECT
    snap.userid                         AS userid_source,
    NULL::VARCHAR                       AS email_source,     -- no mirror record
    snap.email                          AS email_auth0,
    snap.firstname                      AS firstname,
    snap.lastname                       AS lastname,
    'PHANTOM'                           AS drift_type,
    NOW() AT TIME ZONE 'UTC'            AS detected_at
FROM stg_auth0_actual_snapshot AS snap
LEFT JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = snap.userid
WHERE mirror.userid IS NULL              -- snapshot has it; mirror does not

UNION ALL

-- -----------------------------------------------------------------------------
-- SECTION 2: MISSING records
--   Users that our mirror says were successfully synced to Auth0, but the
--   Auth0 snapshot does NOT contain them.  Possible causes:
--     • Auth0 user was manually deleted from the tenant.
--     • A failed bulk-import that our error logs missed.
--     • Clock skew caused the snapshot to capture a stale state.
--   Action: Mark these mirror rows so the next DailyIncrementalSync re-pushes
--   them (by updating mirror.updated_at to epoch, forcing an UPDATED delta).
-- -----------------------------------------------------------------------------
SELECT
    mirror.userid                       AS userid_source,
    mirror.email                        AS email_source,
    NULL::VARCHAR                       AS email_auth0,      -- not in snapshot
    mirror.firstname                    AS firstname,
    mirror.lastname                     AS lastname,
    'MISSING'                           AS drift_type,
    NOW() AT TIME ZONE 'UTC'            AS detected_at
FROM stg_auth0_sent_mirror AS mirror
LEFT JOIN stg_auth0_actual_snapshot AS snap
    ON snap.userid = mirror.userid
WHERE snap.userid IS NULL               -- mirror has it; snapshot does not

UNION ALL

-- -----------------------------------------------------------------------------
-- SECTION 3: DRIFTED records
--   Users present in BOTH tables but with differing values for one or more key
--   fields.  The mirror reflects the desired state (sourced from LODS); the
--   snapshot reflects what Auth0 actually has.  Any mismatch is drift.
--
--   Fields checked:
--     • email      — login identifier; critical to keep aligned
--     • firstname  — may drift if updated directly in Auth0 UI
--     • lastname   — same reason
--
--   Note: mobileno is stored in user_metadata and may legitimately differ
--   (user self-edited); it is intentionally NOT included in the drift check
--   here.  Add it if your policy requires it.
-- -----------------------------------------------------------------------------
SELECT
    mirror.userid                       AS userid_source,
    mirror.email                        AS email_source,
    snap.email                          AS email_auth0,
    mirror.firstname                    AS firstname,
    mirror.lastname                     AS lastname,
    'DRIFTED'                           AS drift_type,
    NOW() AT TIME ZONE 'UTC'            AS detected_at
FROM stg_auth0_sent_mirror AS mirror
INNER JOIN stg_auth0_actual_snapshot AS snap
    ON snap.userid = mirror.userid
WHERE
    -- Email mismatch (most critical field — Auth0 uses it as login)
    (mirror.email     IS DISTINCT FROM snap.email)
    OR
    -- First name mismatch
    (mirror.firstname IS DISTINCT FROM snap.firstname)
    OR
    -- Last name mismatch
    (mirror.lastname  IS DISTINCT FROM snap.lastname)
    -- IS DISTINCT FROM handles NULL-safe comparison (NULL != NULL evaluates
    -- as false with standard =, but IS DISTINCT FROM treats NULL ≠ NULL as
    -- true, ensuring NULLs that appear in one table but not the other are
    -- correctly flagged as drift).

-- -----------------------------------------------------------------------------
-- ORDER: Surface the most actionable drift first.
--   MISSING records (potential data loss in Auth0) are highest priority.
--   DRIFTED records (data inconsistency) are second.
--   PHANTOM records (unexpected Auth0 records) are last.
-- -----------------------------------------------------------------------------
ORDER BY
    CASE drift_type
        WHEN 'MISSING'  THEN 1
        WHEN 'DRIFTED'  THEN 2
        WHEN 'PHANTOM'  THEN 3
    END,
    userid_source ASC;


-- =============================================================================
-- SUPPLEMENTARY: Drift Summary View (optional — create once in the DB)
--
-- CREATE OR REPLACE VIEW v_auth0_drift_summary AS
-- SELECT
--     drift_type,
--     COUNT(*)                          AS record_count,
--     MAX(detected_at)                  AS last_detected
-- FROM (
--     <paste the full query above here>
-- ) AS drift_detail
-- GROUP BY drift_type
-- ORDER BY record_count DESC;
--
-- Query with:  SELECT * FROM v_auth0_drift_summary;
-- =============================================================================

-- =============================================================================
-- TABLE SCHEMA REFERENCE (for this query to work)
-- =============================================================================
--
-- stg_auth0_actual_snapshot:
--   userid        VARCHAR  PRIMARY KEY
--   email         VARCHAR
--   mobileno      VARCHAR
--   firstname     VARCHAR
--   lastname      VARCHAR
--   snapshot_at   TIMESTAMPTZ   -- when the snapshot row was loaded
--
-- stg_auth0_sent_mirror:
--   userid        VARCHAR  PRIMARY KEY
--   email         VARCHAR
--   mobileno      VARCHAR
--   firstname     VARCHAR
--   lastname      VARCHAR
--   status        VARCHAR
--   updated_at    TIMESTAMPTZ   -- LODS updated_at at time of last sync
--   synced_at     TIMESTAMPTZ   -- when we last upserted this mirror row
-- =============================================================================
