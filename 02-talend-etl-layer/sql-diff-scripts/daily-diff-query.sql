-- =============================================================================
-- daily-diff-query.sql
-- Auth0 Incremental Sync — Hop 2 ETL Layer
--
-- Purpose:
--   Computes the delta between the LODS source-of-truth table (mock_lods_users)
--   and the local mirror of successfully synced records (stg_auth0_sent_mirror).
--   Produces one row per user that needs to be acted upon during this run.
--
-- Change Types:
--   NEW      — user exists in LODS but has no mirror record (never synced)
--   UPDATED  — user exists in both tables but LODS.updated_at is more recent
--   DELETED  — user is soft-deleted in LODS and still has a mirror record
--              (must be removed / blocked in Auth0)
--
-- Parameterised version:
--   Replace :last_run_timestamp with the ISO-8601 timestamp of the previous
--   successful run to perform a time-bounded incremental filter.
--   When running a full re-sync (e.g. after mirror rebuild), pass
--   :last_run_timestamp = '1970-01-01 00:00:00+00'.
--
-- Output Columns:
--   userid       — internal user identifier (primary key)
--   email        — user e-mail address (used as Auth0 login)
--   mobileno     — mobile phone number (stored in user_metadata)
--   firstname    — given name (stored in app_metadata)
--   lastname     — family name (stored in app_metadata)
--   status       — LODS record status ('active', 'deleted', etc.)
--   updated_at   — LODS last-modified timestamp
--   change_type  — one of: 'NEW', 'UPDATED', 'DELETED'
--
-- Usage:
--   psql -d auth0sync -f daily-diff-query.sql
--   -- or from Python / Talend with :last_run_timestamp bound parameter
-- =============================================================================

-- -----------------------------------------------------------------------------
-- SECTION 1: NEW users
--   Users that exist in LODS but have NO entry in the mirror table.
--   Excludes records already soft-deleted in LODS (no point syncing a deletion
--   that was never synced as an active record).
-- -----------------------------------------------------------------------------
SELECT
    lods.userid,
    lods.email,
    lods.mobileno,
    lods.firstname,
    lods.lastname,
    lods.status,
    lods.updated_at,
    'NEW' AS change_type
FROM mock_lods_users AS lods
LEFT JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = lods.userid
WHERE mirror.userid IS NULL                 -- not yet in mirror
  AND lods.status  != 'deleted'             -- skip records already deleted in LODS
  AND lods.updated_at >= :last_run_timestamp  -- incremental window filter

UNION ALL

-- -----------------------------------------------------------------------------
-- SECTION 2: UPDATED users
--   Users that exist in both LODS and the mirror, but whose LODS record has
--   been modified more recently than the mirror's last-sync timestamp.
--   Excludes soft-deleted records (handled in Section 3).
-- -----------------------------------------------------------------------------
SELECT
    lods.userid,
    lods.email,
    lods.mobileno,
    lods.firstname,
    lods.lastname,
    lods.status,
    lods.updated_at,
    'UPDATED' AS change_type
FROM mock_lods_users AS lods
INNER JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = lods.userid
WHERE lods.updated_at > mirror.updated_at   -- LODS is newer than what we sent
  AND lods.status     != 'deleted'          -- soft-deleted handled separately
  AND lods.updated_at >= :last_run_timestamp  -- incremental window filter

UNION ALL

-- -----------------------------------------------------------------------------
-- SECTION 3: DELETED users
--   Users that are marked as deleted in LODS AND still have a mirror record.
--   These must be soft-deleted (blocked) in Auth0 during the sync job.
--   The mirror record will be removed or flagged after a successful delete.
-- -----------------------------------------------------------------------------
SELECT
    lods.userid,
    lods.email,
    lods.mobileno,
    lods.firstname,
    lods.lastname,
    lods.status,
    lods.updated_at,
    'DELETED' AS change_type
FROM mock_lods_users AS lods
INNER JOIN stg_auth0_sent_mirror AS mirror
    ON mirror.userid = lods.userid
WHERE lods.status     = 'deleted'           -- soft-delete flag set in LODS
  AND lods.updated_at >= :last_run_timestamp  -- incremental window filter
  -- mirror.userid IS NOT NULL is guaranteed by the INNER JOIN above

-- -----------------------------------------------------------------------------
-- ORDER BY: process deletions first to avoid potential duplicate-email
-- conflicts when a user is deleted and re-created with the same email.
-- Within each change type, order by updated_at ascending for deterministic
-- chunking and easier re-run from a checkpoint.
-- -----------------------------------------------------------------------------
ORDER BY
    CASE change_type
        WHEN 'DELETED' THEN 1
        WHEN 'NEW'     THEN 2
        WHEN 'UPDATED' THEN 3
    END,
    updated_at ASC;


-- =============================================================================
-- INLINE DOCUMENTATION: Column-level notes
-- =============================================================================
--
-- userid       : VARCHAR / UUID — must match the 'user_id' concept used when
--                users were originally imported into Auth0.  Used to build the
--                Auth0 user_id as 'auth0|<userid>' in the bulk import payload.
--
-- email        : Used as the primary login identifier in the
--                'Username-Password-Authentication' connection.
--
-- mobileno     : Stored in Auth0 user_metadata.mobileno (end-user editable).
--
-- firstname,
-- lastname     : Stored in Auth0 app_metadata (admin-managed, not user-editable).
--
-- status       : LODS lifecycle flag.  Values: 'active', 'inactive', 'deleted'.
--                Only 'active' and 'inactive' users are bulk-imported as enabled;
--                'deleted' users are imported with "blocked": true.
--
-- change_type  : Consumed by chunking_payload.py to decide the Auth0 payload
--                structure.  DELETED records produce {"blocked": true, ...};
--                NEW and UPDATED records produce the standard user object.
-- =============================================================================
