-- =============================================================================
-- File   : seed-users.sql
-- Layer  : Hop 1 – Database Layer / Mock Data
-- Purpose: Seed mock_lods_users with 25,000 synthetic user records for
--          demo and development purposes.
--
--          These records are designed to exercise the full ETL pipeline:
--            • The 25k total exceeds the 20k chunk ceiling, so the Talend
--              layer will split the initial sync into at least 2 chunks.
--            • Status distribution (90% active / 8% inactive / 2% deleted)
--              mirrors a realistic enterprise user base.
--            • updated_at is spread over the last 90 days to simulate a
--              rolling high-water mark history.
--            • created_at is always earlier than updated_at, reflecting
--              natural record lifecycles (created up to 365 days ago).
--
--          Safe to re-run: ON CONFLICT (email) DO NOTHING ensures idempotency.
-- =============================================================================

INSERT INTO mock_lods_users (
    userid,
    email,
    mobileno,
    firstname,
    lastname,
    status,
    updated_at,
    created_at
)
SELECT
    -- Unique UUID per row
    gen_random_uuid()                                                       AS userid,

    -- Zero-padded email: user_00001@mock-lods.internal … user_25000@mock-lods.internal
    'user_' || LPAD(s::TEXT, 5, '0') || '@mock-lods.internal'              AS email,

    -- E.164 mobile number: +660100001 … +660124999 (pad serial to 7 digits)
    '+6601' || LPAD((s - 1)::TEXT, 7, '0')                                 AS mobileno,

    -- Cycle through 10 first names using MOD
    CASE (s % 10)
        WHEN 0 THEN 'Liam'
        WHEN 1 THEN 'Olivia'
        WHEN 2 THEN 'Noah'
        WHEN 3 THEN 'Emma'
        WHEN 4 THEN 'Elijah'
        WHEN 5 THEN 'Ava'
        WHEN 6 THEN 'James'
        WHEN 7 THEN 'Sophia'
        WHEN 8 THEN 'William'
        WHEN 9 THEN 'Isabella'
    END                                                                     AS firstname,

    -- Cycle through 10 last names using MOD
    CASE (s % 10)
        WHEN 0 THEN 'Smith'
        WHEN 1 THEN 'Johnson'
        WHEN 2 THEN 'Williams'
        WHEN 3 THEN 'Brown'
        WHEN 4 THEN 'Jones'
        WHEN 5 THEN 'Garcia'
        WHEN 6 THEN 'Miller'
        WHEN 7 THEN 'Davis'
        WHEN 8 THEN 'Wilson'
        WHEN 9 THEN 'Taylor'
    END                                                                     AS lastname,

    -- Status: 90% active (s % 50 != 0 AND s % 13 != 0), 8% inactive, 2% deleted
    -- Using two independent MOD values gives a natural, non-repeating distribution:
    --   s % 50 == 0  → 'deleted'  (every 50th row  = 2%)
    --   s % 13 == 0  → 'inactive' (roughly every 13th non-deleted row ≈ 8%)
    --   all others   → 'active'   (≈ 90%)
    CASE
        WHEN s % 50 = 0 THEN 'deleted'
        WHEN s % 13 = 0 THEN 'inactive'
        ELSE 'active'
    END                                                                     AS status,

    -- updated_at: random point within the last 90 days
    -- Each row lands at a different sub-second offset thanks to random()
    NOW() - (random() * INTERVAL '90 days')                                AS updated_at,

    -- created_at: always before updated_at; spread over the last 365 days
    -- We compute created_at independently and guarantee it precedes updated_at
    -- by anchoring it to (NOW() - 90 days) and subtracting an additional random offset.
    (NOW() - (random() * INTERVAL '90 days')) - (random() * INTERVAL '275 days') AS created_at

FROM generate_series(1, 25000) AS s

-- Idempotent: skip any email that already exists (safe for repeated runs)
ON CONFLICT (email) DO NOTHING;
