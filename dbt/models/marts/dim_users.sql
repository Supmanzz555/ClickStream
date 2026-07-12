WITH source AS (
    SELECT * FROM {{ ref('stg_userz') }}
)

SELECT
    user_id,
    tier,
    first_seen,
    last_seen,
    total_sessions,
    total_events,
    preferred_channel,
    preferred_device,
    EXTRACT(DAY FROM COALESCE(last_seen - first_seen, INTERVAL '0 days'))::int AS account_age_days,
    CASE
        WHEN last_seen IS NOT NULL AND first_seen IS NOT NULL AND last_seen > first_seen
        THEN total_sessions / NULLIF(EXTRACT(DAY FROM (last_seen - first_seen)) + 1, 0)
        ELSE total_sessions
    END AS sessions_per_day
FROM source
