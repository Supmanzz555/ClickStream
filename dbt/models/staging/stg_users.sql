WITH source AS (
    SELECT * FROM {{ source('clickstream', 'raw_events') }}
),

user_agg AS (
    SELECT
        user_id,
        MIN(timestamp::timestamp) AS first_seen,
        MAX(timestamp::timestamp) AS last_seen,
        COUNT(DISTINCT session_id) AS total_sessions,
        COUNT(*) AS total_events,
        MODE() WITHIN GROUP (ORDER BY user_tier) AS tier,
        MODE() WITHIN GROUP (ORDER BY channel) AS preferred_channel,
        MODE() WITHIN GROUP (ORDER BY device) AS preferred_device
    FROM source
    WHERE user_id IS NOT NULL
      AND bot = false
    GROUP BY user_id
)

SELECT * FROM user_agg
