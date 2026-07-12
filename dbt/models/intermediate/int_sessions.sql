WITH source AS (
    SELECT * FROM {{ source('clickstream', 'sessions') }}
),

deduped AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY session_id
            ORDER BY session_end DESC
        ) AS rn
    FROM source
    WHERE session_duration_ms > 0
      AND events_in_session > 0
),

enriched AS (
    SELECT
        session_id,
        user_id,
        user_tier,
        device,
        channel,
        session_start,
        session_end,
        session_duration_ms,
        events_in_session,
        unique_pages,
        cart_value,
        revenue,
        purchases,
        CASE WHEN purchases > 0 THEN TRUE ELSE FALSE END AS converted,
        session_duration_ms / 1000.0 AS session_duration_sec,
        DATE(session_start) AS session_date,
        EXTRACT(HOUR FROM session_start)::int AS session_hour
    FROM deduped
    WHERE rn = 1
)

SELECT * FROM enriched
