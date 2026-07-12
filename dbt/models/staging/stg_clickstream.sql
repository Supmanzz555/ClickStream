WITH source AS (
    SELECT * FROM {{ source('clickstream', 'raw_events') }}
),

cleaned AS (
    SELECT
        event_id,
        user_id,
        session_id,
        page,
        product_id,
        category,
        price,
        action,
        device,
        channel,
        duration_ms,
        timestamp::timestamp AS event_timestamp,
        event_date,
        bot,
        user_tier,
        member_since_days,
        ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY timestamp) AS rn
    FROM source
    WHERE event_id IS NOT NULL
      AND user_id IS NOT NULL
)

SELECT * FROM cleaned WHERE rn = 1
