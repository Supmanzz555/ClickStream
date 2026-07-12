WITH sessions AS (
    SELECT * FROM {{ ref('fct_sessions') }}
),

daily AS (
    SELECT
        session_date,
        COUNT(DISTINCT user_id) AS active_users,
        COUNT(*) AS total_sessions,
        SUM(CASE WHEN converted THEN 1 ELSE 0 END) AS converted_sessions,
        COALESCE(SUM(converted::int) * 100.0 / NULLIF(COUNT(*), 0), 0) AS conversion_rate,
        AVG(session_duration_sec) AS avg_session_duration_sec,
        AVG(events_in_session) AS avg_events_per_session,
        AVG(unique_pages) AS avg_pages_per_session,
        SUM(cart_value) AS total_cart_value,
        SUM(revenue) AS total_revenue,
        SUM(purchases) AS total_purchases
    FROM sessions
    GROUP BY session_date
)

SELECT
    session_date,
    active_users,
    total_sessions,
    converted_sessions,
    ROUND(conversion_rate::numeric, 2) AS conversion_rate,
    ROUND(avg_session_duration_sec::numeric, 1) AS avg_session_duration_sec,
    ROUND(avg_events_per_session::numeric, 1) AS avg_events_per_session,
    ROUND(avg_pages_per_session::numeric, 1) AS avg_pages_per_session,
    ROUND(total_cart_value::numeric, 2) AS total_cart_value,
    ROUND(total_revenue::numeric, 2) AS total_revenue,
    total_purchases
FROM daily
ORDER BY session_date DESC
