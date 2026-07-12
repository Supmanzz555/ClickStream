"""
Seed 30 days of historical data so agg_daily_metrics shows trends.

Usage:
  uv run python scripts/seed_history.py

Requires: psycopg2-binary
"""

import os
import random
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import psycopg2


DB_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "localhost"),
    "port": int(os.environ.get("POSTGRES_PORT", "5432")),
    "dbname": os.environ.get("POSTGRES_DB", "warehouse"),
    "user": os.environ.get("POSTGRES_USER", "postgres"),
    "password": os.environ.get("POSTGRES_PASSWORD", "postgres"),
}

TOTAL_USERS = 5000
EVENTS_PER_DAY = 8000
DAYS_BACK = 30

CATEGORIES = ["Electronics", "Clothing", "Home & Kitchen", "Books",
              "Sports & Outdoors", "Beauty", "Food & Grocery"]
CHANNELS = ["google", "direct", "facebook", "instagram", "twitter", "email", "bing"]
DEVICES = ["mobile", "desktop", "tablet"]
TIERS = ["power", "casual", "new"]
ACTIONS = ["view", "click", "scroll", "add_to_cart", "remove_from_cart"]
PAGES = ["/home", "/products", "/categories", "/search",
         "/cart", "/checkout", "/about"]


def hour_weight(hour):
    if 10 <= hour <= 14:
        return 2.5
    if 18 <= hour <= 22:
        return 2.0
    if 7 <= hour <= 9:
        return 1.5
    if 23 <= hour or hour <= 5:
        return 0.3
    return 1.0


def pick_weighted(items, weights):
    return random.choices(items, weights=weights, k=1)[0]


def generate_events_for_day(base_date):
    events = []
    session_map = defaultdict(list)

    for _ in range(EVENTS_PER_DAY):
        hour = random.randint(0, 23)
        minute = random.randint(0, 59)
        second = random.randint(0, 59)
        if random.random() > hour_weight(hour) / 2.5:
            continue

        user_id = random.randint(1, TOTAL_USERS)
        tier = pick_weighted(TIERS, [0.2, 0.6, 0.2])
        channel = random.choice(CHANNELS)
        device = random.choice(DEVICES)
        category = random.choice(CATEGORIES)
        product_id = random.randint(1, 500)
        price = round(random.uniform(5, 1500), 2)

        ts = base_date.replace(hour=hour, minute=minute, second=second, tzinfo=timezone.utc)
        session_key = (user_id, int(ts.timestamp() // 1800))

        is_bot = user_id % 20 == 0
        action = "purchase" if random.random() < 0.015 else random.choice(ACTIONS)
        dur_ms = 0 if is_bot else random.randint(200, 30000)
        rev = price if action == "purchase" else 0
        member_days = random.randint(1, 365)

        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": user_id,
            "session_id": f"{user_id}_{session_key[1]}",
            "page": random.choice(PAGES),
            "product_id": product_id,
            "category": category,
            "price": price,
            "revenue": rev,
            "action": action,
            "device": device,
            "channel": channel,
            "duration_ms": dur_ms,
            "timestamp": ts.isoformat(),
            "bot": is_bot,
            "user_tier": tier,
            "member_since_days": member_days,
        }
        events.append(event)
        session_map[session_key].append(event)

    return events, session_map


def compute_sessions(session_map):
    rows = []
    for (user_id, window_ts), evts in session_map.items():
        if not evts:
            continue
        timestamps = [e["timestamp"] for e in evts]
        start = min(timestamps)
        end = max(timestamps)
        dur = (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds() * 1000
        page_count = len(set(e["page"] for e in evts))
        cart_value = sum(e["price"] for e in evts if e["action"] in ["add_to_cart", "purchase"])
        revenue = sum(e["revenue"] for e in evts)
        purchases = sum(1 for e in evts if e["action"] == "purchase")
        tier = evts[0]["user_tier"]
        device = evts[0]["device"]
        channel = evts[0]["channel"]

        rows.append((
            f"{user_id}_{window_ts}", user_id, tier, device, channel,
            start, end, dur, len(evts), page_count, cart_value, revenue, purchases,
        ))
    return rows


def main():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    cur.execute("TRUNCATE public.raw_events")
    cur.execute("TRUNCATE public.sessions")
    conn.commit()
    print("Truncated existing data")

    total_evts = 0
    total_sess = 0

    event_sql = """INSERT INTO public.raw_events
        (event_id, user_id, session_id, page, product_id, category, price,
         revenue, action, device, channel, duration_ms, timestamp, bot,
         user_tier, member_since_days)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"""

    session_sql = """INSERT INTO public.sessions
        (session_id, user_id, user_tier, device, channel,
         session_start, session_end, session_duration_ms,
         events_in_session, unique_pages, cart_value, revenue, purchases)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"""

    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

    for day_offset in range(DAYS_BACK, 0, -1):
        day = today - timedelta(days=day_offset)
        print(f"  Day -{day_offset}: {day.date()}", end=" ... ")

        events, session_map = generate_events_for_day(day)

        for e in events:
            cur.execute(event_sql, (
                e["event_id"], e["user_id"], e["session_id"], e["page"],
                e["product_id"], e["category"], e["price"], e["revenue"],
                e["action"], e["device"], e["channel"], e["duration_ms"],
                e["timestamp"], e["bot"], e["user_tier"], e["member_since_days"],
            ))

        sess_rows = compute_sessions(session_map)
        for s in sess_rows:
            cur.execute(session_sql, s)

        conn.commit()
        total_evts += len(events)
        total_sess += len(sess_rows)
        print(f"{len(events)} events, {len(sess_rows)} sessions")

    cur.close()
    conn.close()
    print(f"\nDone. Seeded {total_evts} events, {total_sess} sessions across {DAYS_BACK} days")


if __name__ == "__main__":
    main()
