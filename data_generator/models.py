"""User models with realistic segments and behavior patterns."""

import random
from datetime import datetime, timezone, timedelta
from catalog import CATEGORIES


USERS_TOTAL = 10000


def generate_users(count=USERS_TOTAL):
    """Assign each user a segment tier that determines their behavior."""
    users = []
    tiers = []

    power_count = int(count * 0.2)
    casual_count = int(count * 0.6)
    new_count = count - power_count - casual_count

    for uid in range(1, power_count + 1):
        tiers.append({"user_id": uid, "tier": "power", "session_prob": 0.7})
    for uid in range(power_count + 1, power_count + casual_count + 1):
        tiers.append({"user_id": uid, "tier": "casual", "session_prob": 0.3})
    for uid in range(power_count + casual_count + 1, count + 1):
        tiers.append({"user_id": uid, "tier": "new", "session_prob": 0.05})

    fav_categories = list(CATEGORIES.keys())
    for t in tiers:
        days_ago = random.randint(0, 365) if t["tier"] != "new" else random.randint(0, 14)
        t["member_since"] = (datetime.now(timezone.utc) - timedelta(days=days_ago)).isoformat()
        t["fav_category"] = random.choice(fav_categories)

    return tiers


USERS = generate_users()


def get_user(user_id):
    for u in USERS:
        if u["user_id"] == user_id:
            return u
    return USERS[0]


def random_user():
    return random.choice(USERS)


def should_start_session(user):
    """Determine if this user starts a new session based on their tier."""
    return random.random() < user["session_prob"]
