"""Realistic clickstream producer.

Generates e-commerce user sessions using Markov chain page transitions,
time-of-day patterns, user segments, and a full product catalog.
"""

import asyncio
import json
import os
import random
import signal
import sys
import uuid
from datetime import datetime, timezone, timedelta

from aiokafka import AIOKafkaProducer, errors as kafka_errors

KafkaConnectionError = kafka_errors.KafkaConnectionError
from catalog import random_product, total_products
from models import get_user, USERS, should_start_session


KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "clickstream.raw"
EVENTS_PER_SECOND = int(os.environ.get("EVENTS_PER_SECOND", "1000"))
BATCH_SIZE = 100
SLEEP_INTERVAL = BATCH_SIZE / EVENTS_PER_SECOND


PAGES = [
    "/home", "/products", "/categories", "/search",
    "/cart", "/checkout", "/about",
]
CATEGORIES_PATHS = [
    "/category/electronics", "/category/clothing", "/category/home-kitchen",
    "/category/books", "/category/sports", "/category/beauty", "/category/food",
]
ACTIONS = ["view", "click", "scroll"]
DEVICES = ["mobile", "desktop", "tablet"]
CHANNELS = [
    ("google", 0.35), ("direct", 0.20), ("facebook", 0.15),
    ("instagram", 0.10), ("twitter", 0.05), ("email", 0.10), ("bing", 0.05),
]

WEIGHTED_CHANNELS = [c for c, w in CHANNELS for _ in range(int(w * 100))]


PAGE_TRANSITIONS = {
    "/home": [
        ("/products", 0.60), ("/search", 0.15), ("/categories", 0.15),
        ("/about", 0.05), ("/cart", 0.05),
    ],
    "/products": [
        ("/product/", 0.50), ("/category/", 0.30),
        ("/cart", 0.10), ("/search", 0.10),
    ],
    "/categories": [
        ("/category/", 0.60), ("/products", 0.20),
        ("/home", 0.10), ("/search", 0.10),
    ],
    "/search": [
        ("/product/", 0.40), ("/products", 0.20),
        ("/home", 0.20), ("/cart", 0.10), ("/search", 0.10),
    ],
    "/category/": [
        ("/product/", 0.50), ("/products", 0.20),
        ("/home", 0.15), ("/cart", 0.10), ("/search", 0.05),
    ],
    "/product/": [
        ("/cart", 0.30), ("/product/", 0.20),
        ("/products", 0.20), ("/search", 0.15), ("/home", 0.15),
    ],
    "/cart": [
        ("/checkout", 0.25), ("/product/", 0.25),
        ("/products", 0.25), ("/home", 0.15), ("/search", 0.10),
    ],
    "/checkout": [
        ("/purchase", 0.60), ("/cart", 0.15),
        ("/product/", 0.10), ("/products", 0.10), ("/home", 0.05),
    ],
    "/purchase": [
        ("/home", 0.50), ("/products", 0.30), ("/search", 0.20),
    ],
}


def time_of_day_weight():
    """Return a traffic multiplier based on the current hour."""
    hour = datetime.now(timezone.utc).hour
    if 10 <= hour <= 14:
        return 2.5
    if 18 <= hour <= 22:
        return 2.0
    if 7 <= hour <= 9:
        return 1.5
    if 23 <= hour or hour <= 5:
        return 0.3
    return 1.0


def device_weight():
    """Return device weights that shift by time of day."""
    hour = datetime.now(timezone.utc).hour
    if 7 <= hour <= 9:
        return {"mobile": 0.70, "desktop": 0.20, "tablet": 0.10}
    if 10 <= hour <= 17:
        return {"mobile": 0.50, "desktop": 0.40, "tablet": 0.10}
    if 18 <= hour <= 23:
        return {"mobile": 0.65, "desktop": 0.25, "tablet": 0.10}
    return {"mobile": 0.60, "desktop": 0.30, "tablet": 0.10}


def weighted_choice(items_with_weights):
    items, weights = zip(*items_with_weights)
    return random.choices(items, weights=weights, k=1)[0]


def resolve_page(page_template):
    if page_template == "/product/":
        p = random_product()
        return f"/product/{p['product_id']}"
    if page_template == "/category/":
        cats = ["electronics", "clothing", "home-kitchen", "books", "sports", "beauty", "food"]
        return f"/category/{random.choice(cats)}"
    return page_template


def next_page(current_page):
    base = current_page.rstrip("0123456789")
    if "/product/" in base:
        base = "/product/"
    if "/category/" in base:
        base = "/category/"

    transitions = PAGE_TRANSITIONS.get(base, PAGE_TRANSITIONS["/home"])
    next_base = weighted_choice(transitions)
    return resolve_page(next_base)


class UserSession:
    """Tracks a single user session for realistic event sequences."""

    def __init__(self, user):
        self.user = user
        self.user_id = user["user_id"]
        self.current_page = resolve_page("/home")
        self.pages_visited = [self.current_page]
        self.start_time = datetime.now(timezone.utc)
        self.event_count = 0
        self.max_events = random.randint(3, 20) if user["tier"] == "power" else \
                          random.randint(1, 8) if user["tier"] == "casual" else \
                          random.randint(1, 4)
        self.purchased = False

    def next_event(self):
        if self.event_count >= self.max_events:
            return None

        self.current_page = next_page(self.current_page)
        self.pages_visited.append(self.current_page)
        self.event_count += 1

        if self.current_page.startswith("/purchase"):
            self.purchased = True
            action = "purchase"
        elif self.current_page.startswith("/checkout"):
            action = "checkout"
        elif self.current_page.startswith("/cart"):
            action = random.choice(["view", "add_to_cart", "remove_from_cart"])
        else:
            action = random.choice(ACTIONS)

        return action


def device_for_hour():
    weights = device_weight()
    return random.choices(
        list(weights.keys()), weights=list(weights.values()), k=1
    )[0]


def generate_event(user_session, action):
    p = random_product()
    product_id = p["product_id"]
    device = device_for_hour()
    ret = {
        "event_id": str(uuid.uuid4()),
        "user_id": user_session.user_id,
        "session_id": f"{user_session.user_id}_{user_session.start_time.timestamp():.0f}",
        "page": user_session.current_page,
        "product_id": product_id,
        "category": p["category"],
        "price": p["price"],
        "action": action,
        "device": device,
        "channel": random.choice(WEIGHTED_CHANNELS),
        "revenue": p["price"] if action == "purchase" else 0,
        "duration_ms": random.randint(200, 30000),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "bot": False,
    }

    user = user_session.user
    ret["user_tier"] = user["tier"]
    ret["member_since_days"] = max(0, (
        datetime.now(timezone.utc) - datetime.fromisoformat(user["member_since"])
    ).days)
    return ret


def generate_bot_event():
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": random.randint(1, USERS[-1]["user_id"]),
        "session_id": f"bot_{random.randint(1, 9999)}",
        "page": random.choice(["/home", "/products", "/search", "/about"]),
        "product_id": 0,
        "category": "unknown",
        "price": 0,
        "revenue": 0,
        "action": "view",
        "device": "bot",
        "channel": "direct",
        "duration_ms": 0,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "bot": True,
        "user_tier": "unknown",
        "member_since_days": 0,
    }


class SessionManager:
    """Manages active user sessions."""

    def __init__(self):
        self.sessions = {}

    def get_or_create_session(self):
        traffic_mult = time_of_day_weight()
        target_sessions = max(1, int(traffic_mult * 10))
        attempts = 0

        while attempts < target_sessions + 5:
            user = random.choice(USERS)
            if should_start_session(user):
                uid = user["user_id"]
                if uid not in self.sessions:
                    self.sessions[uid] = UserSession(user)
                return self.sessions[uid]
            attempts += 1

        uid = random.choice(USERS)["user_id"]
        if uid not in self.sessions:
            self.sessions[uid] = UserSession(get_user(uid))
        return self.sessions[uid]

    def cleanup_completed(self):
        finished = [uid for uid, s in self.sessions.items()
                    if s.event_count >= s.max_events]
        for uid in finished:
            del self.sessions[uid]


class GracefulShutdown:
    def __init__(self):
        self.shutdown = False
        signal.signal(signal.SIGINT, self._exit)
        signal.signal(signal.SIGTERM, self._exit)

    def _exit(self, signum, frame):
        self.shutdown = True


async def produce(producer: AIOKafkaProducer, shutdown: GracefulShutdown):
    session_mgr = SessionManager()
    bot_counter = 0
    loop_count = 0

    while not shutdown.shutdown:
        try:
            events = []
            session_mgr.cleanup_completed()

            session = session_mgr.get_or_create_session()

            for _ in range(BATCH_SIZE // 2):
                action = session.next_event()
                if action is None:
                    session = session_mgr.get_or_create_session()
                    action = session.next_event()

                if action:
                    events.append(generate_event(session, action))

                bot_counter += 1
                if bot_counter % 20 == 0:
                    events.append(generate_bot_event())

            encoded = [json.dumps(e).encode() for e in events]
            await asyncio.gather(*[producer.send(TOPIC, e) for e in encoded])
            loop_count += 1
            if loop_count % 10 == 0:
                print(f"Produced {loop_count * BATCH_SIZE} events...")
        except asyncio.CancelledError:
            print("Produce task cancelled")
            raise
        except Exception as e:
            print(f"ERROR in produce loop: {type(e).__name__}: {e}")
            raise
        await asyncio.sleep(SLEEP_INTERVAL)

    print("Shutting down producer...")


async def main():
    shutdown = GracefulShutdown()

    retries = 0
    while retries < 30 and not shutdown.shutdown:
        try:
            producer = AIOKafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                linger_ms=20,
                max_batch_size=131072,
                compression_type="gzip",
                acks=1,
            )
            await producer.start()
            print(f"Connected to Redpanda at {KAFKA_BOOTSTRAP_SERVERS}")
            print(f"Generating ~{EVENTS_PER_SECOND} realistic events/sec")
            await produce(producer, shutdown)
            break
        except KafkaConnectionError as e:
            retries += 1
            wait = min(retries * 2, 30)
            print(f"Connection attempt {retries}/30 failed: {e}. Retrying in {wait}s...")
            await asyncio.sleep(wait)
        except asyncio.CancelledError:
            raise
        except BaseException as e:
            retries += 1
            wait = min(retries * 2, 30)
            print(f"ERROR ({type(e).__name__}): {e}. Retrying in {wait}s...")
            await asyncio.sleep(wait)
        finally:
            if "producer" in locals():
                await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())
