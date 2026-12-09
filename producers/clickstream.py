"""E-commerce clickstream events (page_view, add_to_cart, purchase)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from random import Random

from streaming.contract import CLICKSTREAM_STREAM, EVENT_TYPES

PAGES = ("/home", "/search", "/product", "/cart", "/checkout")
CATEGORIES = ("shoes", "apparel", "home", "electronics")
DEVICES = ("web", "ios", "android")
COUNTRIES = ("US", "GB", "DE", "CA")
PRODUCTS = ("SKU-100", "SKU-200", "SKU-300", "SKU-400")


def generate_clickstream(
    *,
    count: int = 12,
    start: datetime | None = None,
    seed: int = 7,
    interval_seconds: int = 10,
) -> list[dict]:
    rng = Random(seed)
    cursor = start or datetime(2026, 3, 2, 12, 0, tzinfo=timezone.utc)
    rows: list[dict] = []
    for index in range(count):
        event_type = EVENT_TYPES[index % len(EVENT_TYPES)]
        category = CATEGORIES[index % len(CATEGORIES)]
        price = 0.0 if event_type == "page_view" else round(19.0 + rng.random() * 80.0, 2)
        quantity = 1 if event_type != "purchase" else 1 + (index % 3)
        ts = cursor + timedelta(seconds=index * interval_seconds)
        rows.append(
            {
                "event_id": f"clk-{index:04d}",
                "stream": CLICKSTREAM_STREAM,
                "user_id": f"user-{1 + (index % 5)}",
                "session_id": f"sess-{1 + (index // 4)}",
                "event_type": event_type,
                "page": PAGES[index % len(PAGES)],
                "category": category,
                "product_id": PRODUCTS[index % len(PRODUCTS)],
                "price_usd": price,
                "quantity": quantity,
                "country": COUNTRIES[index % len(COUNTRIES)],
                "device": DEVICES[index % len(DEVICES)],
                "ts": ts.isoformat().replace("+00:00", "Z"),
            }
        )
    return rows
