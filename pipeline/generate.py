"""Synthetic source-system generator.

Simulates what a shop's OLTP export + tracking pixel would drop into a landing zone
each day. The data is intentionally a bit messy, because real feeds are:

* orders get re-exported when their status changes (upserts)
* a small share of rows is duplicated
* money sometimes arrives as text like "$4.99"
* country codes come in mixed case
* clickstream events arrive late (event day < batch day) and are duplicated
* the events feed gains a new `device` field partway through (schema drift)
* customers change email / country / segment over time (needs SCD2)

The simulation always replays from `epoch` so that any date window is reproducible.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

EPOCH = date(2026, 9, 1)
SCHEMA_DRIFT_DATE = date(2026, 9, 20)  # `device` column shows up in events from here on

COUNTRIES = ["IN", "US", "GB", "DE", "AE", "SG", "CA", "AU"]
COUNTRY_P = [0.38, 0.22, 0.09, 0.07, 0.07, 0.06, 0.06, 0.05]
SEGMENTS = ["consumer", "small_business", "enterprise"]
CATEGORIES = ["electronics", "home", "fashion", "beauty", "sports", "books", "toys"]
STATUS_FLOW = ["placed", "shipped", "delivered"]
PAGES = ["/", "/search", "/category", "/product", "/cart", "/checkout"]


@dataclass
class SimState:
    rng: np.random.Generator
    customers: pd.DataFrame
    products: pd.DataFrame
    next_customer: int
    next_order: int = 1
    next_event: int = 1
    open_orders: list[dict] = field(default_factory=list)


def _new_customers(rng, start_id: int, n: int, day: date) -> pd.DataFrame:
    ids = np.arange(start_id, start_id + n)
    return pd.DataFrame(
        {
            "customer_id": [f"C{i:06d}" for i in ids],
            "email": [f"user{i}@example.com" for i in ids],
            "country": rng.choice(COUNTRIES, size=n, p=COUNTRY_P),
            "segment": rng.choice(SEGMENTS, size=n, p=[0.8, 0.15, 0.05]),
            "signup_date": day.isoformat(),
        }
    )


def _products(rng, n: int) -> pd.DataFrame:
    cats = rng.choice(CATEGORIES, size=n)
    base = {"electronics": 120, "home": 45, "fashion": 35, "beauty": 18, "sports": 40, "books": 12, "toys": 22}
    prices = [round(float(rng.lognormal(np.log(base[c]), 0.5)), 2) for c in cats]
    return pd.DataFrame(
        {
            "product_id": [f"P{i:05d}" for i in range(1, n + 1)],
            "product_name": [f"{c.title()} item {i}" for i, c in enumerate(cats, 1)],
            "category": cats,
            "list_price": prices,
        }
    )


def _init_state(cfg: dict) -> SimState:
    rng = np.random.default_rng(cfg.get("seed", 42))
    n_cust = cfg.get("n_customers", 1500)
    customers = _new_customers(rng, 1, n_cust, EPOCH - timedelta(days=365))
    return SimState(rng=rng, customers=customers, products=_products(rng, cfg.get("n_products", 120)),
                    next_customer=n_cust + 1)


def _mutate_customers(st: SimState, day: date) -> None:
    rng = st.rng
    # ~0.4% of customers change something each day
    n_change = max(1, int(len(st.customers) * 0.004))
    idx = rng.choice(st.customers.index, size=n_change, replace=False)
    for i in idx:
        what = rng.choice(["email", "country", "segment"])
        if what == "email":
            st.customers.at[i, "email"] = f"{st.customers.at[i, 'customer_id'].lower()}.{day:%m%d}@mail.example.com"
        elif what == "country":
            st.customers.at[i, "country"] = rng.choice(COUNTRIES)
        else:
            st.customers.at[i, "segment"] = rng.choice(SEGMENTS)
    # and a trickle of sign-ups
    n_new = int(rng.integers(5, 20))
    st.customers = pd.concat([st.customers, _new_customers(rng, st.next_customer, n_new, day)], ignore_index=True)
    st.next_customer += n_new


def _ts(rng, day: date) -> datetime:
    # traffic peaks in the evening
    hour = int(rng.choice(24, p=_HOUR_P))
    return datetime(day.year, day.month, day.day, hour, int(rng.integers(60)), int(rng.integers(60)))


_HOUR_WEIGHTS = np.array([1, 1, 1, 1, 1, 1, 2, 3, 4, 5, 5, 6, 6, 6, 5, 5, 6, 7, 8, 9, 9, 8, 5, 3], dtype=float)
_HOUR_P = _HOUR_WEIGHTS / _HOUR_WEIGHTS.sum()


def _simulate_day(st: SimState, day: date, cfg: dict) -> dict[str, object]:
    rng = st.rng
    dirty = cfg.get("dirty_rate", 0.02)
    _mutate_customers(st, day)

    weekend_boost = 1.25 if day.weekday() >= 5 else 1.0
    n_orders = int(rng.poisson(cfg.get("orders_per_day", 350) * weekend_boost))

    orders, items = [], []
    cust_ids = st.customers["customer_id"].to_numpy()
    prod = st.products
    for _ in range(n_orders):
        oid = f"O{st.next_order:08d}"
        st.next_order += 1
        ts = _ts(rng, day)
        cancelled = rng.random() < 0.04
        o = {
            "order_id": oid,
            "customer_id": str(rng.choice(cust_ids)),
            "order_ts": ts.isoformat(sep=" "),
            "updated_at": ts.isoformat(sep=" "),
            "status": "cancelled" if cancelled else "placed",
            "currency": "USD",
            "shipping_amount": f"{rng.choice([0, 4.99, 9.99]):.2f}",
            "coupon_code": rng.choice(["", "", "", "WELCOME10", "FESTIVE15"]),
        }
        orders.append(o)
        if not cancelled:
            st.open_orders.append({**o, "_stage": 0, "_age": 0})
        for line in range(1, int(rng.integers(1, 5)) + 1):
            p = prod.iloc[int(rng.integers(len(prod)))]
            items.append(
                {
                    "order_id": oid,
                    "line_no": line,
                    "product_id": p.product_id,
                    "quantity": int(rng.integers(1, 4)),
                    "unit_price": round(float(p.list_price) * float(rng.uniform(0.9, 1.0)), 2),
                    "discount": round(float(rng.choice([0, 0, 0, 0.05, 0.1])), 2),
                }
            )

    # status progression -> re-exported rows
    still_open = []
    for o in st.open_orders:
        o["_age"] += 1
        if o["_age"] > 1 and rng.random() < 0.55 and o["_stage"] < 2:
            o["_stage"] += 1
            o["status"] = STATUS_FLOW[o["_stage"]]
            o["updated_at"] = _ts(rng, day).isoformat(sep=" ")
            orders.append({k: v for k, v in o.items() if not k.startswith("_")})
        elif o["_stage"] == 2 and rng.random() < 0.004:
            o["status"] = "returned"
            o["updated_at"] = _ts(rng, day).isoformat(sep=" ")
            orders.append({k: v for k, v in o.items() if not k.startswith("_")})
            continue
        if o["_stage"] < 2 or o["_age"] < 14:
            still_open.append(o)
    st.open_orders = still_open

    orders_df = pd.DataFrame(orders)
    items_df = pd.DataFrame(items)
    if len(orders_df):
        # dirt: duplicates, money-as-text, sloppy status casing
        dup = orders_df.sample(frac=dirty, random_state=int(rng.integers(1e9)))
        orders_df = pd.concat([orders_df, dup], ignore_index=True)
        m = rng.random(len(orders_df)) < dirty
        orders_df.loc[m, "shipping_amount"] = "$" + orders_df.loc[m, "shipping_amount"]
        m = rng.random(len(orders_df)) < dirty
        orders_df.loc[m, "status"] = orders_df.loc[m, "status"].str.upper()

    customers_df = st.customers.copy()
    m = rng.random(len(customers_df)) < dirty
    customers_df.loc[m, "country"] = customers_df.loc[m, "country"].str.lower()

    events = _simulate_events(st, day, cfg, items_df)
    return {"customers": customers_df, "products": st.products.copy(), "orders": orders_df,
            "order_items": items_df, "events": events}


def _simulate_events(st: SimState, day: date, cfg: dict, items_df: pd.DataFrame) -> list[dict]:
    rng = st.rng
    events = []
    cust_ids = st.customers["customer_id"].to_numpy()
    prod_ids = st.products["product_id"].to_numpy()
    n_sessions = int(rng.poisson(cfg.get("sessions_per_day", 1200)))
    for _ in range(n_sessions):
        user = str(rng.choice(cust_ids)) if rng.random() < 0.7 else f"anon-{rng.integers(1e9):x}"
        # late-arriving: ~5% of sessions actually happened the day before
        ev_day = day - timedelta(days=1) if rng.random() < 0.05 else day
        t = _ts(rng, ev_day)
        device = str(rng.choice(["web", "ios", "android"], p=[0.5, 0.25, 0.25]))
        # simple funnel with drop-off at each step
        steps = ["page_view"] * int(rng.integers(1, 6))
        if rng.random() < 0.35:
            steps.append("add_to_cart")
            if rng.random() < 0.5:
                steps.append("begin_checkout")
                if rng.random() < 0.6:
                    steps.append("purchase")
        product = str(rng.choice(prod_ids))
        for s in steps:
            t += timedelta(seconds=int(rng.integers(5, 240)))
            ev = {
                "event_id": f"E{st.next_event:010d}",
                "user_id": user,
                "event_type": s,
                "event_ts": t.isoformat(),
                "page": {"page_view": str(rng.choice(PAGES[:4])), "add_to_cart": "/product",
                         "begin_checkout": "/checkout", "purchase": "/checkout/done"}[s],
                "product_id": product if s != "page_view" or rng.random() < 0.5 else None,
            }
            if day >= SCHEMA_DRIFT_DATE:
                ev["device"] = device
            st.next_event += 1
            events.append(ev)
        # a returning visitor 2h later would be a new session
        if rng.random() < 0.1:
            t += timedelta(hours=2)
            events.append({"event_id": f"E{st.next_event:010d}", "user_id": user, "event_type": "page_view",
                           "event_ts": t.isoformat(), "page": "/", "product_id": None,
                           **({"device": device} if day >= SCHEMA_DRIFT_DATE else {})})
            st.next_event += 1
    # tracker retries -> exact duplicate events
    n_dup = int(len(events) * cfg.get("dirty_rate", 0.02))
    events.extend(events[int(i)] for i in rng.integers(0, len(events), n_dup))
    return events


def generate(landing_dir: Path, start: date, days: int, cfg: dict) -> list[str]:
    """Write `days` daily batches starting at `start` into landing_dir/<YYYY-MM-DD>/."""
    if start < EPOCH:
        raise ValueError(f"start date must be >= {EPOCH}")
    st = _init_state(cfg)
    end = start + timedelta(days=days)
    written = []
    d = EPOCH
    while d < end:
        out = _simulate_day(st, d, cfg)
        if d >= start:
            folder = Path(landing_dir) / d.isoformat()
            folder.mkdir(parents=True, exist_ok=True)
            for name in ("customers", "products", "orders", "order_items"):
                out[name].to_csv(folder / f"{name}.csv", index=False)
            with open(folder / "events.jsonl", "w") as fh:
                for ev in out["events"]:
                    fh.write(json.dumps(ev) + "\n")
            (folder / "_SUCCESS").touch()
            written.append(d.isoformat())
        d += timedelta(days=1)
    return written
