"""
Synthetic banking transaction generator.

Produces JSON events to a Kafka topic with a configurable mix of legitimate
and fraudulent patterns:

  - Velocity attacks   : burst of N transactions within seconds
  - Geo-impossible     : two transactions in distant cities within minutes
  - Amount anomaly     : 20-50x the customer's usual amount
  - Auth mismatch      : large transaction with low device trust + no SmartPass

Customers are synthesised with stable home cities, baseline amounts, and
preferred channels so that the pipeline's per-customer baselines have
enough signal to learn from.
"""
from __future__ import annotations

import json
import os
import random
import signal
import sys
import time
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable


# ---------------------------------------------------------------------------
# Reference data
# ---------------------------------------------------------------------------

CITIES = [
    # (city, country, lat, lon)
    ("Dubai",     "AE", 25.2048, 55.2708),
    ("Abu Dhabi", "AE", 24.4539, 54.3773),
    ("Sharjah",   "AE", 25.3463, 55.4209),
    ("Riyadh",    "SA", 24.7136, 46.6753),
    ("Doha",      "QA", 25.2854, 51.5310),
    ("London",    "GB", 51.5074, -0.1278),
    ("Mumbai",    "IN", 19.0760, 72.8777),
    ("Singapore", "SG", 1.3521,  103.8198),
    ("New York",  "US", 40.7128, -74.0060),
    ("Frankfurt", "DE", 50.1109, 8.6821),
]

CHANNELS = ["MOBILE", "WEB", "ATM", "POS", "ECOM"]
MERCHANT_CATEGORIES = ["GROCERY", "FUEL", "RESTAURANT", "ELECTRONICS", "TRAVEL", "OTHER"]


@dataclass
class Customer:
    customer_id: str
    home_city: tuple
    baseline_amount: float          # mean transaction amount
    baseline_stddev: float
    preferred_channel: str
    device_trust: str               # 'high' | 'medium' | 'low'


def make_customers(n: int = 200) -> list[Customer]:
    customers = []
    for i in range(n):
        home = random.choice(CITIES)
        baseline = random.uniform(50, 800)
        customers.append(
            Customer(
                customer_id=f"CUST{i:05d}",
                home_city=home,
                baseline_amount=baseline,
                baseline_stddev=baseline * 0.25,
                preferred_channel=random.choice(CHANNELS),
                device_trust=random.choices(
                    ["high", "medium", "low"], weights=[0.7, 0.25, 0.05]
                )[0],
            )
        )
    return customers


# ---------------------------------------------------------------------------
# Event builders
# ---------------------------------------------------------------------------

def normal_event(customer: Customer) -> dict:
    """A vanilla, legitimate transaction near the customer's baseline."""
    amount = max(1.0, random.gauss(customer.baseline_amount, customer.baseline_stddev))
    city, country, lat, lon = customer.home_city
    return _event(
        customer=customer,
        amount=round(amount, 2),
        city=city,
        country=country,
        lat=lat,
        lon=lon,
        channel=customer.preferred_channel,
        device_trust=customer.device_trust,
        smartpass_verified=True,
        is_fraud_seed=False,
    )


def fraud_velocity(customer: Customer) -> list[dict]:
    """Burst of 7 transactions within ~10 seconds — trips the velocity rule."""
    city, country, lat, lon = customer.home_city
    events = []
    base_ts = time.time()
    for _ in range(7):
        events.append(
            _event(
                customer=customer,
                amount=round(random.uniform(20, 200), 2),
                city=city, country=country, lat=lat, lon=lon,
                channel="ECOM",
                device_trust=customer.device_trust,
                smartpass_verified=False,
                is_fraud_seed=True,
                ts_override=base_ts + random.uniform(0, 10),
            )
        )
    return events


def fraud_geo_impossible(customer: Customer) -> list[dict]:
    """Two transactions in geographically impossible locations within minutes."""
    home = customer.home_city
    far = random.choice([c for c in CITIES if c[1] != home[1]])
    now = time.time()
    return [
        _event(customer=customer, amount=round(random.uniform(50, 300), 2),
               city=home[0], country=home[1], lat=home[2], lon=home[3],
               channel="POS", device_trust=customer.device_trust,
               smartpass_verified=True, is_fraud_seed=True, ts_override=now),
        _event(customer=customer, amount=round(random.uniform(50, 300), 2),
               city=far[0], country=far[1], lat=far[2], lon=far[3],
               channel="ECOM", device_trust="low",
               smartpass_verified=False, is_fraud_seed=True,
               ts_override=now + random.uniform(120, 480)),  # 2-8 minutes later
    ]


def fraud_amount_anomaly(customer: Customer) -> dict:
    """A single transaction at 20-50x the customer's baseline."""
    multiplier = random.uniform(20, 50)
    amount = customer.baseline_amount * multiplier
    city, country, lat, lon = customer.home_city
    return _event(
        customer=customer, amount=round(amount, 2),
        city=city, country=country, lat=lat, lon=lon,
        channel="ECOM", device_trust=customer.device_trust,
        smartpass_verified=False, is_fraud_seed=True,
    )


def fraud_auth_mismatch(customer: Customer) -> dict:
    """High-value transaction from a low-trust device with no SmartPass verification."""
    city, country, lat, lon = customer.home_city
    return _event(
        customer=customer,
        amount=round(random.uniform(6000, 25000), 2),
        city=city, country=country, lat=lat, lon=lon,
        channel="ECOM",
        device_trust="low",
        smartpass_verified=False,
        is_fraud_seed=True,
    )


def _event(
    *,
    customer: Customer,
    amount: float,
    city: str, country: str, lat: float, lon: float,
    channel: str,
    device_trust: str,
    smartpass_verified: bool,
    is_fraud_seed: bool,
    ts_override: float | None = None,
) -> dict:
    ts = datetime.fromtimestamp(ts_override or time.time(), tz=timezone.utc)
    return {
        "transaction_id":      str(uuid.uuid4()),
        "customer_id":         customer.customer_id,
        "amount":              amount,
        "currency":            "AED",
        "channel":             channel,
        "merchant_category":   random.choice(MERCHANT_CATEGORIES),
        "city":                city,
        "country":             country,
        "lat":                 lat,
        "lon":                 lon,
        "device_trust":        device_trust,
        "smartpass_verified":  smartpass_verified,
        "event_time":          ts.isoformat(),
        # ground-truth label is included only so the dashboard can report
        # precision/recall — the pipeline never reads this field.
        "_is_fraud_seed":      is_fraud_seed,
    }


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def build_producer(bootstrap: str) -> KafkaProducer:
    last_err = None
    for attempt in range(30):
        try:
            return KafkaProducer(
                bootstrap_servers=bootstrap,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                linger_ms=20,
            )
        except NoBrokersAvailable as e:
            last_err = e
            print(f"[generator] Kafka not ready (attempt {attempt+1}/30) — sleeping 2s",
                  flush=True)
            time.sleep(2)
    raise RuntimeError(f"Kafka unreachable: {last_err}")


def main() -> None:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
    topic     = os.environ.get("TOPIC", "transactions")
    eps       = float(os.environ.get("EVENTS_PER_SECOND", "50"))
    fraud_pct = float(os.environ.get("FRAUD_RATIO", "0.03"))

    random.seed(42)
    customers = make_customers(200)
    producer  = build_producer(bootstrap)

    print(f"[generator] producing ~{eps} events/sec to '{topic}' "
          f"(fraud ratio={fraud_pct})", flush=True)

    # graceful shutdown
    stop = {"now": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(now=True))
    signal.signal(signal.SIGINT,  lambda *_: stop.update(now=True))

    interval = 1.0 / eps
    next_tick = time.time()
    sent = 0

    while not stop["now"]:
        cust = random.choice(customers)
        roll = random.random()

        if roll < fraud_pct:
            scenario = random.choice(["velocity", "geo", "anomaly", "auth"])
            if scenario == "velocity":
                events = fraud_velocity(cust)
            elif scenario == "geo":
                events = fraud_geo_impossible(cust)
            elif scenario == "anomaly":
                events = [fraud_amount_anomaly(cust)]
            else:
                events = [fraud_auth_mismatch(cust)]
        else:
            events = [normal_event(cust)]

        for e in events:
            producer.send(topic, key=e["customer_id"], value=e)
            sent += 1

        if sent % 500 == 0:
            print(f"[generator] sent {sent} events", flush=True)

        next_tick += interval
        sleep = next_tick - time.time()
        if sleep > 0:
            time.sleep(sleep)
        else:
            # we're behind; reset cadence
            next_tick = time.time()

    producer.flush()
    producer.close()
    print(f"[generator] shut down cleanly after {sent} events", flush=True)


if __name__ == "__main__":
    sys.exit(main())
