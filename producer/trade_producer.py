"""
Kafka producer — simulates a realistic stock trade feed with
occasional injected anomalies (price spikes, volume bursts).

Usage:
    python producer/trade_producer.py
    python producer/trade_producer.py --symbols AAPL TSLA --rate 100
"""

import argparse
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

import config
from producer.schema import TradeEvent


# ── Price simulation (geometric Brownian motion) ───────────────────────────
def next_price(current: float, sigma: float = 0.001) -> float:
    """Simulate next tick price using GBM with small drift."""
    drift = random.gauss(0, sigma)
    return round(current * (1 + drift), 2)


def next_volume(symbol: str) -> int:
    """Simulate trade volume — log-normal distribution."""
    base = {"AAPL": 10_000, "NVDA": 8_000, "TSLA": 15_000}.get(symbol, 10_000)
    return max(100, int(random.lognormvariate(0, 0.8) * base))


# ── Anomaly injection ──────────────────────────────────────────────────────
def inject_anomaly(price: float, volume: int, kind: str = "random"):
    """Artificially spike price or volume to create detectable anomalies."""
    if kind == "random":
        kind = random.choice(["price_spike", "price_drop", "volume_burst"])

    if kind == "price_spike":
        price = round(price * random.uniform(1.05, 1.15), 2)
    elif kind == "price_drop":
        price = round(price * random.uniform(0.85, 0.95), 2)
    elif kind == "volume_burst":
        volume = volume * random.randint(8, 20)

    return price, volume, kind


# ── Producer ───────────────────────────────────────────────────────────────
def build_producer(broker: str) -> KafkaProducer:
    for attempt in range(10):
        try:
            return KafkaProducer(
                bootstrap_servers=broker,
                value_serializer=lambda v: v.encode("utf-8"),
                acks="all",
                retries=3,
            )
        except NoBrokersAvailable:
            print(f"Kafka not ready, retrying ({attempt + 1}/10)...")
            time.sleep(3)
    raise RuntimeError("Could not connect to Kafka after 10 attempts.")


def run(symbols: list[str], interval_ms: int, anomaly_rate: float):
    producer = build_producer(config.KAFKA_BROKER)
    prices = {s: config.BASE_PRICES.get(s, 100.0) for s in symbols}
    sent = 0

    print(f"Producer started — symbols: {symbols}, interval: {interval_ms}ms")

    try:
        while True:
            symbol = random.choice(symbols)
            price  = next_price(prices[symbol])
            volume = next_volume(symbol)
            injected = False

            if random.random() < anomaly_rate:
                price, volume, kind = inject_anomaly(price, volume)
                injected = True

            prices[symbol] = price

            event = TradeEvent(
                symbol=symbol,
                price=price,
                volume=volume,
                trade_id=str(uuid.uuid4()),
                is_injected=injected,
            )

            producer.send(config.TOPIC_TRADES, value=event.to_json())
            sent += 1

            if sent % 500 == 0:
                print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] "
                      f"Sent {sent:,} trades | Last: {symbol} @ ${price:.2f} "
                      f"vol={volume:,} {'⚠ ANOMALY' if injected else ''}")

            time.sleep(interval_ms / 1000)

    except KeyboardInterrupt:
        print(f"\nShutting down. Total trades sent: {sent:,}")
    finally:
        producer.flush()
        producer.close()


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="+", default=config.SYMBOLS)
    parser.add_argument("--rate",    type=int,   default=config.TRADE_INTERVAL_MS)
    parser.add_argument("--anomaly", type=float, default=config.ANOMALY_INJECT_RATE)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(args.symbols, args.rate, args.anomaly)
