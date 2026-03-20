"""Unit tests for the trade producer and schema."""

import json
import pytest
from producer.schema import TradeEvent
from producer.trade_producer import next_price, next_volume, inject_anomaly


class TestTradeEvent:
    def test_roundtrip_json(self):
        event = TradeEvent(symbol="AAPL", price=187.5, volume=12000, trade_id="test-123")
        restored = TradeEvent.from_json(event.to_json())
        assert restored.symbol == "AAPL"
        assert restored.price  == 187.5
        assert restored.volume == 12000

    def test_to_json_is_valid(self):
        event = TradeEvent(symbol="TSLA", price=183.0, volume=5000, trade_id="t1")
        data = json.loads(event.to_json())
        assert "timestamp" in data
        assert data["exchange"] == "SIM"

    def test_default_not_injected(self):
        event = TradeEvent(symbol="MSFT", price=415.0, volume=8000, trade_id="t2")
        assert event.is_injected is False


class TestPriceSimulation:
    def test_next_price_bounded(self):
        for _ in range(1000):
            p = next_price(100.0, sigma=0.001)
            assert 90 < p < 110, f"Price out of expected range: {p}"

    def test_next_volume_positive(self):
        for symbol in ["AAPL", "TSLA", "GOOGL"]:
            v = next_volume(symbol)
            assert v > 0


class TestAnomalyInjection:
    def test_price_spike(self):
        price, volume, kind = inject_anomaly(100.0, 10000, kind="price_spike")
        assert price > 100.0
        assert kind == "price_spike"

    def test_price_drop(self):
        price, volume, kind = inject_anomaly(100.0, 10000, kind="price_drop")
        assert price < 100.0

    def test_volume_burst(self):
        price, volume, kind = inject_anomaly(100.0, 10000, kind="volume_burst")
        assert volume > 10000

    def test_random_kind_valid(self):
        _, _, kind = inject_anomaly(100.0, 10000, kind="random")
        assert kind in {"price_spike", "price_drop", "volume_burst"}
