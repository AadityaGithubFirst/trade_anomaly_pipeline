"""Unit tests for anomaly detectors."""

import pytest
from detection.zscore_detector import ZScoreDetector
from detection.isolation_forest import OnlineIsolationForest


class TestZScoreDetector:
    def test_normal_trade(self):
        z = ZScoreDetector.score(100.0, mean=100.0, std=1.0)
        assert z == pytest.approx(0.0)

    def test_spike(self):
        z = ZScoreDetector.score(110.0, mean=100.0, std=1.0)
        assert z == pytest.approx(10.0)

    def test_missing_stats_returns_zero(self):
        assert ZScoreDetector.score(100.0, None, None) == 0.0
        assert ZScoreDetector.score(100.0, 100.0, 0.0) == 0.0

    def test_is_anomaly_true(self):
        assert ZScoreDetector.is_anomaly(106.0, 100.0, 1.0, threshold=3.0) is True

    def test_is_anomaly_false(self):
        assert ZScoreDetector.is_anomaly(101.5, 100.0, 1.0, threshold=3.0) is False


class TestIsolationForest:
    def _make_trade(self, price=100.0, volume=10000):
        return {"price": price, "volume": volume, "z_score_price": 0.0, "z_score_volume": 0.0}

    def test_not_ready_before_warmup(self):
        iforest = OnlineIsolationForest(warmup_size=100)
        assert not iforest.is_ready

    def test_score_returns_zero_before_warmup(self):
        iforest = OnlineIsolationForest(warmup_size=100)
        score = iforest.score(self._make_trade())
        assert score == 0.0

    def test_trains_after_warmup(self):
        iforest = OnlineIsolationForest(warmup_size=50, retrain_interval=0)
        import random
        for _ in range(55):
            iforest.update(self._make_trade(
                price=100 + random.gauss(0, 1),
                volume=10000 + random.randint(-500, 500),
            ))
        # Force training check
        assert iforest.is_ready

    def test_anomaly_scores_lower(self):
        iforest = OnlineIsolationForest(warmup_size=50, retrain_interval=0)
        import random
        for _ in range(55):
            iforest.update(self._make_trade(
                price=100 + random.gauss(0, 0.5),
                volume=10000 + random.randint(-200, 200),
            ))
        normal_score  = iforest.score(self._make_trade(price=100.1, volume=10050))
        anomaly_score = iforest.score(self._make_trade(price=200.0, volume=500000))
        assert anomaly_score < normal_score


class TestAlertManager:
    def test_build_alert_keys(self):
        from detection.alert_manager import AlertManager
        trade = {
            "trade_id": "abc", "symbol": "AAPL", "price": 195.0,
            "volume": 50000, "alert_reason": "PRICE_SPIKE",
            "z_score_price": 4.1, "z_score_volume": 0.8,
            "timestamp": "2024-01-01T00:00:00Z", "is_injected": True,
        }
        alert = AlertManager._build_alert(trade)
        assert alert["symbol"] == "AAPL"
        assert alert["alert_reason"] == "PRICE_SPIKE"
        assert "alert_time" in alert
