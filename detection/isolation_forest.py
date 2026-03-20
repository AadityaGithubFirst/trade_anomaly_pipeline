"""
Online Isolation Forest detector.

Maintains a sliding buffer of recent trades, periodically retrains
the model, and scores incoming trades. Thread-safe.
"""

import threading
import time
from collections import deque
from typing import Optional

import numpy as np
from sklearn.ensemble import IsolationForest

import config


class OnlineIsolationForest:
    def __init__(
        self,
        contamination: float = config.IF_CONTAMINATION,
        warmup_size: int = config.IF_WARMUP_TRADES,
        retrain_interval: int = config.IF_RETRAIN_INTERVAL,
        buffer_size: int = 5000,
    ):
        self.contamination    = contamination
        self.warmup_size      = warmup_size
        self.retrain_interval = retrain_interval
        self.buffer           = deque(maxlen=buffer_size)
        self.model: Optional[IsolationForest] = None
        self._lock            = threading.Lock()
        self._last_train      = 0.0

    # ── Feature extraction ─────────────────────────────────────────────────
    @staticmethod
    def _features(trade: dict) -> list[float]:
        """
        Extract numeric features for the model.
        Features: price, log(volume), price_z (if available), volume_z (if available)
        """
        price    = float(trade.get("price", 0))
        volume   = float(trade.get("volume", 1))
        z_price  = float(trade.get("z_score_price", 0) or 0)
        z_volume = float(trade.get("z_score_volume", 0) or 0)
        return [price, np.log1p(volume), z_price, z_volume]

    # ── Buffer & training ──────────────────────────────────────────────────
    def update(self, trade: dict) -> None:
        """Add trade to buffer and retrain if interval elapsed."""
        with self._lock:
            self.buffer.append(self._features(trade))
            now = time.time()
            should_train = (
                len(self.buffer) >= self.warmup_size and
                (now - self._last_train) >= self.retrain_interval
            )
        if should_train:
            self._retrain()

    def _retrain(self) -> None:
        with self._lock:
            X = np.array(list(self.buffer))
        model = IsolationForest(
            n_estimators=100,
            contamination=self.contamination,
            random_state=42,
            n_jobs=-1,
        )
        model.fit(X)
        with self._lock:
            self.model = model
            self._last_train = time.time()
        print(f"[IsolationForest] Retrained on {len(X):,} samples.")

    # ── Scoring ────────────────────────────────────────────────────────────
    def score(self, trade: dict) -> float:
        """
        Returns anomaly score in [-1, 0] range.
        Scores < -0.1 are considered anomalous (model convention: -1 = outlier).
        Returns 0.0 during warm-up.
        """
        with self._lock:
            if self.model is None:
                return 0.0
            model = self.model
        X = np.array([self._features(trade)])
        return float(model.score_samples(X)[0])

    def is_anomaly(self, trade: dict, threshold: float = -0.1) -> bool:
        return self.score(trade) < threshold

    @property
    def is_ready(self) -> bool:
        with self._lock:
            return self.model is not None
