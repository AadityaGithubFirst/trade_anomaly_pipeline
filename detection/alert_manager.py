"""
Alert manager — formats and routes anomaly alerts to console, file, and Kafka.
"""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

import config


LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(LOG_DIR / "alerts.log"),
    ],
)
logger = logging.getLogger("alerts")


class AlertManager:
    def __init__(self, use_kafka: bool = True):
        self._producer = None
        if use_kafka:
            try:
                self._producer = KafkaProducer(
                    bootstrap_servers=config.KAFKA_BROKER,
                    value_serializer=lambda v: v.encode("utf-8"),
                )
            except Exception:
                logger.warning("Could not connect to Kafka — alerts will log only.")

    def emit(self, trade: dict) -> None:
        alert = self._build_alert(trade)
        self._log(alert)
        if self._producer:
            try:
                self._producer.send(config.TOPIC_ALERTS, value=json.dumps(alert))
            except Exception as e:
                logger.warning(f"Kafka send failed: {e}")

    @staticmethod
    def _build_alert(trade: dict) -> dict:
        return {
            "alert_time":    datetime.now(timezone.utc).isoformat(),
            "trade_id":      trade.get("trade_id"),
            "symbol":        trade.get("symbol"),
            "price":         trade.get("price"),
            "volume":        trade.get("volume"),
            "alert_reason":  trade.get("alert_reason", "UNKNOWN"),
            "z_score_price": round(trade.get("z_score_price", 0), 3),
            "z_score_volume":round(trade.get("z_score_volume", 0), 3),
            "if_score":      round(trade.get("if_score", 0), 3),
            "is_injected":   trade.get("is_injected", False),
        }

    @staticmethod
    def _log(alert: dict) -> None:
        symbol  = alert["symbol"]
        price   = alert["price"]
        volume  = alert["volume"]
        reason  = alert["alert_reason"]
        zp      = alert["z_score_price"]
        zv      = alert["z_score_volume"]
        tag     = " [INJECTED]" if alert["is_injected"] else ""
        logger.info(
            f"[ALERT]{tag} {alert['alert_time']} | {symbol:<5} | "
            f"price=${price:.2f}  vol={volume:,}  "
            f"z_price={zp:+.2f}  z_vol={zv:+.2f}  reason={reason}"
        )
