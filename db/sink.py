"""
PostgreSQL sink — writes flagged alerts (and optionally all trades) to the DB.
"""

import psycopg2
from psycopg2.extras import execute_values

import config


class PostgresSink:
    def __init__(self):
        self._conn = psycopg2.connect(
            host=config.DB_HOST,
            port=config.DB_PORT,
            dbname=config.DB_NAME,
            user=config.DB_USER,
            password=config.DB_PASSWORD,
        )
        self._conn.autocommit = False

    def write_alert(self, trade: dict) -> None:
        sql = """
            INSERT INTO anomaly_alerts
                (trade_id, symbol, price, volume, alert_reason,
                 z_score_price, z_score_volume, if_score, is_injected, alert_time)
            VALUES %s
            ON CONFLICT DO NOTHING
        """
        row = [(
            trade.get("trade_id"),
            trade.get("symbol"),
            trade.get("price"),
            trade.get("volume"),
            trade.get("alert_reason"),
            trade.get("z_score_price"),
            trade.get("z_score_volume"),
            trade.get("if_score", 0.0),
            trade.get("is_injected", False),
            trade.get("timestamp"),
        )]
        with self._conn.cursor() as cur:
            execute_values(cur, sql, row)
        self._conn.commit()

    def write_trade(self, trade: dict) -> None:
        sql = """
            INSERT INTO trades (trade_id, symbol, price, volume, exchange, event_time)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (trade_id) DO NOTHING
        """
        with self._conn.cursor() as cur:
            cur.execute(sql, (
                trade.get("trade_id"),
                trade.get("symbol"),
                trade.get("price"),
                trade.get("volume"),
                trade.get("exchange", "SIM"),
                trade.get("timestamp"),
            ))
        self._conn.commit()

    def close(self) -> None:
        if self._conn and not self._conn.closed:
            self._conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
