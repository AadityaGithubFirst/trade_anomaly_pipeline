"""Trade event schema and serialization helpers."""

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone


@dataclass
class TradeEvent:
    symbol:        str
    price:         float
    volume:        int
    trade_id:      str
    timestamp:     str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    exchange:      str = "SIM"
    is_injected:   bool = False   # True when we deliberately inject an anomaly

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, raw: str | bytes) -> "TradeEvent":
        return cls(**json.loads(raw))


# JSON schema (for documentation / schema registry)
TRADE_SCHEMA = {
    "type": "record",
    "name": "TradeEvent",
    "fields": [
        {"name": "symbol",      "type": "string"},
        {"name": "price",       "type": "double"},
        {"name": "volume",      "type": "int"},
        {"name": "trade_id",    "type": "string"},
        {"name": "timestamp",   "type": "string"},
        {"name": "exchange",    "type": "string"},
        {"name": "is_injected", "type": "boolean"},
    ],
}
