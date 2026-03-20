"""
Spark Structured Streaming pipeline.

Reads raw trade events from Kafka, computes rolling window stats per symbol,
scores each trade against the Z-score and Isolation Forest detectors, and
writes flagged trades to both Kafka (alerts topic) and PostgreSQL.

Submit with:
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
                   org.postgresql:postgresql:42.7.1 \
        spark/streaming_job.py
"""

import json
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, StringType, StructField, StructType,
)

import config
from detection.zscore_detector import ZScoreDetector
from detection.alert_manager import AlertManager
from db.sink import PostgresSink


# ── Schema ──────────────────────────────────────────────────────────────────
TRADE_SCHEMA = StructType([
    StructField("symbol",      StringType(),  True),
    StructField("price",       DoubleType(),  True),
    StructField("volume",      IntegerType(), True),
    StructField("trade_id",    StringType(),  True),
    StructField("timestamp",   StringType(),  True),
    StructField("exchange",    StringType(),  True),
    StructField("is_injected", BooleanType(), True),
])


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("TradeAnomalyDetector")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )


def read_kafka(spark: SparkSession):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BROKER)
        .option("subscribe", config.TOPIC_TRADES)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_trades(raw_df):
    """Deserialize JSON value and cast timestamp."""
    return (
        raw_df
        .select(F.from_json(F.col("value").cast("string"), TRADE_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_time", F.to_timestamp("timestamp"))
    )


def compute_window_stats(trades_df):
    """
    Tumbling window aggregations per symbol — mean & stddev of price and volume.
    Uses watermark to handle late data.
    """
    return (
        trades_df
        .withWatermark("event_time", "30 seconds")
        .groupBy(
            F.window("event_time", f"{config.WINDOW_SECONDS} seconds"),
            F.col("symbol"),
        )
        .agg(
            F.mean("price").alias("window_price_mean"),
            F.stddev("price").alias("window_price_std"),
            F.mean("volume").alias("window_volume_mean"),
            F.stddev("volume").alias("window_volume_std"),
            F.count("*").alias("window_trade_count"),
        )
    )


def process_batch(batch_df, batch_id: int):
    """foreachBatch sink — score trades and route alerts."""
    if batch_df.isEmpty():
        return

    records = batch_df.collect()
    alert_mgr = AlertManager()
    pg_sink   = PostgresSink()

    for row in records:
        trade = row.asDict()
        z_price  = ZScoreDetector.score(
            trade["price"], trade.get("window_price_mean"), trade.get("window_price_std")
        )
        z_volume = ZScoreDetector.score(
            trade["volume"], trade.get("window_volume_mean"), trade.get("window_volume_std")
        )

        flagged = (
            abs(z_price)  > config.ZSCORE_THRESHOLD or
            abs(z_volume) > config.ZSCORE_THRESHOLD
        )

        if flagged:
            trade["z_score_price"]  = z_price
            trade["z_score_volume"] = z_volume
            trade["alert_reason"]   = (
                "PRICE_SPIKE"    if abs(z_price) > config.ZSCORE_THRESHOLD else
                "VOLUME_ANOMALY" if abs(z_volume) > config.ZSCORE_THRESHOLD else
                "COMBINED"
            )
            alert_mgr.emit(trade)
            pg_sink.write_alert(trade)

    pg_sink.close()


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw      = read_kafka(spark)
    trades   = parse_trades(raw)
    windowed = compute_window_stats(trades)

    # Join raw trades back with window stats for per-trade scoring
    enriched = trades.join(
        windowed,
        on=["symbol"],
        how="left",
    )

    query = (
        enriched.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", "/tmp/spark-checkpoints/trade-anomaly")
        .trigger(processingTime="5 seconds")
        .start()
    )

    print("Streaming pipeline started. Awaiting termination...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
