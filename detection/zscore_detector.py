"""
Rolling Z-score anomaly detector.

Stateless — takes a value + window stats and returns a z-score.
The windowed stats are computed upstream in Spark.
"""


class ZScoreDetector:
    @staticmethod
    def score(value: float, mean: float | None, std: float | None) -> float:
        """
        Compute z-score for a value given window mean and std.
        Returns 0.0 if stats are unavailable (warm-up period).
        """
        if mean is None or std is None or std == 0:
            return 0.0
        return (value - mean) / std

    @staticmethod
    def is_anomaly(value: float, mean: float | None, std: float | None, threshold: float = 3.0) -> bool:
        return abs(ZScoreDetector.score(value, mean, std)) > threshold
