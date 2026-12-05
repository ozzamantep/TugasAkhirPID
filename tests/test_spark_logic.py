import unittest

from src.spark.streaming_logic import (
    detect_moving_avg_anomaly,
    normalize_bandwidth_mbps,
    sanitize_metric,
)


class TestSparkStreamingLogic(unittest.TestCase):
    def test_normalize_bandwidth_mbps(self) -> None:
        self.assertAlmostEqual(normalize_bandwidth_mbps(0.0), 0.0)
        self.assertAlmostEqual(normalize_bandwidth_mbps(420.5), 420.5)
        self.assertAlmostEqual(normalize_bandwidth_mbps(10_000.0), 10_000.0)
        self.assertAlmostEqual(normalize_bandwidth_mbps(420_500_000.0), 420.5)
        self.assertIsNone(normalize_bandwidth_mbps(None))

    def test_sanitize_metric_bounds(self) -> None:
        self.assertIsNone(sanitize_metric(None, 0.0, 100.0))
        self.assertEqual(sanitize_metric(1.5, 0.0, 100.0), 1.5)
        self.assertEqual(sanitize_metric(0.0, 0.0, 100.0), 0.0)
        self.assertEqual(sanitize_metric(100.0, 0.0, 100.0), 100.0)
        self.assertIsNone(sanitize_metric(125.0, 0.0, 100.0))
        self.assertIsNone(sanitize_metric(-12.0, 0.0, 10000.0))

    def test_detect_moving_avg_anomaly(self) -> None:
        history = [100.0, 102.0, 98.0, 101.0, 99.0, 100.0, 103.0, 97.0, 101.0, 99.0]
        # Insufficient samples (< min_samples) returns None even for a large spike
        self.assertIsNone(detect_moving_avg_anomaly(500.0, history[:9], min_samples=10))
        # Normal value within +/- 3 std
        self.assertIsNone(detect_moving_avg_anomaly(103.0, history))
        # Flash crowd / spike well outside +3 std
        anomaly = detect_moving_avg_anomaly(250.0, history)
        self.assertIsNotNone(anomaly)
        assert anomaly is not None
        self.assertGreater(anomaly["z_score"], 3.0)
        self.assertGreater(anomaly["port_in_mbps"], anomaly["upper_band"])

    def test_detect_moving_avg_anomaly_constant_history_uses_min_std(self) -> None:
        constant_history = [100.0] * 10
        # Within effective_std=1.0 * 3 band -> [97.0, 103.0]
        self.assertIsNone(detect_moving_avg_anomaly(102.5, constant_history))
        # Outside effective_std=1.0 * 3 band -> flagged with z_score=4.0
        anomaly = detect_moving_avg_anomaly(104.0, constant_history)
        self.assertIsNotNone(anomaly)
        assert anomaly is not None
        self.assertAlmostEqual(anomaly["upper_band"], 103.0)
        self.assertAlmostEqual(anomaly["z_score"], 4.0)

    def test_detect_moving_avg_anomaly_lower_band(self) -> None:
        history = [100.0, 102.0, 98.0, 101.0, 99.0, 100.0, 103.0, 97.0, 101.0, 99.0]
        anomaly = detect_moving_avg_anomaly(80.0, history)
        self.assertIsNotNone(anomaly)
        assert anomaly is not None
        self.assertLess(anomaly["z_score"], -3.0)
        self.assertLess(anomaly["port_in_mbps"], anomaly["lower_band"])


if __name__ == "__main__":
    unittest.main()
