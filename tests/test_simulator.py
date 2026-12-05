import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.simulator.generator import TelemetrySimulator, is_flash_crowd_active
from src.simulator.topology import CAMPUS_DEVICES, get_building_ids


class TestTopology(unittest.TestCase):
    def test_device_counts_and_buildings(self) -> None:
        self.assertEqual(len(CAMPUS_DEVICES), 24)
        self.assertGreaterEqual(len(get_building_ids()), 3)

        switches = [d for d in CAMPUS_DEVICES if d.device_type == "switch"]
        aps = [d for d in CAMPUS_DEVICES if d.device_type == "access_point"]
        probes = [d for d in CAMPUS_DEVICES if d.device_type == "latency_probe"]
        self.assertEqual(len(switches), 8)
        self.assertEqual(len(aps), 12)
        self.assertEqual(len(probes), 4)


class TestTelemetrySimulator(unittest.TestCase):
    def test_message_schema_and_determinism(self) -> None:
        sim1 = TelemetrySimulator(seed=42, dirty_rate=0.0)
        sim2 = TelemetrySimulator(seed=42, dirty_rate=0.0)
        ts = datetime(2026, 11, 18, 3, 0, 0, tzinfo=timezone.utc)  # 10:00 WIB

        events1, ledger1 = sim1.generate_tick(ts)
        events2, ledger2 = sim2.generate_tick(ts)

        self.assertEqual(len(events1), 24)
        self.assertEqual(len(ledger1), 0)
        self.assertEqual(events1, events2)
        self.assertEqual(ledger1, ledger2)

        for ev in events1:
            self.assertIn("device_id", ev)
            self.assertIn("device_type", ev)
            self.assertIn("building_id", ev)
            self.assertIn("timestamp", ev)
            self.assertTrue(ev["timestamp"].endswith("Z"))
            self.assertIsInstance(ev["data"], dict)

    def test_diurnal_and_flash_crowd_load_profiles(self) -> None:
        sim = TelemetrySimulator(seed=7, dirty_rate=0.0)
        lecture_ts = datetime(2026, 11, 18, 3, 0, 0, tzinfo=timezone.utc)  # 10:00 WIB
        night_ts = datetime(2026, 11, 18, 19, 0, 0, tzinfo=timezone.utc)   # 02:00 WIB

        lecture_events, _ = sim.generate_tick(lecture_ts)
        night_events, _ = sim.generate_tick(night_ts)
        flash_events, _ = sim.generate_tick(lecture_ts, flash_crowd=True)

        avg_lecture_in = sum(
            e["data"]["port_in_mbps"] for e in lecture_events if e["device_type"] == "switch"
        ) / 8
        avg_night_in = sum(
            e["data"]["port_in_mbps"] for e in night_events if e["device_type"] == "switch"
        ) / 8
        avg_flash_lat = sum(
            e["data"]["latency_ms"] for e in flash_events if e["device_type"] == "latency_probe"
        ) / 4

        self.assertGreater(avg_lecture_in, avg_night_in)
        self.assertGreater(avg_flash_lat, 100.0)

    def test_all_five_dirty_types_injected_and_recorded_in_ledger(self) -> None:
        sim = TelemetrySimulator(seed=123, dirty_rate=0.25)
        start = datetime(2026, 11, 18, 2, 0, 0, tzinfo=timezone.utc)

        all_events = []
        all_ledger = []
        for i in range(60):
            events, ledger = sim.generate_tick(start + timedelta(minutes=i))
            all_events.extend(events)
            all_ledger.extend(ledger)

        injected_types = {entry["anomaly_type"] for entry in all_ledger}
        expected_types = {
            "counter_reset",
            "inconsistent_unit",
            "out_of_range",
            "missing_heartbeat",
            "duplicate_message",
        }
        self.assertEqual(injected_types, expected_types)
        self.assertGreater(len(all_events), 0)

    def test_periodic_and_manual_flash_crowd_schedule(self) -> None:
        ts_normal = datetime(2026, 11, 18, 12, 0, 0, tzinfo=timezone.utc)  # 19:00 WIB
        with tempfile.TemporaryDirectory() as tmpdir:
            flag_path = Path(tmpdir) / "flash_crowd.flag"
            # Warm-up window: first 15 min of a 20-min cycle (5-min duration) is False
            self.assertFalse(is_flash_crowd_active(60.0, ts_normal, flag_path, every_min=20, duration_min=5))
            # Last 5 min of the 20-min cycle (15*60 = 900s .. 1199s) is True
            self.assertTrue(is_flash_crowd_active(905.0, ts_normal, flag_path, every_min=20, duration_min=5))
            # Disabled when every_min=0
            self.assertFalse(is_flash_crowd_active(905.0, ts_normal, flag_path, every_min=0, duration_min=5))
            # Manual flag file overrides schedule even when disabled
            flag_path.write_text("on", encoding="utf-8")
            self.assertTrue(is_flash_crowd_active(60.0, ts_normal, flag_path, every_min=0, duration_min=5))

    def test_krs_window_flash_crowd_active(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            flag_path = Path(tmpdir) / "flash_crowd.flag"
            ts_before = datetime(2026, 11, 18, 2, 59, 0, tzinfo=timezone.utc)   # 09:59 WIB
            ts_start = datetime(2026, 11, 18, 3, 0, 0, tzinfo=timezone.utc)     # 10:00 WIB
            ts_inside = datetime(2026, 11, 18, 3, 14, 0, tzinfo=timezone.utc)   # 10:14 WIB
            ts_end = datetime(2026, 11, 18, 3, 15, 0, tzinfo=timezone.utc)      # 10:15 WIB

            self.assertFalse(is_flash_crowd_active(0.0, ts_before, flag_path, every_min=0, duration_min=5))
            self.assertTrue(is_flash_crowd_active(0.0, ts_start, flag_path, every_min=0, duration_min=5))
            self.assertTrue(is_flash_crowd_active(0.0, ts_inside, flag_path, every_min=0, duration_min=5))
            self.assertFalse(is_flash_crowd_active(0.0, ts_end, flag_path, every_min=0, duration_min=5))

    def test_zero_dirty_rate_emits_clean_events_only(self) -> None:
        sim = TelemetrySimulator(seed=99, dirty_rate=0.0)
        start = datetime(2026, 11, 18, 4, 0, 0, tzinfo=timezone.utc)
        for i in range(5):
            events, ledger = sim.generate_tick(start + timedelta(minutes=i))
            self.assertEqual(len(events), 24)
            self.assertEqual(ledger, [])
            for ev in events:
                if ev["device_type"] == "switch":
                    self.assertGreaterEqual(ev["data"]["port_in_mbps"], 0.0)
                    self.assertLessEqual(ev["data"]["port_in_mbps"], 10_000.0)
                elif ev["device_type"] == "latency_probe":
                    self.assertGreaterEqual(ev["data"]["packet_loss_pct"], 0.0)
                    self.assertLessEqual(ev["data"]["packet_loss_pct"], 100.0)

    def test_building_coverage_and_flash_crowd_switch_surge(self) -> None:
        ts = datetime(2026, 11, 18, 8, 0, 0, tzinfo=timezone.utc)  # 15:00 WIB
        normal_events, _ = TelemetrySimulator(seed=21, dirty_rate=0.0).generate_tick(ts, flash_crowd=False)
        surge_events, _ = TelemetrySimulator(seed=21, dirty_rate=0.0).generate_tick(ts, flash_crowd=True)

        self.assertEqual({ev["building_id"] for ev in normal_events}, set(get_building_ids()))
        normal_in = sum(e["data"]["port_in_mbps"] for e in normal_events if e["device_type"] == "switch") / 8
        surge_in = sum(e["data"]["port_in_mbps"] for e in surge_events if e["device_type"] == "switch") / 8
        self.assertGreater(surge_in, normal_in)


if __name__ == "__main__":
    unittest.main()
