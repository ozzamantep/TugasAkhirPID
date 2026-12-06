import unittest
from datetime import datetime, timedelta, timezone

import pandas as pd

from src.dags.etl_logic import clean_and_audit_telemetry, compute_sla_windows, reconcile_with_ledger
from src.simulator.generator import TelemetrySimulator


class TestEtlLogic(unittest.TestCase):
    def test_clean_and_audit_catches_all_five_dirty_types(self) -> None:
        sim = TelemetrySimulator(seed=99, dirty_rate=0.2)
        start = datetime(2026, 11, 18, 2, 0, 0, tzinfo=timezone.utc)
        raw_docs = []
        ledger = []
        for i in range(40):
            evs, ldg = sim.generate_tick(start + timedelta(minutes=i), mode="backfill")
            raw_docs.extend(evs)
            ledger.extend(ldg)

        cleaned_df, dq_counts, hb_alerts = clean_and_audit_telemetry(raw_docs)
        reconciled = reconcile_with_ledger(ledger, dq_counts)

        self.assertGreater(len(cleaned_df), 0)
        for anomaly_type in (
            "counter_reset",
            "inconsistent_unit",
            "out_of_range",
            "missing_heartbeat",
            "duplicate_message",
        ):
            row = reconciled[reconciled["anomaly_type"] == anomaly_type].iloc[0]
            self.assertGreater(row["disisipkan_count"], 0, f"Expected injected {anomaly_type}")
            self.assertGreater(row["tertangkap_count"], 0, f"Expected caught {anomaly_type}")
            self.assertEqual(row["tertangkap_count"], row["ditangani_count"])

        # Verify no out-of-range or bps values remain in cleaned_df
        self.assertTrue((cleaned_df["port_in_mbps"].dropna() <= 10_000.0).all())
        self.assertTrue((cleaned_df["packet_loss_pct"].dropna() <= 100.0).all())
        self.assertTrue((cleaned_df["latency_ms"].dropna() >= 0.0).all())
        self.assertGreater(len(hb_alerts), 0)

    def test_compute_sla_windows_flags_violations(self) -> None:
        df = pd.DataFrame(
            [
                {
                    "device_id": "PRB-FIK-01",
                    "device_type": "latency_probe",
                    "building_id": "BLD-FIK",
                    "ts_utc": pd.Timestamp("2026-11-18T03:00:00Z"),
                    "latency_ms": 130.0,
                    "packet_loss_pct": 1.0,
                    "channel_util_pct": None,
                },
                {
                    "device_id": "PRB-FT-01",
                    "device_type": "latency_probe",
                    "building_id": "BLD-FT",
                    "ts_utc": pd.Timestamp("2026-11-18T03:00:00Z"),
                    "latency_ms": 25.0,
                    "packet_loss_pct": 0.2,
                    "channel_util_pct": None,
                },
            ]
        )
        sla_df = compute_sla_windows(df)
        fik_row = sla_df[sla_df["building_id"] == "BLD-FIK"].iloc[0]
        ft_row = sla_df[sla_df["building_id"] == "BLD-FT"].iloc[0]
        self.assertFalse(bool(fik_row["is_sla_compliant"]))
        self.assertTrue(bool(ft_row["is_sla_compliant"]))

    def test_empty_input_and_reconciliation_edge_cases(self) -> None:
        empty_df, empty_counts, empty_alerts = clean_and_audit_telemetry([])
        self.assertTrue(empty_df.empty)
        self.assertEqual(empty_alerts, [])
        self.assertTrue(all(v == 0 for v in empty_counts.values()))

        empty_sla = compute_sla_windows(pd.DataFrame())
        self.assertTrue(empty_sla.empty)

        ledger = [{"anomaly_type": "out_of_range"}, {"anomaly_type": "out_of_range"}]
        reconciled = reconcile_with_ledger(ledger, {"out_of_range": 2})
        oor_row = reconciled[reconciled["anomaly_type"] == "out_of_range"].iloc[0]
        self.assertEqual(int(oor_row["disisipkan_count"]), 2)
        self.assertEqual(int(oor_row["tertangkap_count"]), 2)
        self.assertEqual(float(oor_row["capture_rate_pct"]), 100.0)

    def test_counter_reset_delta_and_packet_loss_sla(self) -> None:
        raw_docs = [
            {
                "device_id": "SW-FIK-01",
                "device_type": "switch",
                "building_id": "BLD-FIK",
                "timestamp": "2026-11-18T03:00:00Z",
                "data": {"port_in_mbps": 200.0, "port_out_mbps": 150.0, "errors": 50, "uptime_s": 5000},
            },
            {
                "device_id": "SW-FIK-01",
                "device_type": "switch",
                "building_id": "BLD-FIK",
                "timestamp": "2026-11-18T03:01:00Z",
                "data": {"port_in_mbps": 210.0, "port_out_mbps": 160.0, "errors": 0, "uptime_s": 0},
            },
            {
                "device_id": "PRB-FIK-01",
                "device_type": "latency_probe",
                "building_id": "BLD-FIK",
                "timestamp": "2026-11-18T03:01:00Z",
                "data": {"latency_ms": 40.0, "packet_loss_pct": 3.5, "target": "core-dc.campus.ac.id"},
            },
        ]
        cleaned_df, counts, _ = clean_and_audit_telemetry(raw_docs)
        self.assertEqual(counts["counter_reset"], 1)
        self.assertTrue((cleaned_df["errors_delta"] >= 0).all())

        sla_df = compute_sla_windows(cleaned_df)
        row = sla_df.iloc[0]
        self.assertFalse(bool(row["is_sla_compliant"]))
        self.assertEqual(row["violation_reason"], "PACKET_LOSS_GT_2PCT")


if __name__ == "__main__":
    unittest.main()
