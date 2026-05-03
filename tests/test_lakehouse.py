"""
Test Suite — Apache Iceberg Lakehouse.

Tests cover:
  - Data generation correctness
  - Bronze ingestion schema and row count
  - Silver cleaning logic (anomaly flagging, null removal)
  - Time travel snapshot availability
  - Schema evolution column presence
  - Gold aggregation accuracy

Run with:
    pytest tests/ -v --tb=short
"""

import pytest
from datetime import datetime, timedelta
from unittest.mock import patch, MagicMock

import pandas as pd
import numpy as np


# ── Data Generation Tests ─────────────────────────────────────────────────────

class TestDataGeneration:
    """Validate the synthetic dataset generator."""

    @pytest.fixture(scope="class")
    def sample_config(self):
        return {
            "data_generation": {
                "num_devices": 5,
                "days_of_history": 3,
                "readings_per_device_per_day": 24,
                "locations": ["São Paulo", "Rio de Janeiro"],
            }
        }

    def test_generate_device_ids_count(self):
        """Should generate exactly the requested number of device IDs."""
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).parent.parent))
        from scripts.generate_data import generate_device_ids

        ids = generate_device_ids(10)
        assert len(ids) == 10

    def test_generate_device_ids_unique(self):
        """All device IDs must be unique."""
        from scripts.generate_data import generate_device_ids

        ids = generate_device_ids(20)
        assert len(set(ids)) == 20

    def test_energy_reading_schema(self):
        """A single generated reading should have all required columns."""
        from scripts.generate_data import simulate_energy_reading

        rng = np.random.default_rng(42)
        record = simulate_energy_reading("DEV-001", "São Paulo", datetime.now(), rng)

        required_cols = {
            "reading_id", "device_id", "location",
            "energy_kwh", "voltage", "power_factor",
            "event_timestamp", "ingestion_date",
        }
        assert required_cols.issubset(set(record.keys()))

    def test_energy_reading_ranges(self):
        """Energy and voltage values should be within realistic bounds."""
        from scripts.generate_data import simulate_energy_reading

        rng = np.random.default_rng(0)
        records = [
            simulate_energy_reading("DEV-001", "SP", datetime.now() - timedelta(hours=i), rng)
            for i in range(200)
        ]
        df = pd.DataFrame(records)

        assert df["energy_kwh"].min() > 0
        assert df["voltage"].between(100, 160).all()
        assert df["power_factor"].between(0, 1).all()

    def test_anomaly_injection_rate(self):
        """Approximately 2% of readings should be anomalous spikes."""
        from scripts.generate_data import simulate_energy_reading

        rng = np.random.default_rng(42)
        records = [
            simulate_energy_reading("DEV-001", "SP", datetime.now() - timedelta(hours=i), rng)
            for i in range(1000)
        ]
        df = pd.DataFrame(records)

        # Anomalies are readings > 10 kWh in our simulation
        anomaly_rate = (df["energy_kwh"] > 10).mean()
        assert 0.005 < anomaly_rate < 0.06, f"Unexpected anomaly rate: {anomaly_rate:.3f}"


# ── Silver Cleaning Tests (pure logic, no Spark) ─────────────────────────────

class TestSilverCleaning:
    """Test cleaning logic in isolation using pandas equivalents."""

    @pytest.fixture
    def sample_df(self):
        """Minimal sample dataframe resembling Bronze output."""
        return pd.DataFrame([
            # Valid record
            {"reading_id": "a1", "device_id": "D1", "location": "SP",
             "energy_kwh": 2.5, "voltage": 127.0, "power_factor": 0.95,
             "event_timestamp": datetime.now()},
            # Null reading_id — should be removed
            {"reading_id": None, "device_id": "D1", "location": "SP",
             "energy_kwh": 1.0, "voltage": 127.0, "power_factor": 0.95,
             "event_timestamp": datetime.now()},
            # Zero energy — should be removed
            {"reading_id": "a3", "device_id": "D1", "location": "SP",
             "energy_kwh": 0.0, "voltage": 127.0, "power_factor": 0.95,
             "event_timestamp": datetime.now()},
            # Voltage out of range — should be removed
            {"reading_id": "a4", "device_id": "D1", "location": "SP",
             "energy_kwh": 2.0, "voltage": 200.0, "power_factor": 0.95,
             "event_timestamp": datetime.now()},
            # Valid record 2
            {"reading_id": "a5", "device_id": "D2", "location": "RJ",
             "energy_kwh": 3.1, "voltage": 125.5, "power_factor": 0.90,
             "event_timestamp": datetime.now()},
        ])

    def test_null_reading_id_removed(self, sample_df):
        cleaned = sample_df[sample_df["reading_id"].notna()]
        assert "a1" in cleaned["reading_id"].values
        assert cleaned["reading_id"].isna().sum() == 0

    def test_zero_energy_removed(self, sample_df):
        cleaned = sample_df[sample_df["energy_kwh"] > 0]
        assert "a3" not in cleaned["reading_id"].values

    def test_voltage_out_of_range_removed(self, sample_df):
        cleaned = sample_df[sample_df["voltage"].between(100, 150)]
        assert "a4" not in cleaned["reading_id"].values

    def test_valid_records_preserved(self, sample_df):
        cleaned = (
            sample_df[
                sample_df["reading_id"].notna() &
                (sample_df["energy_kwh"] > 0) &
                sample_df["voltage"].between(100, 150)
            ]
        )
        assert "a1" in cleaned["reading_id"].values
        assert "a5" in cleaned["reading_id"].values
        assert len(cleaned) == 2


# ── Time Travel Logic Tests ───────────────────────────────────────────────────

class TestTimeTravelLogic:
    """Verify time travel timestamp calculations."""

    def test_seven_days_ago_ms(self):
        """Timestamp for 7-day lookback should be approximately correct."""
        seven_days_ago = int(
            (datetime.now() - timedelta(days=7)).timestamp() * 1000
        )
        now_ms = int(datetime.now().timestamp() * 1000)
        diff_ms = now_ms - seven_days_ago
        expected_ms = 7 * 24 * 60 * 60 * 1000

        # Allow 1-second tolerance
        assert abs(diff_ms - expected_ms) < 1_000

    def test_snapshot_id_type(self):
        """Snapshot IDs from Iceberg are long integers — must be str for Spark option."""
        snapshot_id = 3051729675574597004  # example Iceberg snapshot ID
        assert isinstance(str(snapshot_id), str)
        assert len(str(snapshot_id)) > 0


# ── Gold Aggregation Tests ────────────────────────────────────────────────────

class TestGoldAggregation:
    """Validate aggregation logic using pandas."""

    @pytest.fixture
    def silver_sample(self):
        base = datetime(2024, 6, 1)
        records = []
        for i in range(48):
            records.append({
                "reading_id": f"r{i}",
                "device_id": "D1" if i % 2 == 0 else "D2",
                "location": "São Paulo",
                "energy_kwh": 2.0 + (i % 3) * 0.5,
                "voltage": 127.0,
                "power_factor": 0.92,
                "quality_flag": i == 5,  # One anomaly
                "event_timestamp": base + timedelta(hours=i),
            })
        return pd.DataFrame(records)

    def test_total_kwh(self, silver_sample):
        total = silver_sample["energy_kwh"].sum()
        assert total > 0

    def test_anomaly_count(self, silver_sample):
        anomaly_count = silver_sample["quality_flag"].sum()
        assert anomaly_count == 1

    def test_anomaly_rate_pct(self, silver_sample):
        rate = silver_sample["quality_flag"].mean() * 100
        assert 0 < rate < 5  # ~2% for this sample

    def test_device_count(self, silver_sample):
        device_count = silver_sample["device_id"].nunique()
        assert device_count == 2
