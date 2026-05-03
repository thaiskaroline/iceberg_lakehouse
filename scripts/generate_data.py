"""
Synthetic EnergyWatch Data Generator.

Produces realistic IoT energy consumption data simulating
50 devices across 8 Brazilian cities over 90 days.

Usage:
    python scripts/generate_data.py
"""

import uuid
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import numpy as np
import yaml
from loguru import logger


def load_config() -> dict:
    config_path = Path(__file__).parent.parent / "config" / "lakehouse_config.yaml"
    with open(config_path) as f:
        return yaml.safe_load(f)


def generate_device_ids(num_devices: int) -> list[str]:
    """Generate stable device IDs (deterministic for reproducibility)."""
    random.seed(42)
    return [f"DEV-{str(uuid.UUID(int=random.getrandbits(128)))[:8].upper()}" for _ in range(num_devices)]


def simulate_energy_reading(
    device_id: str,
    location: str,
    timestamp: datetime,
    rng: np.random.Generator,
) -> dict:
    """
    Simulate a single IoT energy reading.

    Energy consumption follows a realistic daily pattern:
    - Low at night (0h-6h): 0.5-1.5 kWh
    - Peak in the morning (7h-9h) and evening (18h-22h): 3.0-6.0 kWh
    - Moderate during business hours: 1.5-3.0 kWh
    """
    hour = timestamp.hour
    base_kwh = (
        rng.uniform(3.0, 6.0) if hour in range(7, 10) or hour in range(18, 23)
        else rng.uniform(0.5, 1.5) if hour in range(0, 6)
        else rng.uniform(1.5, 3.0)
    )

    # Add seasonal variation (Brazilian summer = Dec-Feb = higher AC usage)
    month = timestamp.month
    seasonal_factor = 1.3 if month in (12, 1, 2) else 1.0
    energy_kwh = round(base_kwh * seasonal_factor, 4)

    # Voltage fluctuates around 127V (Brazilian standard, single-phase)
    voltage = round(rng.normal(loc=127.0, scale=2.5), 2)

    # Power factor: ideally near 1.0; some devices have lower PF
    power_factor = round(min(1.0, rng.normal(loc=0.92, scale=0.05)), 4)

    # Introduce ~2% anomalous readings (data quality test)
    if rng.random() < 0.02:
        energy_kwh = round(rng.uniform(10.0, 20.0), 4)  # spike

    return {
        "reading_id": str(uuid.uuid4()),
        "device_id": device_id,
        "location": location,
        "energy_kwh": energy_kwh,
        "voltage": voltage,
        "power_factor": power_factor,
        "event_timestamp": timestamp,
        "ingestion_date": timestamp.date(),
    }


def generate_dataset(config: dict) -> pd.DataFrame:
    """Generate the full synthetic dataset."""
    gen_cfg = config["data_generation"]
    rng = np.random.default_rng(seed=42)

    devices = generate_device_ids(gen_cfg["num_devices"])
    locations = gen_cfg["locations"]
    # Assign a fixed location per device
    device_location = {d: random.choice(locations) for d in devices}

    end_date = datetime.now().replace(minute=0, second=0, microsecond=0)
    start_date = end_date - timedelta(days=gen_cfg["days_of_history"])

    records = []
    current = start_date
    total_hours = gen_cfg["days_of_history"] * 24

    logger.info(
        f"Generating {len(devices)} devices × {total_hours} hours "
        f"= ~{len(devices) * total_hours:,} readings"
    )

    while current <= end_date:
        for device_id in devices:
            # Not every device sends every hour (simulate dropouts ~5%)
            if rng.random() > 0.05:
                records.append(
                    simulate_energy_reading(
                        device_id,
                        device_location[device_id],
                        current,
                        rng,
                    )
                )
        current += timedelta(hours=1)

    df = pd.DataFrame(records)
    logger.success(f"Generated {len(df):,} records")
    return df


def save_dataset(df: pd.DataFrame) -> Path:
    """Persist as Parquet in data/raw/."""
    out_dir = Path(__file__).parent.parent / "data" / "raw"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "energy_readings.parquet"
    df.to_parquet(out_path, index=False)
    logger.success(f"Saved to {out_path} ({out_path.stat().st_size / 1_048_576:.1f} MB)")
    return out_path


if __name__ == "__main__":
    config = load_config()
    df = generate_dataset(config)

    # Quick sanity check
    logger.info("\n--- Dataset Preview ---")
    logger.info(f"Shape: {df.shape}")
    logger.info(f"Date range: {df['event_timestamp'].min()} → {df['event_timestamp'].max()}")
    logger.info(f"Locations: {df['location'].unique().tolist()}")
    logger.info(f"Avg energy_kwh: {df['energy_kwh'].mean():.3f}")
    logger.info(f"Null count:\n{df.isnull().sum()}")

    save_dataset(df)
