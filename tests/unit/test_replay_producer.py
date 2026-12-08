import json
import os
import random
import sys

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "ingestion"))
import replay_producer as rp  # noqa: E402


def test_target_wall_time_scales_with_speed():
    t0 = pd.Timestamp("2025-11-01 00:00:00")
    t1 = pd.Timestamp("2025-11-01 01:00:00")
    assert rp.target_wall_time(1000.0, t0, t1, 3600) == 1001.0  # 1 h simulée = 1 s
    assert rp.target_wall_time(1000.0, t0, t1, 60) == 1060.0


def test_records_are_json_with_all_columns():
    df = pd.DataFrame({c: [1] for c in rp.COLUMNS})
    df["tpep_pickup_datetime"] = pd.to_datetime(["2025-11-01 08:00:00"])
    df["tpep_dropoff_datetime"] = pd.to_datetime(["2025-11-01 08:10:00"])
    lines = rp.to_records(df, 0.0, 0.0, random.Random(0))
    rec = json.loads(lines[0])
    assert set(rec) == set(rp.COLUMNS) and rec["tpep_pickup_datetime"].startswith("2025-11-01T08:00:00")


def test_dirty_and_duplicates_are_injected():
    df = pd.DataFrame({c: [1.0] * 200 for c in rp.COLUMNS})
    df["tpep_pickup_datetime"] = pd.Timestamp("2025-11-01 08:00:00")
    df["tpep_dropoff_datetime"] = pd.Timestamp("2025-11-01 08:10:00")
    lines = rp.to_records(df, 0.5, 0.5, random.Random(1))
    assert len(lines) > 200  # doublons ajoutés
    assert len(set(lines)) < len(lines)  # lignes identiques présentes


def test_end_to_end_stdout_sink(tmp_path, capsys):
    df = pd.DataFrame({c: [1.0, 2.0, 3.0] for c in rp.COLUMNS})
    df["tpep_pickup_datetime"] = pd.to_datetime(["2025-11-01 08:00", "2025-11-01 08:05", "2025-12-01 08:00"])
    df["tpep_dropoff_datetime"] = df["tpep_pickup_datetime"] + pd.Timedelta(minutes=10)
    f = tmp_path / "t.parquet"
    df.to_parquet(f)
    code = rp.main(
        [
            "--month",
            "2025-11",
            "--file",
            str(f),
            "--sink",
            "stdout",
            "--speed",
            "1000000",
            "--dirty-rate",
            "0",
            "--dup-rate",
            "0",
        ]
    )
    out = capsys.readouterr().out.strip().splitlines()
    assert code == 0 and len(out) == 2  # le 1er décembre est filtré
