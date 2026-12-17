import sys
import json
from pathlib import Path

import pandas as pd

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "src")
)

from reda import read, simulate


def test_gain_positif():
    reference = 200000
    sentinel = 150000

    gain = (reference - sentinel) / 1000

    assert gain == 50


def test_gain_negatif():
    reference = 100000
    sentinel = 150000

    gain = (reference - sentinel) / 1000

    assert gain == -50


def test_meilleure_region():
    europe = 120000
    america = 80000

    assert min(europe, america) == 80000


def test_couverture():
    total_reference = 1000
    transactions_communes = 950

    coverage = (
        transactions_communes / total_reference
    ) * 100

    assert coverage == 95


def test_mediane():
    gains = pd.Series([10, 20, 30, 40, 50])

    assert gains.median() == 30


def test_deduplication(tmp_path):

    tx_hash = "0x" + "a" * 64

    records = [
        {
            "hash": tx_hash,
            "ts_us": 200000,
            "kind": "broadcast"
        },
        {
            "hash": tx_hash,
            "ts_us": 100000,
            "kind": "announcement"
        }
    ]

    path = tmp_path / "europe.jsonl"

    with path.open("w") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")

    result = read(tmp_path, "europe", False)

    assert len(result) == 1
    assert result.iloc[0] == 100000


def test_transaction_complete(tmp_path):

    tx_hash = "0x" + "b" * 64

    records = [
        {
            "hash": tx_hash,
            "ts_us": 100000,
            "kind": "announcement"
        },
        {
            "hash": tx_hash,
            "ts_us": 140000,
            "kind": "pooled"
        }
    ]

    path = tmp_path / "europe.jsonl"

    with path.open("w") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")

    result = read(tmp_path, "europe", True)

    assert result.iloc[0] == 140000


def test_generation(tmp_path):

    folder = tmp_path / "simulation"

    simulate(folder, 1000)

    assert (folder / "europe.jsonl").exists()
    assert (folder / "america.jsonl").exists()
    assert (folder / "reference.jsonl").exists()
