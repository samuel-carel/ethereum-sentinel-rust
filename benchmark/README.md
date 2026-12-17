# Ethereum Sentinel Benchmark

Author: Réda SOUIDI

## Objective

Measure the reception latency of Ethereum transactions
across geographically distributed Rust sentinels.

## Implemented features

- Synthetic transaction generation
- Multi-region simulation
- JSONL transaction parsing
- Transaction deduplication
- Reception latency comparison
- Median, P5 and P95 calculations
- Transaction coverage
- CSV exports
- Automatic charts
- Clock synchronization monitoring
- CPU and memory monitoring
- WebSocket reference collector prototype
- Unit tests

## Environment

- macOS
- Apple Silicon M2
- Python 3.12
- Rust

## Installation

    python3.12 -m venv .venv
    source .venv/bin/activate
    python -m pip install -r requirements.txt

## Run simulation

    python src/reda.py demo --n 100000

Or on macOS:

    ./run_demo.sh

## Run tests

    python -m pytest tests/ -v

## Analyze recorded transactions

    python src/reda.py analyze --folder data/raw/experiment_01

## Methodology

Latency gain is calculated as the reference timestamp
minus the earliest sentinel timestamp.

Positive values indicate an earlier sentinel observation.

## Current limitations

- Synthetic results require validation with real network data.
- Reference node access is required.
- Multi-region deployment remains to be validated.
- Clock synchronization must be verified across all machines.
- Automatic WebSocket reconnection remains to be implemented.

## Project

De Vinci Blockchain
Ethereum Sentinel Rust
Academic year 2026-2027
