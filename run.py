#!/usr/bin/env python3
"""
PAYMENTS TRANSACTION MONITORING SYSTEM
Master Run Script — Mac / VS Code / Docker

Usage:
    python run.py --all          # Full pipeline
    python run.py --generate     # Data generation only
    python run.py --etl          # ETL only (starts Docker first)
    python run.py --monitor      # Run monitoring scenarios
    python run.py --export       # Export Snowflake-compatible CSVs
    python run.py --down         # Stop Docker containers
"""

import os
import sys
import time
import argparse
import subprocess
from pathlib import Path

ROOT = Path(__file__).parent
sys.path.insert(0, str(ROOT))

DB_ENV = {
    **os.environ,
    "DB_HOST": "localhost",
    "DB_PORT": "5432",
    "DB_NAME": "payments_db",
    "DB_USER": "payments_user",
    "DB_PASS": "payments_pass",
}


def run_cmd(cmd, cwd=None, check=True, env=None):
    print(f"\n▶ {cmd}")
    result = subprocess.run(
        cmd, shell=True, cwd=cwd or ROOT,
        check=check, text=True, env=env or os.environ
    )
    return result


def step_docker_up():
    print("\n" + "="*60)
    print("STEP: Starting Docker containers")
    print("="*60)
    run_cmd("docker compose up -d", cwd=ROOT / "docker")
    print("\nWaiting for PostgreSQL to be ready...")
    time.sleep(20)
    run_cmd("docker compose ps", cwd=ROOT / "docker")


def step_generate():
    print("\n" + "="*60)
    print("STEP: Generating 10M+ synthetic records")
    print("="*60)
    run_cmd("python3 data_generation/generate_data.py", env=DB_ENV)


def step_etl():
    print("\n" + "="*60)
    print("STEP: Running ETL pipeline")
    print("="*60)
    run_cmd("python3 etl/etl_pipeline.py", env=DB_ENV)


def step_monitor():
    print("\n" + "="*60)
    print("STEP: Running monitoring scenarios")
    print("="*60)
    run_cmd("python3 monitoring/monitor.py", env=DB_ENV)


def step_docker_down():
    print("\n" + "="*60)
    print("STEP: Stopping Docker containers")
    print("="*60)
    run_cmd("docker compose down", cwd=ROOT / "docker")


def main():
    parser = argparse.ArgumentParser(
        description="Payments Transaction Monitoring System"
    )
    parser.add_argument("--all",      action="store_true", help="Run full pipeline")
    parser.add_argument("--generate", action="store_true", help="Generate data only")
    parser.add_argument("--etl",      action="store_true", help="Run ETL only")
    parser.add_argument("--monitor",  action="store_true", help="Run monitoring only")
    parser.add_argument("--down",     action="store_true", help="Stop Docker")
    args = parser.parse_args()

    t0 = time.time()

    if args.all:
        step_docker_up()
        step_generate()
        step_etl()
        step_monitor()
    elif args.generate:
        step_generate()
    elif args.etl:
        step_docker_up()
        step_etl()
    elif args.monitor:
        step_monitor()
    elif args.down:
        step_docker_down()
    else:
        parser.print_help()
        return

    elapsed = time.time() - t0
    print(f"\n{'='*60}")
    print(f"COMPLETE — {elapsed:.1f}s")
    print(f"Reports: {ROOT / 'monitoring' / 'reports'}")
    print(f"Logs:    {ROOT / 'monitoring' / 'logs'}")
    print(f"{'='*60}")


if __name__ == "__main__":
    main()
