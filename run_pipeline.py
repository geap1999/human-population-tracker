"""
run_pipeline.py  |  Human Population Tracker | ESILV MSc A4
------------------------------------------------------------------------------
Run this ONCE after docker compose up to start the two continuous processes:
    1. Submits the Flink streaming job (runs forever inside Docker)
    2. Starts the population event producer (runs in this terminal until Ctrl+C)

After this script is running, open Airflow at http://localhost:8080,
enable the population_tracker DAG, and it will orchestrate Spark + dbt.

Usage:
    python run_pipeline.py              # normal speed
    python run_pipeline.py --mode slow  # slow speed (easy to watch)
    python run_pipeline.py --mode burst # burst speed (load test)
"""

import argparse
import subprocess
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent


def step(msg: str) -> None:
    print(f"\n{'=' * 60}")
    print(f"  {msg}")
    print("=" * 60)


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    print(f"  $ {' '.join(cmd)}")
    return subprocess.run(cmd, check=check, capture_output=False)


def submit_flink() -> None:
    """
    Copy the Flink job file into the running container and submit it as a detached job.

    WHY COPY THEN SUBMIT?
    docker exec can run commands inside an already-running container.
    The Flink image does not have the job file baked in (the file lives in our repo).
    docker cp pushes the file from our host machine into the container filesystem.
    flink run --detached then submits the job to the Flink JobManager and returns
    immediately - the job continues running indefinitely inside Docker even after
    this script exits or Ctrl+C is pressed.

    WHY CHECK FOR "Population_Streaming" BEFORE SUBMITTING?
    Streaming jobs never stop on their own. Submitting the same job twice creates
    two copies running in parallel, double-writing every event to PostgreSQL.
    The check prevents accidental duplication.
    """
    step("Step 1/2 - Submitting Flink Streaming Job")

    job_file = BASE / "jobs" / "02_flink_job.py"
    container = "c5_flink_jm"

    # flink list --running: lists all currently executing Flink jobs.
    # We check for "Population_Streaming" (our job name set in env.execute()).
    result = subprocess.run(
        ["docker", "exec", container, "flink", "list", "--running"],
        capture_output=True, text=True,
    )
    if "Population_Streaming" in result.stdout:
        print("  INFO: Flink job already running - skipping submit.")
        print("  Check status: http://localhost:8082")
        return

    # docker cp: copies a file from the host filesystem into the container.
    # Format: docker cp <host_path> <container>:<container_path>
    run(["docker", "cp", str(job_file), f"{container}:/opt/flink/jobs/02_flink_job.py"])

    # --detached: flink run returns immediately (job stays running inside container).
    # Without --detached, this command would block until the job finishes - never.
    # --pyFiles: makes the jobs/ directory available as a Python module path inside Flink.
    result = run([
        "docker", "exec", container,
        "flink", "run", "--detached",
        "--python", "/opt/flink/jobs/02_flink_job.py",
        "--pyFiles", "/opt/flink/jobs",
    ], check=False)

    if result.returncode != 0:
        print(f"\n  ERROR: flink run failed (exit {result.returncode})")
        print("  Logs: docker compose logs flink-jobmanager")
        sys.exit(result.returncode)

    print("\n  Waiting 5 seconds for job to register...")
    time.sleep(5)
    print("  OK  Flink job is RUNNING - http://localhost:8082")


def start_producer(mode: str) -> None:
    """
    Start the Faker event producer in the foreground - runs until Ctrl+C.

    sys.executable: uses the same Python interpreter that launched run_pipeline.py.
    This ensures the producer inherits the same virtualenv/uv environment
    and can import Faker, kafka-python, etc. without PATH issues.

    Ctrl+C propagates to the subprocess: the producer's KeyboardInterrupt handler
    runs, calls producer.close(), and exits cleanly (no lost buffered messages).
    """
    step(f"Step 2/2 - Starting Event Producer (mode={mode})")
    print("  Publishing population events to Kafka.")
    print("  Press Ctrl+C to stop the producer.\n")

    producer = BASE / "scripts" / "01_produce.py"
    subprocess.run([sys.executable, str(producer), "--mode", mode])


def main() -> None:
    parser = argparse.ArgumentParser(description="Population tracker pipeline startup")
    parser.add_argument(
        "--mode", choices=["slow", "normal", "burst"], default="normal",
        help="Producer speed: slow=1/sec, normal=4/sec, burst=20/sec"
    )
    args = parser.parse_args()

    print("\nPopulation Tracker Pipeline - Startup")
    print("=" * 60)
    print("This script will:")
    print("  1. Submit the Flink streaming job (once, runs forever in Docker)")
    print("  2. Start the population producer (runs here until Ctrl+C)")
    print("")
    print("Once running, go to Airflow to orchestrate Spark + dbt:")
    print("  http://localhost:8080  (admin / admin)")
    print("=" * 60)

    submit_flink()
    start_producer(args.mode)

    print("\nProducer stopped.")
    print("Flink job is still running inside Docker.")
    print("Restart producer anytime: python run_pipeline.py")


if __name__ == "__main__":
    main()
