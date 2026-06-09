# setup.py - Human Population Tracker | ESILV MSc A4
#
# Run ONCE before starting the pipeline:
#   python setup.py        (Ubuntu/macOS)
#   uv run python setup.py (recommended - uses the course venv)
#
# What it does:
#   1. Creates all local volume folders needed by docker-compose.yml
#      (pre-creating them prevents Docker from creating them as root on Linux)
#   2. Copies .env.example to .env if .env does not exist yet
#   3. Detects docker socket GID and writes DOCKER_GID to .env
#      (Airflow container needs this group to run 'docker exec')
#   4. Prints next steps + install commands

import logging
import os
import platform
import re
import shutil
import sys
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

BASE = Path(__file__).resolve().parent

FOLDERS = [
    "volumes/kafka",
    "volumes/minio",
    "volumes/spark-jars",
    "volumes/airflow/logs",
    "volumes/airflow/logs/dag_processor",  # pre-create so Docker never owns it as root
    "volumes/airflow/plugins",
    "dbt/population_tracker/logs",    # dbt writes dbt.log here; must be writable by Airflow UID 50000
    "dbt/population_tracker/target",  # dbt writes compiled SQL and manifest here
]

PACKAGES = [
    "faker",
    "kafka-python",
    "minio",
    "dbt-duckdb",
    "streamlit",
    "pandas",
    "plotly",
    "python-dotenv",
    "numpy",
    "pyspark",
    "apache-flink",
]


def create_directories() -> None:
    log.info("Step 1: creating required directories...")
    for folder in FOLDERS:
        path = BASE / folder
        # parents=True: create intermediate directories in one call.
        # exist_ok=True: idempotent - safe to run setup.py more than once.
        path.mkdir(parents=True, exist_ok=True)
        log.info("  directory ready: %s", folder)

    # On Linux, Docker creates bind-mount directories as root if they do not
    # already exist before 'docker compose up'. The airflow user (UID 50000)
    # cannot write to root-owned dirs, causing the dag-processor to crash and
    # DAGs to never appear in the UI.
    #
    # Two-layer fix:
    #   1. HERE  : pre-create dirs as the current user and chmod them now.
    #   2. docker-compose.yml : 'airflow-init' service runs as root at every
    #              'docker compose up' and repeats the chmod (self-healing).
    #
    # On Windows Docker Desktop: volume mounts bypass Linux UID/GID checks,
    # so chmod is a harmless no-op.
    if platform.system() != "Windows":
        for writable in ["volumes/airflow/logs", "volumes/minio", "dbt"]:
            target = BASE / writable
            try:
                os.chmod(target, 0o777)
            except PermissionError:
                pass
            for child in target.rglob("*"):
                try:
                    os.chmod(child, 0o777)
                except PermissionError:
                    pass  # skip files owned by root (created by Docker containers)
            log.info("  %s permissions set to 777", writable)
    else:
        log.info("  Windows detected - skipping chmod (Docker Desktop handles volume permissions)")


def copy_env() -> None:
    log.info("Step 2: creating .env file...")
    env_file    = BASE / ".env"
    env_example = BASE / ".env.example"
    if env_file.exists():
        log.info("  .env already exists - skipping copy")
        return
    if not env_example.exists():
        log.warning("  .env.example not found - create .env manually")
        return
    shutil.copy(env_example, env_file)
    log.info("  Copied .env.example -> .env")


def fix_docker_gid() -> None:
    """Detect the docker socket GID and write DOCKER_GID into .env.

    The Airflow container needs to be in the docker group to run 'docker exec'
    against Spark/Flink containers via /var/run/docker.sock. The GID varies by
    host OS (e.g. 988 on Ubuntu EC2, 0 on some distros) so we detect it here
    and patch .env so docker-compose group_add picks it up correctly.

    Skipped on Windows: Docker Desktop exposes the socket through a named pipe
    and does not use Linux group ownership for access control.
    """
    log.info("Step 3: detecting docker group GID...")
    if platform.system() == "Windows":
        log.info("  Windows detected - skipping DOCKER_GID detection")
        return

    sock = Path("/var/run/docker.sock")
    if not sock.exists():
        log.warning("  /var/run/docker.sock not found - is Docker running?")
        return

    gid = sock.stat().st_gid
    env_file = BASE / ".env"
    if not env_file.exists():
        log.warning("  .env not found - run copy_env() first")
        return

    content = env_file.read_text()
    if re.search(r"^DOCKER_GID=", content, re.MULTILINE):
        content = re.sub(r"^DOCKER_GID=\d+", f"DOCKER_GID={gid}", content, flags=re.MULTILINE)
    else:
        content += f"\nDOCKER_GID={gid}\n"
    env_file.write_text(content)
    log.info("  DOCKER_GID=%d written to .env", gid)


def main() -> None:
    log.info("Human Population Tracker - setup")
    log.info("=" * 40)

    create_directories()
    copy_env()
    fix_docker_gid()

    log.info("=" * 40)
    log.info("Setup complete.")
    log.info("")
    log.info("Next steps:")
    log.info("  1. Build images and start all services (first build ~5-7 min):")
    log.info("       docker compose up -d --build")
    log.info("")
    log.info("  2. Start the population event producer (terminal 1):")
    log.info("       python scripts/01_produce.py")
    log.info("")
    log.info("  3. Submit the Flink streaming job (terminal 2):")
    log.info("       docker exec c5_flink_jm flink run --detached -py /opt/flink/jobs/02_flink_job.py")
    log.info("")
    log.info("  4. Open Airflow and trigger the DAG manually for the first run:")
    log.info("       http://localhost:8080  (admin / admin)")
    log.info("")
    log.info("  5. Open the live dashboard:")
    log.info("       http://localhost:8501")
    log.info("")
    log.info("  Flink UI:      http://localhost:8082")
    log.info("  Spark UI:      http://localhost:8084")
    log.info("  MinIO Console: http://localhost:9001  (minioadmin / minioadmin123)")
    log.info("")
    log.info("Install notebook/local dependencies (from ~/etl-course):")
    pkg_list = " ".join(PACKAGES)
    log.info("  uv add %s", pkg_list)


if __name__ == "__main__":
    main()
