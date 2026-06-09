import subprocess
import sys
import os

def main():
    print("[dbt] Running dbt for Population Tracker...")
    
    # Check if we should run inside the airflow container which has dbt-duckdb
    _CONTAINER = os.getenv("DBT_CONTAINER", "c5_airflow")
    
    cmd = [
        "docker", "exec", _CONTAINER,
        "bash", "-c",
        "cd /opt/airflow/dbt/population_tracker && "
        "dbt seed --profiles-dir . --project-dir . && "
        "dbt run --profiles-dir . --project-dir ."
    ]
    
    print(f"[dbt] dispatching into container {_CONTAINER} ...")
    result = subprocess.run(cmd, capture_output=True, text=True)
    print(result.stdout)
    print(result.stderr)
    
    if result.returncode == 0:
        print("[dbt] Success.")
    else:
        print("[dbt] Failed.")
        sys.exit(1)

if __name__ == "__main__":
    main()
