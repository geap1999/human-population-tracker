import subprocess
import sys
import time

def run(cmd):
    print(f"  $ {' '.join(cmd)}")
    subprocess.run(cmd, check=False)

print("\n--- Human Population Tracker Startup ---")
print("1. Submitting PyFlink job for population window counts...")
run(["docker", "exec", "c5_flink_jm", "flink", "run", "--detached", "-py", "/opt/flink/jobs/02_flink_job.py"])

time.sleep(3)
print("\n2. Launching Population Event Producer...")
run([sys.executable, "scripts/01_produce.py", "--mode", "normal"])
