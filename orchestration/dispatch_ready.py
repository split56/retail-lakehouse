import argparse
import json
import subprocess
import time

from pathlib import Path
from uuid import uuid4

from orchestration.manifests import discover_ready_batches
from orchestration.completion import is_completed

ROOT = Path(__file__).resolve().parents[1]
AIRFLOW = ROOT / ".venv-airflow" / "bin" /"airflow"
DAG_ID = "retail_lakehouse"

def trigger_batch(batch_id):
    run_id = f"manifest__{batch_id}__{uuid4().hex[:8]}"
    subprocess.run(
        [
            str(AIRFLOW),
            "dags",
            "trigger",
            DAG_ID,
            "--run-id",
            run_id,
            "--conf",
            json.dumps({"batch_id": batch_id})
        ],
        check=True
    )

    return run_id

def wait_for_completion(run_id, timeout = 3600):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:

        result = subprocess.run(
            [
                str(AIRFLOW),
                "dags",
                "state",
                DAG_ID,
                run_id
            ],
            capture_output=True,
            text=True,
            check=True
        )

        state = result.stdout.trip().splitlines()[-1].lower()
        print(f"{run_id}: {state}", flush=True)
        if state == "success":
            return

        if state == "failed":
            raise RuntimeError(f"DAG run failed: {run_id}")
        time.sleep(10)

    raise TimeoutError(f"DAG run exceeded timeout: {run_id}")

def dispatch(final_stage):
    manifests = discover_ready_batches()
    print(f"Discovered {len(manifests)} ready batches")

    for manifest in manifests:
        batch_id = manifest["batch_id"]
        if is_completed(batch_id, final_stage):
            print(f"SKIP: {batch_id} already completed")
            continue

        print(f"START: {batch_id}")
        run_id = trigger_batch(batch_id)
        wait_for_completion(run_id)
        if not is_completed(batch_id, final_stage):
            raise RuntimeError(
                f"{batch_id}: final ledger validation missing"
            )
        print(f"COMPLETED: {batch_id}")
    print("all ready batches completed")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--final_stage",
        required=True
    )

    args = parser.parse_args()
    dispatch(args.final_stage)