from datetime import datetime, timedelta
import subprocess

from airflow.sdk import DAG, task

PROJECT_DIR = "/home/sreeja/capstone"
PYTHON = f"{PROJECT_DIR}/venv/bin/python"


def run_script(script_name):
    subprocess.run(
        [PYTHON, f"{PROJECT_DIR}/jobs/{script_name}"],
        cwd=PROJECT_DIR,
        check=True
    )


with DAG(
    dag_id="shopflow_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["shopflow", "data-engineering"],
) as dag:

    @task
    def bronze():
        run_script("build_bronze.py")

    @task
    def incremental_silver():
        run_script("incremental_orders.py")

    @task
    def quality_checks():
        run_script("dq_checks.py")

    @task
    def gold():
        run_script("build_gold.py")

    bronze() >> incremental_silver() >> quality_checks() >> gold()
