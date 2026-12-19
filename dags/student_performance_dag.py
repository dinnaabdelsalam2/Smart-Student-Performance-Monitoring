
from airflow.sdk import DAG, task
from datetime import datetime, timedelta
from pathlib import Path
import json

BASE = Path("/content/Smart_Student_Performance")

default_args = {
    "owner": "student_team",
    "retries": 1,
    "retry_delay": timedelta(seconds=10)
}

def check_files(path):
    if not path.exists():
        raise FileNotFoundError(str(path))

    if not any(p.is_file() for p in path.rglob("*")):
        raise ValueError(f"Empty folder: {path}")

    print(f"Validated: {path}")
    return str(path)

with DAG(
    dag_id="student_performance_pipeline",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["student", "spark", "ml"]
) as dag:

    @task
    def validate_data():
        return check_files(
            BASE / "results/cleaned_students"
        )

    @task
    def validate_sql():
        for name in [
            "risk_analysis",
            "absence_analysis",
            "study_analysis"
        ]:
            check_files(BASE / "results" / name)

        return "SQL results validated"

    @task
    def validate_model():
        check_files(
            BASE / "models/random_forest_pipeline"
        )

        with open(
            BASE / "models/risk_label_mapping.json"
        ) as f:
            mapping = json.load(f)

        print(mapping)
        return mapping

    @task
    def validate_streaming():
        return check_files(
            BASE / "results/streaming"
        )

    @task
    def generate_report():
        report = {
            "data": "validated",
            "spark_sql": "validated",
            "machine_learning": "validated",
            "streaming": "validated",
            "workflow_status": "success"
        }

        report_path = BASE / "results/airflow_report.json"

        with open(report_path, "w") as f:
            json.dump(report, f, indent=4)

        print(report)
        return str(report_path)

    data = validate_data()
    sql = validate_sql()
    model = validate_model()
    streaming = validate_streaming()
    report = generate_report()

    data >> sql >> model >> streaming >> report
