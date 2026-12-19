
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime

BASE_DIR = "/content/Smart_Student_Performance"
PYTHON = "/usr/bin/python3"

with DAG(
    dag_id="integrated_student_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "student_team",
        "retries": 0
    },
    tags=["spark", "student", "integration"]
) as dag:

    spark_sql = BashOperator(
        task_id="spark_sql_analysis",
        bash_command=f"{PYTHON} {BASE_DIR}/scripts/spark_sql_task.py"
    )

    spark_ml = BashOperator(
        task_id="spark_ml_prediction",
        bash_command=f"{PYTHON} {BASE_DIR}/scripts/spark_ml_task.py"
    )

    spark_streaming = BashOperator(
        task_id="spark_structured_streaming",
        bash_command=f"{PYTHON} {BASE_DIR}/scripts/spark_streaming_task.py"
    )

    spark_sql >> spark_ml >> spark_streaming
