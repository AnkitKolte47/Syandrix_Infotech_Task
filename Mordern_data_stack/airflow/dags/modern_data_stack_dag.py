from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="modern_data_stack_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["kafka", "spark", "iceberg", "dbt"]
) as dag:

    # -----------------------
    # 1. Kafka Producer Task
    # -----------------------
    kafka_task = BashOperator(
        task_id="kafka_task",
        bash_command="python /opt/project/producer/kafka_producer.py"
    )

    # -----------------------
    # 2. Unified Spark & Iceberg Ingestion Task
    # -----------------------
    spark_task = BashOperator(
    task_id="spark_streaming",
    bash_command="python /opt/project/spark/spark_stream.py"
)

    # -----------------------
    # 3. dbt Transformations
    # -----------------------
    dbt_task = BashOperator(
        task_id="dbt_transformations",
        # Navigate to the project directory first, then call dbt execution commands
        bash_command="cd /opt/project/dbt_project && dbt run --profiles-dir ."
    )

    # -----------------------
    # 4. Great Expectations Validation
    # -----------------------
    validation_task = BashOperator(
        task_id="great_expectations_validation",
        bash_command="python /opt/project/great_expectations/ge_validation.py"
    )

    # -----------------------
    # Fixed Operational Pipeline Flow
    # -----------------------
    kafka_task >> spark_task >> dbt_task >> validation_task