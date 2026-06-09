from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 6, 5),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'population_tracker',
    default_args=default_args,
    description='Population tracker pipeline (Spark + dbt)',
    schedule=timedelta(minutes=10),
    catchup=False,
    tags=['population'],
) as dag:

    spark_batch = BashOperator(
        task_id='spark_batch',
        bash_command='python /opt/airflow/scripts/03_spark_baseline.py',
    )

    dbt_seed = BashOperator(
        task_id='dbt_seed',
        bash_command='cd /opt/airflow/dbt/population_tracker && dbt seed --profiles-dir . --project-dir .',
    )

    dbt_run = BashOperator(
        task_id='dbt_run',
        bash_command='cd /opt/airflow/dbt/population_tracker && dbt run --profiles-dir . --project-dir .',
    )

    spark_batch >> dbt_seed >> dbt_run
