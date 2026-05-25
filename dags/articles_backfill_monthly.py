import pendulum
from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from utils.etl_pipeline_factory import ETLPipelineFactory

SOURCE_CONN_ID = "source_db"
DW_CONN_ID     = "dw_db"

with DAG(
    dag_id="kumparan_articles_medallion_backfill",
    default_args={
        "owner"          : "yassmin",
        "depends_on_past": True,
        "retries"        : 2,
        "retry_delay"    : timedelta(minutes=10),
    },
    start_date=pendulum.datetime(2016, 1, 1, tz="Asia/Jakarta"),
    schedule="@monthly",
    catchup=True,
    max_active_runs=2,
    tags=["kumparan", "medallion", "backfill", "historical"],
    description="Medallion Backfill: articles 2016 -> present (monthly chunks)",
) as dag:

    task_bronze = PythonOperator(
        task_id="l0_bronze_ingestion",
        python_callable=ETLPipelineFactory.create_bronze_ingestion(
            SOURCE_CONN_ID, DW_CONN_ID, is_backfill=True
        ),
    )

    task_silver_l1 = PythonOperator(
        task_id="l1_silver_cleaning",
        python_callable=ETLPipelineFactory.create_silver_l1_cleaning(DW_CONN_ID),
    )

    task_silver_l2 = PythonOperator(
        task_id="l2_silver_enrichment",
        python_callable=ETLPipelineFactory.create_silver_l2_enrichment(DW_CONN_ID),
    )

    task_gold = PythonOperator(
        task_id="l3_gold_load",
        python_callable=ETLPipelineFactory.create_gold_load(
            DW_CONN_ID, is_backfill=True
        ),
    )

    task_bronze >> task_silver_l1 >> task_silver_l2 >> task_gold
