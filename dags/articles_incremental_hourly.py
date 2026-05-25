import pendulum
from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from utils.etl_pipeline_factory import ETLPipelineFactory

SOURCE_CONN_ID = "source_db"
DW_CONN_ID     = "dw_db"

with DAG(
    dag_id="kumparan_articles_medallion_hourly",
    default_args={
        "owner"           : "yassmin",
        "depends_on_past" : False,
        "retries"         : 3,
        "retry_delay"     : timedelta(minutes=5),
        "email_on_failure": True,
        "email"           : ["data-engineer@kumparan.com"],
    },
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Jakarta"),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["kumparan", "medallion", "bronze", "silver", "gold", "hourly"],
    description="Medallion ELT (Bronze->Silver->Gold) Incremental Setiap Jam",
) as dag:

    #  L0 BRONZE: raw copy dari source
    task_bronze = PythonOperator(
        task_id="l0_bronze_ingestion",
        python_callable=ETLPipelineFactory.create_bronze_ingestion(
            SOURCE_CONN_ID, DW_CONN_ID, is_backfill=False
        ),
        doc_md="""
        L0 Bronze: Salin data dari source DB ke `bronze_articles`.
        data disimpan persis seperti di source.
        """,
    )

    # L1 SILVER: clean & standardize
    task_silver_l1 = PythonOperator(
        task_id="l1_silver_cleaning",
        python_callable=ETLPipelineFactory.create_silver_l1_cleaning(DW_CONN_ID),
        doc_md="""
        L1 Silver: Baca Bronze-clean- tulis ke `silver_articles`.
        """,
    )

    # L2 SILVER: business enrichment & validation
    task_silver_l2 = PythonOperator(
        task_id="l2_silver_enrichment",
        python_callable=ETLPipelineFactory.create_silver_l2_enrichment(DW_CONN_ID),
        doc_md="""
        L2 Silver: Update `silver_articles` dengan enrichment kolom.
        """,
    )

    # L3 GOLD: upsert ke star schema
    task_gold = PythonOperator(
        task_id="l3_gold_load",
        python_callable=ETLPipelineFactory.create_gold_load(
            DW_CONN_ID, is_backfill=False
        ),
        doc_md="""
        L3 Gold: Baca Silver, resolve dim surrogate keys
        upsert ke `fact_articles`. Update watermark setelah berhasil.
        """,
    )

    #  QUALITY CHECKS 
    task_qc = PythonOperator(
        task_id="quality_checks",
        python_callable=ETLPipelineFactory.create_quality_checks(DW_CONN_ID),
        doc_md="""
        Quality Checks: Validasi Bronze, Silver, Gold.
        """,
    )

    #  HARD DELETE SYNC 
    task_hard_delete = PythonOperator(
        task_id="hard_delete_sync",
        python_callable=ETLPipelineFactory.create_hard_delete_sync(
            SOURCE_CONN_ID, DW_CONN_ID
        ),
        doc_md="""
        Hard Delete Sync: Deteksi artikel yang hilang dari source DB
        (hard-deleted) dan tandai `is_deleted=TRUE` di Gold layer.
        """,
    )

    #  DEPENDENCY CHAIN
    task_bronze >> task_silver_l1 >> task_silver_l2 >> task_gold >> task_qc >> task_hard_delete
