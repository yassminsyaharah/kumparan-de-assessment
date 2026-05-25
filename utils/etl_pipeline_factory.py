from __future__ import annotations

import logging
from datetime import datetime
from typing import Optional

from psycopg2.extras import execute_values
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)
TABLE_NAME = "articles"


class ETLPipelineFactory:
    @staticmethod
    def _get_watermark(dw_hook: PostgresHook) -> Optional[datetime]:
        result = dw_hook.get_first(
            "SELECT last_loaded_at FROM etl_watermark WHERE table_name = %s",
            parameters=(TABLE_NAME,)
        )
        wm = result[0] if result else None
        logger.info(f"[Watermark] Current: {wm}")
        return wm

    @staticmethod
    def _set_watermark(dw_hook: PostgresHook, watermark: datetime) -> None:
        dw_hook.run(
            """
            INSERT INTO etl_watermark (table_name, last_loaded_at, updated_at)
            VALUES (%s, %s, NOW())
            ON CONFLICT (table_name) DO UPDATE SET
                last_loaded_at = EXCLUDED.last_loaded_at,
                updated_at     = NOW()
            """,
            parameters=(TABLE_NAME, watermark)
        )
        logger.info(f"[Watermark] Updated to: {watermark}")

    # BRONZE (L0) - Ingest raw data ke bronze_articles

    @staticmethod
    def create_bronze_ingestion(
        source_conn_id: str,
        dw_conn_id: str,
        is_backfill: bool = False
    ):
        def bronze_ingest(**context):
            source_hook = PostgresHook(postgres_conn_id=source_conn_id)
            dw_hook     = PostgresHook(postgres_conn_id=dw_conn_id)

            run_time   = context["data_interval_end"]
            etl_run_id = run_time.strftime("%Y%m%d_%H%M%S")

            if is_backfill:
                window_start = context["data_interval_start"]
                window_end   = context["data_interval_end"]
                logger.info(f"[Bronze] Backfill: {window_start} -> {window_end}")
                query  = """
                    SELECT id, title, content, published_at,
                           author_id, created_at, updated_at, deleted_at
                    FROM articles
                    WHERE updated_at >= %s AND updated_at < %s
                    ORDER BY updated_at ASC
                """
                params = (window_start, window_end)
            else:
                watermark = ETLPipelineFactory._get_watermark(dw_hook)
                if watermark is None:
                    logger.warning("[Bronze] No watermark — full historical load.")
                    query  = """
                        SELECT id, title, content, published_at,
                               author_id, created_at, updated_at, deleted_at
                        FROM articles
                        WHERE updated_at <= %s
                        ORDER BY updated_at ASC
                    """
                    params = (run_time,)
                else:
                    query  = """
                        SELECT id, title, content, published_at,
                               author_id, created_at, updated_at, deleted_at
                        FROM articles
                        WHERE updated_at > %s AND updated_at <= %s
                        ORDER BY updated_at ASC
                    """
                    params = (watermark, run_time)

            records = source_hook.get_records(query, parameters=params)
            logger.info(f"[Bronze] Fetched {len(records)} records from source.")

            if not records:
                logger.info("[Bronze] No new data. Nothing to ingest.")
                context["ti"].xcom_push(key="etl_run_id", value=None)
                return

            # Idempotent- hapus run ini dulu jika ada (aman di-retry)
            dw_hook.run(
                "DELETE FROM bronze_articles WHERE etl_run_id = %s",
                parameters=(etl_run_id,)
            )

            # Insert raw records dengan etl_run_id (tidak ada perubahan kolom)
            bronze_rows = [(etl_run_id,) + r for r in records]
            dw_conn = dw_hook.get_conn()
            with dw_conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO bronze_articles
                        (etl_run_id, id, title, content, published_at,
                         author_id, created_at, updated_at, deleted_at)
                    VALUES %s
                    """,
                    bronze_rows
                )
            dw_conn.commit()
            dw_conn.close()

            logger.info(f"[Bronze] Loaded {len(records)} raw rows -> bronze_articles (run={etl_run_id}).")
            context["ti"].xcom_push(key="etl_run_id", value=etl_run_id)

        return bronze_ingest

    # SILVER L1 — Clean & Standardize dari Bronze

    @staticmethod
    def create_silver_l1_cleaning(dw_conn_id: str):
        def silver_l1_clean(**context):
            etl_run_id = context["ti"].xcom_pull(
                task_ids="l0_bronze_ingestion", key="etl_run_id"
            )
            if not etl_run_id:
                logger.info("[Silver L1] No run_id (no new data). Skipping.")
                return

            dw_hook = PostgresHook(postgres_conn_id=dw_conn_id)

            # Idempotent- hapus Silver run ini dulu
            dw_hook.run(
                "DELETE FROM silver_articles WHERE etl_run_id = %s",
                parameters=(etl_run_id,)
            )

            dw_hook.run(
                """
                INSERT INTO silver_articles (
                    etl_run_id,
                    article_id,
                    title_clean,
                    content_clean,
                    author_id_clean,
                    published_at,
                    created_at,
                    updated_at,
                    deleted_at,
                    content_length,
                    is_published,
                    is_deleted,
                    article_status,
                    silver_loaded_at
                )
                SELECT
                    etl_run_id,
                    id                                                        AS article_id,

                    TRIM(COALESCE(title, ''))                                 AS title_clean,

                    COALESCE(content, '')                                     AS content_clean,

                    COALESCE(author_id, -1)                                   AS author_id_clean,

                    published_at,
                    created_at,
                    updated_at,
                    deleted_at,

                    LENGTH(COALESCE(content, ''))                             AS content_length,

                    (published_at IS NOT NULL)                                AS is_published,
                    (deleted_at   IS NOT NULL)                                AS is_deleted,

                    CASE
                        WHEN deleted_at   IS NOT NULL THEN 'deleted'
                        WHEN published_at IS NOT NULL THEN 'published'
                        ELSE 'draft'
                    END                                                       AS article_status,

                    NOW()
                FROM (
                    -- dedup; kalau article_id muncul lebih dari 1x di Bronze run ini,
                    -- ambil yang updated_at paling baru (row_number = 1)
                    SELECT *,
                           ROW_NUMBER() OVER (
                               PARTITION BY id
                               ORDER BY updated_at DESC
                           ) AS rn
                    FROM bronze_articles
                    WHERE etl_run_id = %s
                      AND id IS NOT NULL          
                      AND created_at IS NOT NULL  
                ) deduped
                WHERE rn = 1
                """,
                parameters=(etl_run_id,)
            )

            count = dw_hook.get_first(
                "SELECT COUNT(*) FROM silver_articles WHERE etl_run_id = %s",
                parameters=(etl_run_id,)
            )[0]
            logger.info(f"[Silver L1] Cleaned & loaded {count} rows -> silver_articles (run={etl_run_id}).")

        return silver_l1_clean


    # SILVER L2 

    @staticmethod
    def create_silver_l2_enrichment(dw_conn_id: str):
        def silver_l2_enrich(**context):
            etl_run_id = context["ti"].xcom_pull(
                task_ids="l0_bronze_ingestion", key="etl_run_id"
            )
            if not etl_run_id:
                logger.info("[Silver L2] No run_id. Skipping.")
                return

            dw_hook = PostgresHook(postgres_conn_id=dw_conn_id)

            dw_hook.run(
                """
                UPDATE silver_articles
                SET
                    -- Jumlah kata di title (split by spasi, filter empty)
                    word_count = array_length(
                        string_to_array(TRIM(title_clean), ' '), 1
                    ),

                    -- Kategori panjang konten
                    content_category = CASE
                        WHEN content_length < 500  THEN 'short'
                        WHEN content_length < 2000 THEN 'medium'
                        ELSE 'long'
                    END,

                    is_valid_record = CASE
                        WHEN TRIM(title_clean) = '' THEN FALSE
                        WHEN article_id < 1         THEN FALSE
                        ELSE TRUE
                    END

                WHERE etl_run_id = %s
                """,
                parameters=(etl_run_id,)
            )

            invalid_count = dw_hook.get_first(
                "SELECT COUNT(*) FROM silver_articles WHERE etl_run_id = %s AND is_valid_record = FALSE",
                parameters=(etl_run_id,)
            )[0]
            logger.info(f"[Silver L2] Enrichment done. Invalid records: {invalid_count} (run={etl_run_id}).")

        return silver_l2_enrich


    # GOLD (L3) — Load Silver dan Star Schema dimensional

    @staticmethod
    def create_gold_load(
        dw_conn_id: str,
        is_backfill: bool = False
    ):
        def gold_load(**context):
            etl_run_id = context["ti"].xcom_pull(
                task_ids="l0_bronze_ingestion", key="etl_run_id"
            )
            if not etl_run_id:
                logger.info("[Gold] No run_id. Skipping.")
                if not is_backfill:
                    dw_hook = PostgresHook(postgres_conn_id=dw_conn_id)
                    ETLPipelineFactory._set_watermark(dw_hook, context["data_interval_end"])
                return

            dw_hook = PostgresHook(postgres_conn_id=dw_conn_id)
            dw_conn = dw_hook.get_conn()

            try:
                with dw_conn.cursor() as cur:

                    # Sync dim_author dari Silver
                    # Insert author_id baru yang belum ada di dimensi
                    cur.execute(
                        """
                        INSERT INTO dim_author (author_id)
                        SELECT DISTINCT author_id_clean
                        FROM silver_articles
                        WHERE etl_run_id = %s
                          AND is_valid_record = TRUE
                        ON CONFLICT (author_id) DO NOTHING
                        """,
                        (etl_run_id,)
                    )

                    # Upsert ke fact_articles
                    # Hanya ambil record valid dari Silver
                    # JOIN ke dim_author dan dim_date untuk resolve surrogate key
                    cur.execute(
                        """
                        INSERT INTO fact_articles (
                            article_id,
                            author_key,
                            published_date_id,
                            created_date_id,
                            title,
                            content_length,
                            word_count,
                            content_category,
                            article_status,
                            is_published,
                            is_deleted,
                            is_valid_record,
                            published_at,
                            created_at,
                            updated_at,
                            deleted_at,
                            dw_inserted_at,
                            dw_updated_at
                        )
                        SELECT
                            s.article_id,

                            da.author_key,

                            dpub.date_id    AS published_date_id,
                            dcre.date_id    AS created_date_id,

                            s.title_clean,
                            s.content_length,
                            s.word_count,
                            s.content_category,
                            s.article_status,
                            s.is_published,
                            s.is_deleted,
                            s.is_valid_record,
                            s.published_at,
                            s.created_at,
                            s.updated_at,
                            s.deleted_at,
                            NOW(),
                            NOW()

                        FROM silver_articles s

                        JOIN dim_author da
                          ON da.author_id = s.author_id_clean

                        LEFT JOIN dim_date dpub
                          ON dpub.full_date = s.published_at::date

                        JOIN dim_date dcre
                          ON dcre.full_date = s.created_at::date

                        WHERE s.etl_run_id      = %s
                          AND s.is_valid_record = TRUE

                        -- SCD Type 1: update in-place kalau article_id sudah ada
                        ON CONFLICT (article_id) DO UPDATE SET
                            author_key        = EXCLUDED.author_key,
                            published_date_id = EXCLUDED.published_date_id,
                            title             = EXCLUDED.title,
                            content_length    = EXCLUDED.content_length,
                            word_count        = EXCLUDED.word_count,
                            content_category  = EXCLUDED.content_category,
                            article_status    = EXCLUDED.article_status,
                            is_published      = EXCLUDED.is_published,
                            is_deleted        = EXCLUDED.is_deleted,
                            updated_at        = EXCLUDED.updated_at,
                            deleted_at        = EXCLUDED.deleted_at,
                            dw_updated_at     = NOW()
                        """,
                        (etl_run_id,)
                    )

                    rows_affected = cur.rowcount

                dw_conn.commit()
                logger.info(f"[Gold] Upserted {rows_affected} rows -> fact_articles (run={etl_run_id}).")

            except Exception as exc:
                dw_conn.rollback()
                logger.error(f"[Gold] Load failed: {exc}")
                raise
            finally:
                dw_conn.close()

            # Update watermark setelah Gold berhasil (hanya incremental)
            if not is_backfill:
                ETLPipelineFactory._set_watermark(dw_hook, context["data_interval_end"])

        return gold_load

    # HARD DELETE SYNC

    @staticmethod
    def create_hard_delete_sync(source_conn_id: str, dw_conn_id: str):
        def sync_hard_deletes(**context):
            source_hook = PostgresHook(postgres_conn_id=source_conn_id)
            dw_hook     = PostgresHook(postgres_conn_id=dw_conn_id)

            source_ids    = {r[0] for r in source_hook.get_records("SELECT id FROM articles")}
            dw_active_ids = {r[0] for r in dw_hook.get_records(
                "SELECT article_id FROM fact_articles WHERE is_deleted = FALSE"
            )}

            deleted_ids = dw_active_ids - source_ids

            if not deleted_ids:
                logger.info("[HardDeleteSync] DW in sync. No orphan records.")
                return

            logger.warning(f"[HardDeleteSync] Found {len(deleted_ids)} hard-deleted articles. Marking...")
            dw_conn = dw_hook.get_conn()
            try:
                with dw_conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE fact_articles
                        SET
                            is_deleted     = TRUE,
                            article_status = 'deleted',
                            deleted_at     = NOW(),
                            dw_updated_at  = NOW()
                        WHERE article_id = ANY(%s)
                          AND is_deleted = FALSE
                        """,
                        (list(deleted_ids),)
                    )
                    logger.info(f"[HardDeleteSync] Marked {cur.rowcount} rows as deleted.")
                dw_conn.commit()
            except Exception as exc:
                dw_conn.rollback()
                raise
            finally:
                dw_conn.close()

        return sync_hard_deletes

    # QUALITY CHECKS

    @staticmethod
    def create_quality_checks(dw_conn_id: str):
        def run_quality_checks(**context):
            etl_run_id = context["ti"].xcom_pull(
                task_ids="l0_bronze_ingestion", key="etl_run_id"
            )
            if not etl_run_id:
                logger.info("No run_id. Skipping quality checks.")
                return

            dw_hook = PostgresHook(postgres_conn_id=dw_conn_id)

            checks = [
                {
                    "layer"   : "bronze",
                    "name"    : "bronze_no_data_ingested",
                    "query"   : "SELECT COUNT(*) FROM bronze_articles WHERE etl_run_id = %s",
                    "params"  : (etl_run_id,),
                    "expect"  : ">0",
                    "critical": True,
                    "desc"    : "Bronze tidak menerima data apapun pada run ini"
                },
                #  Silver checks 
                {
                    "layer"   : "silver",
                    "name"    : "silver_null_title_after_clean",
                    "query"   : """
                        SELECT COUNT(*) FROM silver_articles
                        WHERE etl_run_id = %s AND TRIM(title_clean) = ''
                    """,
                    "params"  : (etl_run_id,),
                    "expect"  : "==0",
                    "critical": False,
                    "desc"    : "Silver memiliki title kosong setelah cleaning (ditandai is_valid_record=FALSE)"
                },
                {
                    "layer"   : "silver",
                    "name"    : "silver_null_content_clean",
                    "query"   : """
                        SELECT COUNT(*) FROM silver_articles
                        WHERE etl_run_id = %s AND content_clean IS NULL
                    """,
                    "params"  : (etl_run_id,),
                    "expect"  : "==0",
                    "critical": True,
                    "desc"    : "content_clean tidak boleh NULL di Silver (L1 cleaning gagal)"
                },
                {
                    "layer"   : "silver",
                    "name"    : "silver_invalid_author_id",
                    "query"   : """
                        SELECT COUNT(*) FROM silver_articles
                        WHERE etl_run_id = %s AND author_id_clean IS NULL
                    """,
                    "params"  : (etl_run_id,),
                    "expect"  : "==0",
                    "critical": True,
                    "desc"    : "author_id_clean tidak boleh NULL di Silver (seharusnya minimal -1)"
                },
                # Gold checks 
                {
                    "layer"   : "gold",
                    "name"    : "gold_null_author_key",
                    "query"   : "SELECT COUNT(*) FROM fact_articles WHERE author_key IS NULL",
                    "params"  : None,
                    "expect"  : "==0",
                    "critical": True,
                    "desc"    : "fact_articles memiliki author_key NULL (surrogate key belum resolve)"
                },
                {
                    "layer"   : "gold",
                    "name"    : "gold_duplicate_article_id",
                    "query"   : """
                        SELECT COUNT(*) FROM (
                            SELECT article_id FROM fact_articles
                            GROUP BY article_id HAVING COUNT(*) > 1
                        ) dups
                    """,
                    "params"  : None,
                    "expect"  : "==0",
                    "critical": True,
                    "desc"    : "Duplikat article_id di fact_articles"
                },
                {
                    "layer"   : "gold",
                    "name"    : "gold_published_without_date",
                    "query"   : """
                        SELECT COUNT(*) FROM fact_articles
                        WHERE is_published = TRUE AND published_date_id IS NULL
                    """,
                    "params"  : None,
                    "expect"  : "==0",
                    "critical": True,
                    "desc"    : "Artikel published tapi published_date_id NULL"
                },
            ]

            dw_conn = dw_hook.get_conn()
            failed_critical = []

            try:
                with dw_conn.cursor() as cur:
                    for chk in checks:
                        if chk["params"]:
                            cur.execute(chk["query"], chk["params"])
                        else:
                            cur.execute(chk["query"])
                        count = cur.fetchone()[0]

                        # Evaluasi pass/fail berdasarkan ekspektasi
                        if chk["expect"] == "==0":
                            passed = (count == 0)
                        elif chk["expect"] == ">0":
                            passed = (count > 0)
                        else:
                            passed = True

                        status = "PASS" if passed else "FAIL"

                        cur.execute(
                            """
                            INSERT INTO etl_quality_log
                                (run_id, layer, check_name, status, row_count, detail)
                            VALUES (%s, %s, %s, %s, %s, %s)
                            """,
                            (etl_run_id, chk["layer"], chk["name"],
                             status, count, chk["desc"])
                        )

                        if not passed:
                            logger.warning(f" {status}: {chk['name']} [{chk['layer']}] -> count={count}")
                            if chk["critical"]:
                                failed_critical.append(chk["name"])
                        else:
                            logger.info(f" PASS: {chk['name']} [{chk['layer']}]")

                dw_conn.commit()

            finally:
                dw_conn.close()

            if failed_critical:
                raise ValueError(
                    f" Critical checks FAILED: {failed_critical}. "
                    f"Lihat tabel etl_quality_log untuk detail."
                )

        return run_quality_checks
