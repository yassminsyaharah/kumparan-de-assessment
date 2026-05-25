
---

# Kumparan Data Engineer Assessment

Proyek ini mengimplementasikan *pipeline* ETL dengan *Medallion Architecture* (Bronze, Silver, Gold) untuk memproses data artikel dari *database* operasional (PostgreSQL) ke *Data Warehouse* (PostgreSQL).

## Tech Stack

* **Orkestrasi:** Apache Airflow 2.9
* **Database:** PostgreSQL 15 (Source & Data Warehouse)
* **Bahasa:** Python 3.11
* **Infrastruktur:** Docker Compose

## Arsitektur Data

Pipeline dirancang menggunakan pendekatan modular untuk menjamin *scalability* dan *data quality*:

1. **Bronze (L0):** *Raw data ingestion*. Salinan mentah dari sumber tanpa transformasi.
2. **Silver (L1 & L2):** *Standardization & Enrichment*. Pembersihan teks, penanganan nilai NULL, deduplikasi, dan kalkulasi metrik bisnis (*content category*, *word count*).
3. **Gold (L3):** *Analytical Modeling*. Star schema dengan *Fact Table* dan *Dimensions* (Date, Author) untuk keperluan BI dan pelaporan.

## Pipeline Flow

Proses data berjalan dengan urutan dependensi yang ketat:
`l0_bronze_ingestion` -> `l1_silver_cleaning` -> `l2_silver_enrichment` -> `l3_gold_load` -> `quality_checks` -> `hard_delete_sync`

## Deployment & Running

1. **Start Services:**
```bash
docker compose up -d

```

2. **Generate Data (Opsional):**
```bash
pip install faker psycopg2-binary
python scripts/seed_data.py --rows 100000

```


3. **Orkestrasi:**
* Akses Airflow UI di `http://localhost:8080` (admin/admin).
* **Backfill:** Aktifkan `kumparan_articles_medallion_backfill` terlebih dahulu sampai seluruh *run* bulanan (2016–sekarang) selesai. Pause DAG setelah selesai.
* **Hourly:** Aktifkan `kumparan_articles_medallion_hourly` untuk proses inkremental rutin.



## Database Verification

Verifikasi integritas data dapat dilakukan langsung di terminal *warehouse* (port 5433):

```sql
-- Cek statistik bulanan
SELECT * FROM vw_gold_articles_monthly ORDER BY year, month;

-- Cek log kualitas data
SELECT layer, check_name, status, row_count FROM etl_quality_log 
ORDER BY checked_at DESC LIMIT 20;

-- Cek status watermark
SELECT * FROM etl_watermark;

```

## Jawaban Teknis

### 1. Penanganan Data Historis (Sejak 2016)

* **Backfill DAG:** Menggunakan DAG terpisah (`articles_backfill_monthly`) dengan `catchup=True` dan penjadwalan `@monthly` untuk memproses data dalam potongan per bulan.
* **Batch Processing:** Data diproses dalam ukuran *batch* (10.000 baris) untuk menghindari *memory overflow* pada *database*.
* **Resource Management:** `max_active_runs=2` diterapkan untuk memastikan *source database* tetap stabil dan tidak *overload* selama proses *backfill*.

### 2. Rekonsiliasi Hard Delete

Karena *hard delete* di *source* menyebabkan baris data hilang (tidak ada `updated_at` untuk deteksi CDC), dilakukan rekonsiliasi:

* **Mekanisme:** *Task* `hard_delete_sync` membandingkan seluruh `article_id` aktif di *source* dengan ID yang tersimpan di Data Warehouse.
* **Update:** ID yang ditemukan di DW tapi tidak ada di *source* akan ditandai `is_deleted = TRUE` di `fact_articles`.
* **Alternatif Produksi:** Untuk skala jutaan data, direkomendasikan menggunakan *Change Data Capture* (CDC) berbasis Debezium dan Kafka untuk menangkap *event* penghapusan secara *real-time*.

## Catatan Implementasi

* **Idempotency:** Task ETL menggunakan `DELETE` berbasis `etl_run_id` sebelum *insert* untuk menghindari duplikasi data saat *retry*.
* **Atomic Transactions:** Proses *load* ke DW dibungkus dalam *transaction* PostgreSQL untuk menjamin konsistensi.
* **Quality Checks:** Validasi otomatis diintegrasikan di akhir *pipeline*. *Task* akan `FAIL` jika ditemukan data tidak valid (misal: *critical data* NULL atau duplikasi ID), mencegah *bad data* masuk ke layer Gold.