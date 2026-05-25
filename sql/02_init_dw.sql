-- Database: kumparan_dw

-- =============================================================
-- BRONZE LAYER (L0) — Raw data, tidak ada transformasi sama sekali
-- =============================================================
CREATE TABLE IF NOT EXISTS bronze_articles (
    bronze_id        BIGSERIAL PRIMARY KEY,
    etl_run_id       VARCHAR(50)  NOT NULL,     
  
    id               BIGINT,
    title            TEXT,
    content          TEXT,
    published_at     TIMESTAMPTZ,
    author_id        BIGINT,
    created_at       TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ,
    deleted_at       TIMESTAMPTZ,

    -- Metadata ETL (ditambahkan saat load, bukan dari source)
    bronze_loaded_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bronze_run_id    ON bronze_articles (etl_run_id);
CREATE INDEX IF NOT EXISTS idx_bronze_id        ON bronze_articles (id);
CREATE INDEX IF NOT EXISTS idx_bronze_updated   ON bronze_articles (updated_at);

-- =============================================================
-- SILVER LAYER Clean, standardized, enriched
-- =============================================================
CREATE TABLE IF NOT EXISTS silver_articles (
    silver_id        BIGSERIAL PRIMARY KEY,
    etl_run_id       VARCHAR(50)  NOT NULL,

    -- Natural key dari source (bisa ada duplikat antar run, deduplicated saat Gold load)
    article_id       BIGINT       NOT NULL,

    -- L1: Kolom yang sudah dibersihkan (cleaned/standardized)
    title_clean      TEXT         NOT NULL,    
    content_clean    TEXT         NOT NULL,    
    author_id_clean  BIGINT       NOT NULL,    
    published_at     TIMESTAMPTZ,
    created_at       TIMESTAMPTZ  NOT NULL,
    updated_at       TIMESTAMPTZ  NOT NULL,
    deleted_at       TIMESTAMPTZ,

    -- L1: Kolom derived (diturunkan dari data mentah)
    content_length   INT          NOT NULL,   
    is_published     BOOLEAN      NOT NULL,   
    is_deleted       BOOLEAN      NOT NULL,   

    -- L2: Business enrichment (dihitung setelah L1 selesai)
    word_count       INT,                      
    content_category VARCHAR(20),              
    article_status   VARCHAR(20)  NOT NULL,    -- 'published' | 'draft' | 'deleted'
    is_valid_record  BOOLEAN      DEFAULT TRUE,

    -- Metadata Silver
    silver_loaded_at TIMESTAMPTZ  DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_silver_run_id    ON silver_articles (etl_run_id);
CREATE INDEX IF NOT EXISTS idx_silver_article   ON silver_articles (article_id);
CREATE INDEX IF NOT EXISTS idx_silver_status    ON silver_articles (article_status);
CREATE INDEX IF NOT EXISTS idx_silver_valid     ON silver_articles (is_valid_record);

-- =============================================================
-- GOLD LAYER (L3) 
-- =============================================================

-- DIMENSION: dim_date 
-- Pre-populated 2015-01-01 sampai 2030-12-31
CREATE TABLE IF NOT EXISTS dim_date (
    date_id      SERIAL      PRIMARY KEY,
    full_date    DATE        NOT NULL UNIQUE,
    year         SMALLINT    NOT NULL,
    quarter      SMALLINT    NOT NULL,
    month        SMALLINT    NOT NULL,
    month_name   VARCHAR(20) NOT NULL,
    week         SMALLINT    NOT NULL,
    day          SMALLINT    NOT NULL,
    day_of_week  SMALLINT    NOT NULL,
    day_name     VARCHAR(20) NOT NULL,
    is_weekend   BOOLEAN     NOT NULL
);

INSERT INTO dim_date (full_date, year, quarter, month, month_name, week, day, day_of_week, day_name, is_weekend)
SELECT
    d::date,
    EXTRACT(YEAR    FROM d)::SMALLINT,
    EXTRACT(QUARTER FROM d)::SMALLINT,
    EXTRACT(MONTH   FROM d)::SMALLINT,
    TRIM(TO_CHAR(d, 'Month')),
    EXTRACT(WEEK    FROM d)::SMALLINT,
    EXTRACT(DAY     FROM d)::SMALLINT,
    EXTRACT(DOW     FROM d)::SMALLINT,
    TRIM(TO_CHAR(d, 'Day')),
    EXTRACT(DOW FROM d) IN (0, 6)
FROM generate_series('2015-01-01'::date, '2030-12-31'::date, '1 day'::interval) AS d
ON CONFLICT (full_date) DO NOTHING;

CREATE TABLE IF NOT EXISTS dim_author (
    author_key      SERIAL      PRIMARY KEY,
    author_id       BIGINT      NOT NULL UNIQUE,
    dw_inserted_at  TIMESTAMPTZ DEFAULT NOW()
);

-- Surrogate record untuk unknown author
INSERT INTO dim_author (author_id) VALUES (-1) ON CONFLICT (author_id) DO NOTHING;

-- FACT TABLE: fact_articles 
-- Grain: 1 baris per artikel unik (article_id)
-- SCD Type 1: update in-place saat ada perubahan
CREATE TABLE IF NOT EXISTS fact_articles (
    article_key       SERIAL      PRIMARY KEY,
    article_id        BIGINT      NOT NULL UNIQUE,  -- NK dari source

    -- Foreign keys ke dimensi
    author_key        INT         REFERENCES dim_author(author_key),
    published_date_id INT         REFERENCES dim_date(date_id),
    created_date_id   INT         REFERENCES dim_date(date_id),

    -- Atribut dari Silver layer (sudah clean & enriched)
    title             TEXT        NOT NULL,
    content_length    INT         NOT NULL DEFAULT 0,
    word_count        INT,
    content_category  VARCHAR(20),
    article_status    VARCHAR(20) NOT NULL,
    is_published      BOOLEAN     NOT NULL DEFAULT FALSE,
    is_deleted        BOOLEAN     NOT NULL DEFAULT FALSE,
    is_valid_record   BOOLEAN     NOT NULL DEFAULT TRUE,

    -- Timestamps raw (untuk audit/debugging)
    published_at      TIMESTAMPTZ,
    created_at        TIMESTAMPTZ,
    updated_at        TIMESTAMPTZ,
    deleted_at        TIMESTAMPTZ,

    -- Metadata DW
    dw_inserted_at    TIMESTAMPTZ DEFAULT NOW(),
    dw_updated_at     TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_published_date ON fact_articles (published_date_id);
CREATE INDEX IF NOT EXISTS idx_fact_author_key     ON fact_articles (author_key);
CREATE INDEX IF NOT EXISTS idx_fact_status         ON fact_articles (article_status);
CREATE INDEX IF NOT EXISTS idx_fact_is_deleted     ON fact_articles (is_deleted);

CREATE TABLE IF NOT EXISTS etl_watermark (
    table_name      VARCHAR(100) PRIMARY KEY,
    last_loaded_at  TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS etl_quality_log (
    log_id        BIGSERIAL PRIMARY KEY,
    run_id        VARCHAR(50)  NOT NULL,
    layer         VARCHAR(20)  NOT NULL,    -- 'bronze' atau 'silver' atau 'gold'
    check_name    VARCHAR(100) NOT NULL,
    status        VARCHAR(10)  NOT NULL,    -- 'PASS' atau 'FAIL'
    row_count     INT,
    detail        TEXT,
    checked_at    TIMESTAMPTZ DEFAULT NOW()
);

-- =============================================================
-- GOLD ANALYTICAL VIEWS (BI layer)
-- =============================================================

CREATE OR REPLACE VIEW vw_gold_articles_monthly AS
SELECT
    dd.year,
    dd.month,
    dd.month_name,
    COUNT(fa.article_id)                                             AS total_articles,
    COUNT(CASE WHEN fa.article_status = 'published' THEN 1 END)      AS published_count,
    COUNT(CASE WHEN fa.article_status = 'draft'     THEN 1 END)      AS draft_count,
    COUNT(CASE WHEN fa.article_status = 'deleted'   THEN 1 END)      AS deleted_count,
    AVG(fa.content_length)::INT                                      AS avg_content_length,
    AVG(fa.word_count)::INT                                          AS avg_title_words,
    COUNT(DISTINCT fa.author_key)                                    AS unique_authors
FROM fact_articles fa
JOIN dim_date dd ON dd.date_id = fa.created_date_id
WHERE fa.is_valid_record = TRUE
GROUP BY dd.year, dd.month, dd.month_name
ORDER BY dd.year, dd.month;

CREATE OR REPLACE VIEW vw_gold_content_breakdown AS
SELECT
    content_category,
    article_status,
    COUNT(*)                 AS article_count,
    AVG(content_length)::INT AS avg_length,
    AVG(word_count)::INT     AS avg_title_words
FROM fact_articles
WHERE is_valid_record = TRUE
GROUP BY content_category, article_status
ORDER BY content_category, article_status;