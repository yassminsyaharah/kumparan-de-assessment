CREATE TABLE IF NOT EXISTS articles (
    id           BIGSERIAL PRIMARY KEY,
    title        TEXT NOT NULL,
    content      TEXT,
    published_at TIMESTAMPTZ,
    author_id    BIGINT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at   TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_articles_updated_at ON articles (updated_at);
CREATE INDEX IF NOT EXISTS idx_articles_author_id  ON articles (author_id);

INSERT INTO articles (title, content, published_at, author_id, created_at, updated_at, deleted_at) VALUES

('Kumparan Hadir: Platform Kolaborasi Jurnalisme Indonesia',
 'kumparan adalah platform media berbasis kolaborasi yang menggabungkan jurnalis profesional dengan kontributor publik.',
 '2016-09-15 08:00:00+07', 1, '2016-09-15 07:30:00+07', '2016-09-15 07:30:00+07', NULL),

('Pilkada DKI 2017: Pendaftaran Calon Gubernur Dibuka',
 'KPU DKI Jakarta resmi membuka pendaftaran pasangan calon gubernur dan wakil gubernur untuk Pilkada 2017.',
 '2016-10-20 09:15:00+07', 2, '2016-10-20 09:00:00+07', '2016-10-20 09:00:00+07', NULL),

('Ekonomi Indonesia Q3 2016: Pertumbuhan 5.02 Persen',
 'Badan Pusat Statistik merilis data pertumbuhan ekonomi Indonesia kuartal ketiga 2016 sebesar 5.02 persen.',
 '2016-11-07 14:00:00+07', 3, '2016-11-07 13:45:00+07', '2016-11-07 13:45:00+07', NULL),

('Anies Baswedan Menang Pilkada DKI 2017',
 'Pasangan Anies-Sandi berhasil memenangkan Pilkada DKI Jakarta 2017 dengan perolehan suara sekitar 57.96 persen.',
 '2017-04-20 10:30:00+07', 1, '2017-04-20 10:00:00+07', '2017-04-20 10:00:00+07', NULL),

('Indonesia Raih 31 Emas di Asian Games 2018',
 'Kontingen Indonesia meraih 31 medali emas, 24 perak, dan 43 perunggu di Asian Games 2018.',
 '2018-09-02 21:00:00+07', 5, '2018-09-02 20:30:00+07', '2018-09-02 20:30:00+07', NULL),

('Pemilu 2019: 192 Juta Pemilih Siap Coblos Hari Ini',
 'Hari pemungutan suara Pemilihan Umum serentak 2019. Sebanyak 192 juta pemilih terdaftar.',
 '2019-04-17 06:00:00+07', 1, '2019-04-17 05:30:00+07', '2019-04-17 05:30:00+07', NULL),

('COVID-19: Indonesia Konfirmasi 2 Kasus Positif Pertama',
 'Presiden Joko Widodo mengumumkan dua kasus pertama COVID-19 di Indonesia.',
 '2020-03-02 15:00:00+07', 3, '2020-03-02 14:30:00+07', '2020-03-02 14:30:00+07', NULL),

('Vaksinasi COVID-19: Jokowi Jadi yang Pertama Divaksin',
 'Program vaksinasi COVID-19 nasional resmi dimulai. Presiden Jokowi suntikan Sinovac pertama.',
 '2021-01-13 10:00:00+07', 5, '2021-01-13 09:30:00+07', '2021-01-13 09:30:00+07', NULL),

('KTT G20 Bali: Pemimpin Dunia Sepakati Deklarasi Bali',
 'Para pemimpin G20 menyepakati Deklarasi Bali mencakup komitmen perdamaian dan transisi energi.',
 '2022-11-16 17:00:00+07', 3, '2022-11-16 16:30:00+07', '2022-11-16 16:30:00+07', NULL),

('Prabowo-Gibran Menang Satu Putaran Pilpres 2024',
 'Prabowo-Gibran ditetapkan sebagai pemenang Pilpres 2024 dengan 58.59 persen suara.',
 '2024-03-20 15:00:00+07', 5, '2024-03-20 14:30:00+07', '2024-03-20 14:30:00+07', NULL),

-- Artikel soft-deleted
('Artikel Klarifikasi yang Ditarik Redaksi',
 'Artikel ini memuat informasi keliru dan ditarik redaksi.',
 '2024-05-10 11:00:00+07', 2, '2024-05-10 10:30:00+07', '2024-05-10 12:00:00+07', '2024-05-10 12:00:00+07'),

-- Artikel dengan data kotor (title ada whitespace, content NULL) — untuk demonstrasi Silver cleaning
('  Berita Dengan Spasi Ekstra Di Judul  ',
 NULL,
 '2024-06-01 09:00:00+07', NULL, '2024-06-01 08:30:00+07', '2024-06-01 08:30:00+07', NULL),

('Teknologi AI di Ruang Redaksi: Peluang dan Tantangan',
 'Kecerdasan buatan kini merambah ruang redaksi Indonesia. Dari penulisan otomatis hingga kurasi konten.',
 NOW() - INTERVAL '30 minutes', 1, NOW() - INTERVAL '1 hour', NOW() - INTERVAL '30 minutes', NULL),

-- Draft belum dipublikasi
('Breaking: Artikel Draft Belum Tayang',
 'Ini artikel masih dalam status draft.',
 NULL, 5, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '2 hours', NULL);
