
import argparse
import random
from datetime import datetime, timezone
from typing import Optional

import psycopg2
from faker import Faker

DB_CONFIG = {
    "host": "localhost", "port": 5432,
    "dbname": "kumparan_db",
    "user": "kumparan_user", "password": "kumparan_pass",
}

BATCH_SIZE   = 5_000
DEFAULT_ROWS = 100_000
AUTHOR_IDS   = list(range(1, 51))
CATEGORIES   = ["Politik","Ekonomi","Teknologi","Olahraga","Hiburan",
                 "Kesehatan","Pendidikan","Hukum","Sosial","Bisnis"]
PREFIXES     = ["Breaking","Eksklusif","Liputan","Analisis","Opini",
                "Terbaru","Update","Laporan","Investigasi","Riset"]


def rdt(y=2016):
    s = datetime(y, 1, 1, tzinfo=timezone.utc).timestamp()
    e = datetime.now(timezone.utc).timestamp()
    return datetime.fromtimestamp(random.uniform(s, e), tz=timezone.utc)


def make_row(fake):
    created_at   = rdt()
    published_at: Optional[datetime] = created_at if random.random() < 0.92 else None
    author_id: Optional[int]         = random.choice(AUTHOR_IDS) if random.random() > 0.02 else None
    deleted_at: Optional[datetime]   = None
    if random.random() < 0.05:
        deleted_at = datetime.fromtimestamp(
            random.uniform(created_at.timestamp(), datetime.now(timezone.utc).timestamp()),
            tz=timezone.utc
        )
    updated_at = deleted_at if deleted_at else created_at
    title   = f"{random.choice(PREFIXES)}: {fake.catch_phrase()} — {random.choice(CATEGORIES)}"[:200]
    content = "\n\n".join(fake.paragraph(nb_sentences=random.randint(4, 8))
                          for _ in range(random.randint(3, 10)))
    return (title, content, published_at, author_id, created_at, updated_at, deleted_at)


def seed(n):
    print(f"Generating {n:,} rows...")
    fake = Faker("id_ID")
    conn = psycopg2.connect(**DB_CONFIG)
    cur  = conn.cursor()
    done = 0
    for i in range(0, n, BATCH_SIZE):
        batch = [make_row(fake) for _ in range(min(BATCH_SIZE, n - i))]
        cur.executemany(
            "INSERT INTO articles (title,content,published_at,author_id,created_at,updated_at,deleted_at) VALUES (%s,%s,%s,%s,%s,%s,%s)",
            batch
        )
        conn.commit()
        done += len(batch)
        print(f"  {done:,}/{n:,} ({done/n*100:.1f}%)")
    cur.close()
    conn.close()
    print("Done!")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=DEFAULT_ROWS)
    seed(p.parse_args().rows)
