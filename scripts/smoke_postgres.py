import os
import sys
import psycopg

HOST = os.getenv("POSTGRES_HOST", "localhost")
PORT = int(os.getenv("POSTGRES_PORT", "5433"))
USER = os.getenv("POSTGRES_USER", "postgres")
PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres123")

def connect(db):
    return psycopg.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, dbname=db, autocommit=True)

with connect(os.getenv("POSTGRES_DB", "game")) as conn:
    cur = conn.cursor()
    cur.execute("SHOW wal_level")
    wal = cur.fetchone()[0]
    cur.execute("CREATE TEMP TABLE smoke (id int, note text)")
    cur.execute("INSERT INTO smoke VALUES (1, 'hello lakehouse')")
    cur.execute("SELECT note FROM smoke WHERE id = 1")
    note = cur.fetchone()[0]

with connect("airflow") as conn:
    conn.cursor().execute("SELECT 1")

if wal != "logical":
    sys.exit(f"FAIL: wal_level is {wal}, expected logical")
if note != "hello lakehouse":
    sys.exit("FAIL: roundtrip mismatch")
print("PASS: game db roundtrip works, airflow db exists, wal_level=logical")