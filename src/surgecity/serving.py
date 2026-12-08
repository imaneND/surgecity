"""Couche de service (rôle C) : écritures idempotentes vers PostgreSQL (Grafana, Superset)."""
 
import psycopg2
from psycopg2.extras import execute_values
 
from surgecity import config
 
 
def connect():
    return psycopg2.connect(
        host=config.PG_HOST,
        port=config.PG_PORT,
        dbname=config.PG_DB,
        user=config.PG_USER,
        password=config.PG_PASSWORD,
    )
 
 
def upsert(table: str, columns: list[str], keys: list[str], rows: list[tuple]) -> None:
    """INSERT ... ON CONFLICT DO UPDATE : rejouable sans doublon (idempotent)."""
    if not rows:
        return
    cols = ", ".join(columns)
    updates = ", ".join(f"{c}=EXCLUDED.{c}" for c in columns if c not in keys)
    sql = f"INSERT INTO {table} ({cols}) VALUES %s " f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET {updates}"
    with connect() as conn, conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=1000)
 
 
def insert(table: str, columns: list[str], rows: list[tuple]) -> None:
    if not rows:
        return
    sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s"
    with connect() as conn, conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=1000)
 
 
def log_quality(
    pipeline: str,
    dataset: str,
    batch_id: int,
    rows_in: int,
    rows_rejected: int,
    ge_success: bool,
    ge_success_pct: float,
) -> None:
    insert(
        "quality_metrics",
        ["pipeline", "dataset", "batch_id", "rows_in", "rows_valid", "rows_rejected", "ge_success", "ge_success_pct"],
        [(pipeline, dataset, batch_id, rows_in, rows_in - rows_rejected, rows_rejected, ge_success, ge_success_pct)],
    )
