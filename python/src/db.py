import os
from typing import List, Optional
import psycopg
from src.config import DatabaseConfig, get_db_config


def get_connection(config: Optional[DatabaseConfig] = None) -> psycopg.Connection:
    if config is None:
        config = get_db_config()
    return psycopg.connect(config.conn_str, autocommit=False)


def generate_partition_ddl(partitions: int = 16) -> List[str]:
    ddls = []
    for i in range(partitions):
        ddl = (
            f"CREATE TABLE IF NOT EXISTS invoices_p{i} PARTITION OF invoices "
            f"FOR VALUES WITH (MODULUS {partitions}, REMAINDER {i});"
        )
        ddls.append(ddl)
    return ddls


def init_schema(
    config: Optional[DatabaseConfig] = None,
    partitions: int = 16,
    drop_existing: bool = False,
) -> List[str]:
    if config is None:
        config = get_db_config()

    with get_connection(config) as conn:
        with conn.cursor() as cur:
            if drop_existing:
                cur.execute("DROP TABLE IF EXISTS invoices CASCADE;")

            # Read and execute master table DDL
            schema_path = os.path.join(
                os.path.dirname(os.path.dirname(__file__)), "sql", "schema.sql"
            )
            if not os.path.exists(schema_path):
                schema_path = "sql/schema.sql"

            with open(schema_path, "r", encoding="utf-8") as f:
                cur.execute(f.read())

            for ddl in generate_partition_ddl(partitions):
                cur.execute(ddl)

            conn.commit()

    return [f"invoices_p{i}" for i in range(partitions)]


def create_secondary_indexes(config: Optional[DatabaseConfig] = None) -> None:
    if config is None:
        config = get_db_config()

    indexes = [
        "CREATE INDEX IF NOT EXISTS idx_invoices_customer_id ON invoices (customer_id);",
        "CREATE INDEX IF NOT EXISTS idx_invoices_status ON invoices (status);",
        "CREATE INDEX IF NOT EXISTS idx_invoices_created_at ON invoices (created_at);",
    ]
    with get_connection(config) as conn:
        with conn.cursor() as cur:
            for idx_sql in indexes:
                cur.execute(idx_sql)
        conn.commit()


def get_partition_names(config: Optional[DatabaseConfig] = None) -> List[str]:
    if config is None:
        config = get_db_config()

    query = """
    SELECT inhrelid::regclass::text
    FROM pg_inherits
    JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
    WHERE parent.relname = 'invoices'
    ORDER BY inhrelid::regclass::text;
    """
    with get_connection(config) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            rows = cur.fetchall()
            return [r[0] for r in rows]


def record_benchmark_run(
    config: Optional[DatabaseConfig],
    engine: str,
    phase: str,
    total_records: int,
    workers: int,
    batch_size: int,
    duration_seconds: float,
    avg_ops_per_sec: float,
    peak_memory_mb: float = 0.0,
    avg_cpu_percent: float = 0.0,
) -> None:
    if config is None:
        config = get_db_config()

    query = """
    INSERT INTO benchmark_runs (
        id, engine, phase, total_records, workers, batch_size, duration_seconds, avg_ops_per_sec, peak_memory_mb, avg_cpu_percent
    ) VALUES (
        gen_random_uuid(), %s, %s, %s, %s, %s, %s, %s, %s, %s
    );
    """
    try:
        with get_connection(config) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    query,
                    (
                        engine,
                        phase,
                        total_records,
                        workers,
                        batch_size,
                        round(duration_seconds, 3),
                        round(avg_ops_per_sec, 2),
                        round(peak_memory_mb, 2),
                        round(avg_cpu_percent, 2),
                    ),
                )
            conn.commit()
    except Exception:
        pass

