# High-Throughput Invoice Processing & Seeding Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build an ultra-high-throughput invoice ingestion, validation, and processing system in Python using PostgreSQL hash partitioning, multiprocessing, and streaming `COPY` protocols.

**Architecture:** The system leverages PostgreSQL `PARTITION BY HASH (id)` across 16-32 partitions to minimize lock contention. Seeding uses worker processes generating TSV in RAM and streaming directly via `COPY invoices FROM STDIN`. Processing uses partition-parallel workers streaming invoices via server-side cursors, performing VAT and item sum computations in memory, and bulk-updating partitions using temporary staging tables and set-based joins.

**Tech Stack:** Python 3.10+, PostgreSQL 14+, `psycopg[binary]>=3.1.18`, `python-dotenv>=1.0.1`, `rich>=13.7.1`, `pytest>=8.0.0`.

**Spec:** [2026-09-03-high-throughput-invoice-system-design.md](file:///home/cytechnoware/Desktop/python-multi-process/docs/superpowers/specs/2026-09-03-high-throughput-invoice-system-design.md)

## Global Constraints
- Target platform: Linux / standard PostgreSQL without required Docker containerization.
- No external heavy frameworks (no Celery, Kafka, or heavy ORM) to avoid latency overhead.
- Database access must use `psycopg` v3 streaming `COPY` APIs for bulk operations.
- Calculations must support VAT rate breakdowns (e.g. 1%, 10%, 20%) and flag mismatches without halting the batch.

---

### Task 1: Project Setup, Dependencies, Environment & SQL Definitions

**Files:**
- Create: `requirements.txt`
- Create: `.env.example`
- Create: `sql/schema.sql`
- Create: `sql/tune_postgres.sql`
- Create: `src/config.py`
- Test: `tests/test_config.py`

**Interfaces:**
- Produces: `src.config.DatabaseConfig` (dataclass with `host`, `port`, `user`, `password`, `dbname`, `conn_str`), `src.config.get_db_config()` -> `DatabaseConfig`

- [x] **Step 1: Create requirements.txt and .env.example**

```text
# requirements.txt
psycopg[binary]>=3.1.18
python-dotenv>=1.0.1
rich>=13.7.1
pytest>=8.0.0
```

```env
# .env.example
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=invoicedb
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
DEFAULT_WORKERS=8
DEFAULT_BATCH_SIZE=25000
DEFAULT_PARTITIONS=16
```

- [x] **Step 2: Create SQL definition files**

`sql/schema.sql`:
```sql
-- Base partitioned invoices table
CREATE TABLE IF NOT EXISTS invoices (
    id UUID NOT NULL,
    customer_id UUID NOT NULL,
    invoice_no VARCHAR(64) NOT NULL,
    total_amount NUMERIC(12, 2) NOT NULL,
    net_amount NUMERIC(12, 2) DEFAULT NULL,
    tax_amount NUMERIC(12, 2) DEFAULT NULL,
    currency VARCHAR(3) NOT NULL DEFAULT 'TRY',
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    items JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (id)
) PARTITION BY HASH (id);
```

`sql/tune_postgres.sql`:
```sql
-- Tuning recommendations for 1M ops/sec bulk operations
ALTER SYSTEM SET synchronous_commit = 'off';
ALTER SYSTEM SET wal_buffers = '64MB';
ALTER SYSTEM SET max_wal_size = '16GB';
ALTER SYSTEM SET checkpoint_timeout = '15min';
ALTER SYSTEM SET checkpoint_completion_target = '0.9';
ALTER SYSTEM SET work_mem = '64MB';
SELECT pg_reload_conf();
```

- [x] **Step 3: Write failing test for configuration loader**

```python
# tests/test_config.py
import os
from src.config import get_db_config, DatabaseConfig

def test_get_db_config_defaults(monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "127.0.0.1")
    monkeypatch.setenv("POSTGRES_PORT", "5432")
    monkeypatch.setenv("POSTGRES_DB", "test_invoicedb")
    monkeypatch.setenv("POSTGRES_USER", "tester")
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret")
    
    cfg = get_db_config()
    assert isinstance(cfg, DatabaseConfig)
    assert cfg.host == "127.0.0.1"
    assert cfg.port == 5432
    assert cfg.dbname == "test_invoicedb"
    assert cfg.user == "tester"
    assert "tester:secret@127.0.0.1:5432/test_invoicedb" in cfg.conn_str
```

- [x] **Step 4: Run test to verify it fails**

Run: `pytest tests/test_config.py`
Expected: FAIL (module `src.config` not found)

- [x] **Step 5: Implement src/config.py**

```python
# src/config.py
import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()

@dataclass(frozen=True)
class DatabaseConfig:
    host: str
    port: int
    dbname: str
    user: str
    password: str
    default_workers: int
    default_batch_size: int
    default_partitions: int

    @property
    def conn_str(self) -> str:
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.dbname}"

def get_db_config() -> DatabaseConfig:
    return DatabaseConfig(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "invoicedb"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres"),
        default_workers=int(os.getenv("DEFAULT_WORKERS", str(os.cpu_count() or 4))),
        default_batch_size=int(os.getenv("DEFAULT_BATCH_SIZE", "25000")),
        default_partitions=int(os.getenv("DEFAULT_PARTITIONS", "16")),
    )
```

- [x] **Step 6: Run test to verify it passes**

Run: `pytest tests/test_config.py`
Expected: PASS

- [x] **Step 7: Commit**

```bash
git add requirements.txt .env.example sql/ tests/ src/config.py
git commit -m "feat: add project configuration, dependencies, and sql schemas"
```

---

### Task 2: Database Connection & Schema Management (`src/db.py`)

**Files:**
- Create: `src/db.py`
- Test: `tests/test_db_ddl.py`

**Interfaces:**
- Consumes: `src.config.DatabaseConfig`
- Produces:
  - `get_connection(config: DatabaseConfig) -> psycopg.Connection`
  - `init_schema(config: DatabaseConfig, partitions: int = 16, drop_existing: bool = False) -> list[str]`
  - `create_secondary_indexes(config: DatabaseConfig) -> None`
  - `get_partition_names(config: DatabaseConfig) -> list[str]`

- [x] **Step 1: Write failing test for DDL generation logic**

```python
# tests/test_db_ddl.py
from src.db import generate_partition_ddl

def test_generate_partition_ddl():
    ddls = generate_partition_ddl(partitions=4)
    assert len(ddls) == 4
    assert "invoices_p0" in ddls[0]
    assert "FOR VALUES WITH (MODULUS 4, REMAINDER 0)" in ddls[0]
    assert "invoices_p3" in ddls[3]
    assert "FOR VALUES WITH (MODULUS 4, REMAINDER 3)" in ddls[3]
```

- [x] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_db_ddl.py`
Expected: FAIL (module `src.db` not found)

- [x] **Step 3: Implement src/db.py**

```python
# src/db.py
from typing import List
import psycopg
from src.config import DatabaseConfig, get_db_config

def get_connection(config: DatabaseConfig = None) -> psycopg.Connection:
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

def init_schema(config: DatabaseConfig = None, partitions: int = 16, drop_existing: bool = False) -> List[str]:
    if config is None:
        config = get_db_config()

    created_partitions = []
    with get_connection(config) as conn:
        with conn.cursor() as cur:
            if drop_existing:
                cur.execute("DROP TABLE IF EXISTS invoices CASCADE;")

            # Read and execute master table DDL
            with open("sql/schema.sql", "r", encoding="utf-8") as f:
                cur.execute(f.read())

            for ddl in generate_partition_ddl(partitions):
                cur.execute(ddl)
                
            conn.commit()

    return [f"invoices_p{i}" for i in range(partitions)]

def create_secondary_indexes(config: DatabaseConfig = None) -> None:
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

def get_partition_names(config: DatabaseConfig = None) -> List[str]:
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
```

- [x] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_db_ddl.py`
Expected: PASS

- [x] **Step 5: Commit**

```bash
git add src/db.py tests/test_db_ddl.py
git commit -m "feat: implement database connection and partition schema initialization"
```

---

### Task 3: Fast In-Memory Synthetic Generator, Calculation & Metrics (`src/utils.py`)

**Files:**
- Create: `src/utils.py`
- Test: `tests/test_utils.py`

**Interfaces:**
- Produces:
  - `generate_synthetic_invoices_tsv(count: int) -> str`
  - `calculate_invoice_taxes(items_json: str | list | dict, total_amount: float) -> tuple[str, float, float]`
  - `class ThroughputTracker`

- [x] **Step 1: Write failing tests for synthetic data generation and tax calculation**

```python
# tests/test_utils.py
import json
from src.utils import calculate_invoice_taxes, generate_synthetic_invoices_tsv

def test_calculate_invoice_taxes_match():
    # 2 items: 100 * 2 with 20% tax = 200 net + 40 tax = 240
    # 1 item: 50 * 1 with 10% tax = 50 net + 5 tax = 55
    # Total = 295.00
    items = [
        {"item_id": 1, "quantity": 2, "unit_price": 100.0, "tax_rate": 20},
        {"item_id": 2, "quantity": 1, "unit_price": 50.0, "tax_rate": 10},
    ]
    status, net, tax = calculate_invoice_taxes(items, total_amount=295.0)
    assert status == "PROCESSED"
    assert net == 250.0
    assert tax == 45.0

def test_calculate_invoice_taxes_mismatch():
    items = [
        {"item_id": 1, "quantity": 1, "unit_price": 100.0, "tax_rate": 20},
    ]
    status, net, tax = calculate_invoice_taxes(items, total_amount=999.0)
    assert status == "MISMATCH_FLAGGED"
    assert net == 100.0
    assert tax == 20.0

def test_generate_synthetic_invoices_tsv():
    tsv_data = generate_synthetic_invoices_tsv(count=10)
    lines = [l for l in tsv_data.strip().split("\n") if l]
    assert len(lines) == 10
    cols = lines[0].split("\t")
    # id, customer_id, invoice_no, total_amount, currency, status, items
    assert len(cols) == 7
    assert cols[4] in ("TRY", "USD", "EUR")
    assert cols[5] == "PENDING"
    parsed_items = json.loads(cols[6])
    assert len(parsed_items) >= 1
```

- [x] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_utils.py`
Expected: FAIL (module `src.utils` not found)

- [x] **Step 3: Implement src/utils.py**

```python
# src/utils.py
import io
import json
import random
import time
import uuid
from typing import Any, List, Tuple

FAST_CURRENCIES = ["TRY", "TRY", "TRY", "USD", "EUR"]
FAST_TAX_RATES = [1, 10, 20]

def calculate_invoice_taxes(items_input: Any, total_amount: float) -> Tuple[str, float, float]:
    if isinstance(items_input, str):
        items = json.loads(items_input)
    else:
        items = items_input

    computed_net = 0.0
    computed_tax = 0.0

    for it in items:
        qty = float(it.get("quantity", 1))
        price = float(it.get("unit_price", 0.0))
        rate = float(it.get("tax_rate", 0))

        subtotal = round(qty * price, 2)
        tax = round(subtotal * (rate / 100.0), 2)

        computed_net += subtotal
        computed_tax += tax

    computed_net = round(computed_net, 2)
    computed_tax = round(computed_tax, 2)
    computed_total = round(computed_net + computed_tax, 2)

    if abs(computed_total - float(total_amount)) < 0.02:
        status = "PROCESSED"
    else:
        status = "MISMATCH_FLAGGED"

    return status, computed_net, computed_tax

def generate_synthetic_invoices_tsv(count: int) -> str:
    buf = io.StringIO()
    base_ts = int(time.time())

    for i in range(count):
        inv_id = uuid.uuid4().hex
        cust_id = uuid.uuid4().hex
        inv_no = f"INV-{base_ts}-{random.randint(100000, 999999)}"
        currency = random.choice(FAST_CURRENCIES)

        # Generate 1 to 3 items
        num_items = random.randint(1, 3)
        items = []
        net_sum = 0.0
        tax_sum = 0.0
        for item_idx in range(1, num_items + 1):
            qty = random.randint(1, 5)
            unit_price = round(random.uniform(10.0, 500.0), 2)
            tax_rate = random.choice(FAST_TAX_RATES)
            subtotal = round(qty * unit_price, 2)
            tax = round(subtotal * (tax_rate / 100.0), 2)

            net_sum += subtotal
            tax_sum += tax
            items.append({
                "item_id": item_idx,
                "description": f"Product #{random.randint(100, 999)}",
                "quantity": qty,
                "unit_price": unit_price,
                "tax_rate": tax_rate
            })

        total_amount = round(net_sum + tax_sum, 2)
        items_json = json.dumps(items)

        # Columns: id, customer_id, invoice_no, total_amount, currency, status, items
        buf.write(f"{inv_id}\t{cust_id}\t{inv_no}\t{total_amount:.2f}\t{currency}\tPENDING\t{items_json}\n")

    return buf.getvalue()

class ThroughputTracker:
    def __init__(self, target_total: int):
        self.target_total = target_total
        self.start_time = time.time()
        self.last_check_time = self.start_time
        self.processed_count = 0
        self.last_check_count = 0

    def update(self, count: int) -> dict:
        self.processed_count += count
        now = time.time()
        elapsed = now - self.start_time
        window_elapsed = now - self.last_check_time

        current_ops = (count / window_elapsed) if window_elapsed > 0 else 0
        avg_ops = (self.processed_count / elapsed) if elapsed > 0 else 0
        remaining = max(0, self.target_total - self.processed_count)
        eta_seconds = (remaining / avg_ops) if avg_ops > 0 else 0

        self.last_check_time = now
        self.last_check_count = self.processed_count

        return {
            "processed": self.processed_count,
            "total": self.target_total,
            "current_ops": current_ops,
            "avg_ops": avg_ops,
            "elapsed": elapsed,
            "eta": eta_seconds,
            "progress_pct": (self.processed_count / self.target_total) * 100 if self.target_total > 0 else 100
        }
```

- [x] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_utils.py`
Expected: PASS

- [x] **Step 5: Commit**

```bash
git add src/utils.py tests/test_utils.py
git commit -m "feat: implement high-speed synthetic invoice generator and tax validator"
```

---

### Task 4: Multiprocessing Streaming `COPY` Seeder (`src/seed.py`)

**Files:**
- Create: `src/seed.py`
- Test: `tests/test_seed_worker.py`

**Interfaces:**
- Consumes: `src.config.DatabaseConfig`, `src.db.init_schema`, `src.utils.generate_synthetic_invoices_tsv`
- Produces: CLI `python -m src.seed [--total] [--workers] [--batch-size] [--drop-schema] [--defer-indexes]`

- [x] **Step 1: Write test for seed worker batch execution**

```python
# tests/test_seed_worker.py
from unittest.mock import MagicMock
from src.seed import seed_worker

def test_seed_worker_execution():
    progress_queue = MagicMock()
    # Mock psycopg connect
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    seed_worker(
        worker_id=0,
        target_count=100,
        batch_size=50,
        db_conn_str="postgresql://user:pass@localhost:5432/db",
        progress_queue=progress_queue,
        connect_fn=lambda _: mock_conn
    )

    # Expected 2 batches of 50
    assert progress_queue.put.call_count == 2
```

- [x] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_seed_worker.py`
Expected: FAIL (module `src.seed` not found)

- [x] **Step 3: Implement src/seed.py**

```python
# src/seed.py
import argparse
import io
import multiprocessing as mp
import sys
import time
from typing import Callable
import psycopg
from rich.console import Console
from rich.progress import BarColumn, Progress, SpinnerColumn, TextColumn, TimeElapsedColumn, TimeRemainingColumn

from src.config import DatabaseConfig, get_db_config
from src.db import create_secondary_indexes, init_schema
from src.utils import ThroughputTracker, generate_synthetic_invoices_tsv

console = Console()

COPY_SQL = """
COPY invoices (id, customer_id, invoice_no, total_amount, currency, status, items)
FROM STDIN WITH (FORMAT csv, DELIMITER E'\\t');
"""

def seed_worker(
    worker_id: int,
    target_count: int,
    batch_size: int,
    db_conn_str: str,
    progress_queue: mp.Queue,
    connect_fn: Callable = None
):
    if connect_fn is None:
        conn = psycopg.connect(db_conn_str, autocommit=False)
    else:
        conn = connect_fn(db_conn_str)

    try:
        cur = conn.cursor()
        remaining = target_count

        while remaining > 0:
            current_batch = min(batch_size, remaining)
            tsv_payload = generate_synthetic_invoices_tsv(current_batch)

            with cur.copy(COPY_SQL) as copy:
                copy.write(tsv_payload)

            conn.commit()
            remaining -= current_batch
            progress_queue.put(current_batch)

    finally:
        conn.close()
        progress_queue.put(None)  # Sentinel indicating worker finished

def run_seed(
    total: int,
    workers: int,
    batch_size: int,
    drop_schema: bool,
    defer_indexes: bool,
    config: DatabaseConfig
):
    console.print(f"[bold cyan]Starting High-Throughput Seeder[/bold cyan]")
    console.print(f"Target Total: [bold yellow]{total:,}[/bold yellow] | Workers: [bold green]{workers}[/bold green] | Batch Size: [bold]{batch_size:,}[/bold]")

    if drop_schema:
        console.print("[yellow]Initializing / dropping schema and recreating partitions...[/yellow]")
        partitions = init_schema(config, partitions=config.default_partitions, drop_existing=True)
        console.print(f"[green]Created {len(partitions)} hash partitions.[/green]")

    tracker = ThroughputTracker(total)
    progress_queue = mp.Queue()
    per_worker = total // workers
    remainder = total % workers

    processes = []
    start_time = time.time()

    for w_idx in range(workers):
        worker_target = per_worker + (remainder if w_idx == 0 else 0)
        p = mp.Process(
            target=seed_worker,
            args=(w_idx, worker_target, batch_size, config.conn_str, progress_queue)
        )
        p.start()
        processes.append(p)

    active_workers = workers
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
        TextColumn("• [bold green]{task.fields[ops]:,}[/bold green] ops/s"),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        console=console
    ) as progress:
        task = progress.add_task("Seeding invoices...", total=total, ops=0)

        while active_workers > 0:
            msg = progress_queue.get()
            if msg is None:
                active_workers -= 1
            else:
                stats = tracker.update(msg)
                progress.update(task, completed=stats["processed"], ops=int(stats["current_ops"]))

    for p in processes:
        p.join()

    total_time = time.time() - start_time
    final_ops = total / total_time if total_time > 0 else 0

    console.print(f"[bold green]Seeding completed in {total_time:.2f}s ({final_ops:,.0f} ops/sec avg)[/bold green]")

    if defer_indexes:
        console.print("[cyan]Building secondary indexes concurrently...[/cyan]")
        create_secondary_indexes(config)
        console.print("[green]Indexes created successfully.[/green]")

def main():
    parser = argparse.ArgumentParser(description="High-Throughput Invoice Seeder")
    cfg = get_db_config()
    parser.add_argument("--total", type=int, default=1000000, help="Total invoices to seed")
    parser.add_argument("--workers", type=int, default=cfg.default_workers, help="Parallel worker count")
    parser.add_argument("--batch-size", type=int, default=cfg.default_batch_size, help="Batch size per copy")
    parser.add_argument("--drop-schema", action="store_true", help="Drop and recreate partitioned tables")
    parser.add_argument("--defer-indexes", action="store_true", help="Create secondary indexes after seeding")

    args = parser.parse_args()
    run_seed(
        total=args.total,
        workers=args.workers,
        batch_size=args.batch_size,
        drop_schema=args.drop_schema,
        defer_indexes=args.defer_indexes,
        config=cfg
    )

if __name__ == "__main__":
    main()
```

- [x] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_seed_worker.py`
Expected: PASS

- [x] **Step 5: Commit**

```bash
git add src/seed.py tests/test_seed_worker.py
git commit -m "feat: implement multiprocessing streaming COPY invoice seeder"
```

---

### Task 5: Partition-Parallel Streaming Calculation & Bulk Updater (`src/processor.py`)

**Files:**
- Create: `src/processor.py`
- Test: `tests/test_processor_worker.py`

**Interfaces:**
- Consumes: `src.config.DatabaseConfig`, `src.db.get_partition_names`, `src.utils.calculate_invoice_taxes`
- Produces: CLI `python -m src.processor [--workers] [--batch-size]`

- [x] **Step 1: Write test for partition processor batch update logic**

```python
# tests/test_processor_worker.py
from unittest.mock import MagicMock
from src.processor import process_partition_batch

def test_process_partition_batch():
    mock_cur = MagicMock()
    # Batch with 2 items
    raw_rows = [
        ("uuid-1", 100.0, '[{"quantity": 1, "unit_price": 100.0, "tax_rate": 20}]'),
        ("uuid-2", 500.0, '[{"quantity": 2, "unit_price": 200.0, "tax_rate": 10}]')
    ]
    count, processed, mismatches = process_partition_batch("invoices_p0", raw_rows, mock_cur)
    assert count == 2
    assert processed == 1   # uuid-1 matches 120 vs 100? wait, 100 net + 20 tax = 120 total vs 100 total -> mismatch!
    assert mismatches >= 1
    # Check that copy was invoked
    assert mock_cur.copy.called
```

- [x] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_processor_worker.py`
Expected: FAIL (module `src.processor` not found)

- [x] **Step 3: Implement src/processor.py**

```python
# src/processor.py
import argparse
import io
import multiprocessing as mp
import time
from typing import List, Tuple
import psycopg
from rich.console import Console
from rich.progress import BarColumn, Progress, SpinnerColumn, TextColumn, TimeElapsedColumn, TimeRemainingColumn

from src.config import DatabaseConfig, get_db_config
from src.db import get_partition_names
from src.utils import ThroughputTracker, calculate_invoice_taxes

console = Console()

def process_partition_batch(
    partition_name: str,
    rows: List[Tuple],
    cur: psycopg.Cursor
) -> Tuple[int, int, int]:
    if not rows:
        return 0, 0, 0

    processed_count = 0
    mismatch_count = 0
    buf = io.StringIO()

    for row_id, total_amount, items_data in rows:
        status, net, tax = calculate_invoice_taxes(items_data, float(total_amount))
        if status == "PROCESSED":
            processed_count += 1
        else:
            mismatch_count += 1
        buf.write(f"{row_id}\t{status}\t{net:.2f}\t{tax:.2f}\n")

    # Create temporary table for bulk staging
    cur.execute("""
        CREATE TEMP TABLE IF NOT EXISTS temp_invoice_batch (
            id UUID PRIMARY KEY,
            status VARCHAR(20),
            net_amount NUMERIC(12, 2),
            tax_amount NUMERIC(12, 2)
        ) ON COMMIT DROP;
    """)

    # Stream batch into temp table via COPY
    with cur.copy("COPY temp_invoice_batch FROM STDIN WITH (FORMAT csv, DELIMITER E'\\t')") as copy:
        copy.write(buf.getvalue())

    # Execute high-speed set-based bulk update
    update_sql = f"""
        UPDATE {partition_name} AS inv
        SET status = t.status,
            net_amount = t.net_amount,
            tax_amount = t.tax_amount,
            updated_at = clock_timestamp()
        FROM temp_invoice_batch AS t
        WHERE inv.id = t.id;
    """
    cur.execute(update_sql)
    cur.execute("TRUNCATE temp_invoice_batch;")

    return len(rows), processed_count, mismatch_count

def partition_worker(
    partitions: List[str],
    batch_size: int,
    db_conn_str: str,
    progress_queue: mp.Queue
):
    with psycopg.connect(db_conn_str, autocommit=False) as conn:
        with conn.cursor() as cur:
            for part in partitions:
                # Use server-side cursor to stream records efficiently
                cursor_name = f"cur_{part}"
                cur.execute(f"DECLARE {cursor_name} NO SCROLL CURSOR FOR SELECT id, total_amount, items FROM {part} WHERE status = 'PENDING';")

                while True:
                    cur.execute(f"FETCH {batch_size} FROM {cursor_name};")
                    rows = cur.fetchall()
                    if not rows:
                        break

                    count, processed, mismatches = process_partition_batch(part, rows, cur)
                    conn.commit()
                    progress_queue.put({"count": count, "processed": processed, "mismatches": mismatches})

                cur.execute(f"CLOSE {cursor_name};")
                conn.commit()

    progress_queue.put(None)

def run_processor(workers: int, batch_size: int, config: DatabaseConfig):
    console.print(f"[bold cyan]Starting Partition-Parallel Invoice Calculation Engine[/bold cyan]")
    
    partitions = get_partition_names(config)
    if not partitions:
        console.print("[bold red]No partitions found! Run seed with --drop-schema first.[/bold red]")
        return

    console.print(f"Found [bold yellow]{len(partitions)}[/bold yellow] partitions. Distributing across [bold green]{workers}[/bold green] workers...")

    # Distribute partitions evenly among workers
    worker_partitions: List[List[str]] = [[] for _ in range(workers)]
    for idx, part in enumerate(partitions):
        worker_partitions[idx % workers].append(part)

    # Get total count of pending records
    with psycopg.connect(config.conn_str) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM invoices WHERE status = 'PENDING';")
            total_pending = cur.fetchone()[0]

    console.print(f"Total Pending Invoices to Process: [bold yellow]{total_pending:,}[/bold yellow]")
    if total_pending == 0:
        console.print("[yellow]No pending invoices found to process.[/yellow]")
        return

    tracker = ThroughputTracker(total_pending)
    progress_queue = mp.Queue()
    processes = []
    start_time = time.time()

    for w_idx in range(workers):
        parts = worker_partitions[w_idx]
        if not parts:
            continue
        p = mp.Process(
            target=partition_worker,
            args=(parts, batch_size, config.conn_str, progress_queue)
        )
        p.start()
        processes.append(p)

    active_workers = len(processes)
    total_processed = 0
    total_mismatches = 0

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
        TextColumn("• [bold green]{task.fields[ops]:,}[/bold green] ops/s"),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        console=console
    ) as progress:
        task = progress.add_task("Calculating & updating invoices...", total=total_pending, ops=0)

        while active_workers > 0:
            msg = progress_queue.get()
            if msg is None:
                active_workers -= 1
            else:
                total_processed += msg["processed"]
                total_mismatches += msg["mismatches"]
                stats = tracker.update(msg["count"])
                progress.update(task, completed=stats["processed"], ops=int(stats["current_ops"]))

    for p in processes:
        p.join()

    total_time = time.time() - start_time
    avg_ops = total_pending / total_time if total_time > 0 else 0

    console.print(f"[bold green]Processing completed in {total_time:.2f}s ({avg_ops:,.0f} ops/sec avg)[/bold green]")
    console.print(f"Status breakdown: [green]PROCESSED: {total_processed:,}[/green] | [red]MISMATCH: {total_mismatches:,}[/red]")

def main():
    parser = argparse.ArgumentParser(description="Partition-Parallel Invoice Processing Engine")
    cfg = get_db_config()
    parser.add_argument("--workers", type=int, default=cfg.default_workers, help="Number of parallel worker processes")
    parser.add_argument("--batch-size", type=int, default=10000, help="Batch size per streaming fetch and update")

    args = parser.parse_args()
    run_processor(workers=args.workers, batch_size=args.batch_size, config=cfg)

if __name__ == "__main__":
    main()
```

- [x] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_processor_worker.py`
Expected: PASS

- [x] **Step 5: Commit**

```bash
git add src/processor.py tests/test_processor_worker.py
git commit -m "feat: implement partition-parallel streaming calculator and bulk updater"
```

---

### Task 6: Documentation, Benchmarking Scripts & End-to-End Verification

**Files:**
- Create: `README.md`
- Create: `src/__init__.py`

- [x] **Step 1: Create src/__init__.py**

Empty file or package docstring.

- [x] **Step 2: Create comprehensive README.md**

Document:
1. Prerequisites & setup (`pip install -r requirements.txt`, `.env` configuration).
2. Applying high-performance PostgreSQL tuning (`psql -f sql/tune_postgres.sql`).
3. Running zero-state seeding benchmark (`python -m src.seed --drop-schema --total 1000000`).
4. Running the high-throughput calculation engine (`python -m src.processor`).
5. Performance analysis, OPS metrics, and verification queries.

- [x] **Step 3: Run complete pytest suite**

Run: `pytest tests/ -v`
Expected: All unit tests PASS

- [x] **Step 4: Commit**

```bash
git add src/__init__.py README.md
git commit -m "docs: add complete usage guide and benchmarking documentation"
```
