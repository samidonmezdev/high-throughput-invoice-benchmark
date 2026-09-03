# High-Throughput (1M Ops/Sec Target) Invoice Processing & Seeding

Ultra-high-throughput invoice ingestion, VAT calculation, and bulk status reconciliation engine in Python connecting directly to PostgreSQL. Built with **hash partitioning**, Python **multiprocessing**, streaming **`COPY` protocols**, and **single-pass set updates**.

---

## Architecture Highlights

1. **Declarative Hash Partitioning (`PARTITION BY HASH (id)`):**
   - The master `invoices` table is partitioned into 16–32 physical tables (`invoices_p0` .. `invoices_p15`).
   - Distributes page buffer locks, write I/O, and autovacuum across multiple tables, preventing single-table lock contention.

2. **Multiprocessing Streaming `COPY` Ingestion (`src.seed`):**
   - Parallel worker processes generate TSV invoice batches directly in RAM (`io.StringIO`).
   - Direct streaming into PostgreSQL using `psycopg` binary/text `COPY FROM STDIN` protocol.
   - Bypasses standard SQL `INSERT` statement parsing overhead and round-trips.

3. **Partition-Parallel Stream Processing (`src.processor`):**
   - Dedicated workers stream records per partition using PostgreSQL server-side cursors (`NO SCROLL CURSOR`).
   - Line-item VAT and total checks performed in memory.
   - Batch results are streamed via `COPY` into session-level `TEMP TABLE`s and joined in a single-pass `UPDATE ... FROM temp_table` statement.

4. **Zero Heavy Framework Overhead:**
   - No Celery, Kafka, or heavy ORM overhead. Direct `psycopg` v3 driver implementation.

---

## Quickstart & Setup

### 1. Prerequisites
- Python 3.10+
- PostgreSQL 14+

### 2. Installation

```bash
# Create and activate virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### 3. Environment Configuration

Copy `.env.example` to `.env` and configure your PostgreSQL connection settings:

```bash
cp .env.example .env
```

Default variables:
```env
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=invoicedb
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
DEFAULT_WORKERS=8
DEFAULT_BATCH_SIZE=25000
DEFAULT_PARTITIONS=16
```

---

## PostgreSQL Performance Tuning

For maximum write throughput during multi-million row benchmarking, apply the recommended engine parameters in [sql/tune_postgres.sql](file:///home/cytechnoware/Desktop/python-multi-process/sql/tune_postgres.sql):

```bash
psql -h localhost -U postgres -d invoicedb -f sql/tune_postgres.sql
```

Key optimizations applied:
- `synchronous_commit = 'off'` (avoids fsync disk stalls on individual batch commits)
- `wal_buffers = '64MB'` & `max_wal_size = '16GB'`
- `checkpoint_timeout = '15min'` & `checkpoint_completion_target = '0.9'`
- `work_mem = '64MB'`

---

## Usage & Benchmarks

### 1. Zero-State Seeding (Generate & Ingest)

Seed 1,000,000 invoices across 16 hash partitions:

```bash
python -m src.seed --drop-schema --total 1000000 --workers 8 --batch-size 25000 --defer-indexes
```

CLI Options:
- `--total`: Number of invoices to generate and stream (default: 1,000,000)
- `--workers`: Parallel worker processes (default: CPU core count or config)
- `--batch-size`: Batch size per `COPY` transaction (default: 25,000)
- `--drop-schema`: Drops existing tables and creates fresh master and partition tables
- `--defer-indexes`: Builds secondary indexes concurrently *after* ingestion completes

### 2. Running Partition-Parallel Calculation Engine

Process pending invoices, validate VAT and sums, and update statuses:

```bash
python -m src.processor --workers 8 --batch-size 10000
```

CLI Options:
- `--workers`: Number of parallel workers assigned to partitions (default: CPU core count or config)
- `--batch-size`: Batch fetch size per partition cursor (default: 10,000)

---

## Verification & SQL Monitoring

### Check Partition Distribution
```sql
SELECT
    tableoid::regclass AS partition_name,
    count(*) AS row_count
FROM invoices
GROUP BY tableoid
ORDER BY tableoid::regclass::text;
```

### Check Status Breakdown
```sql
SELECT
    status,
    count(*),
    sum(total_amount) AS sum_total,
    sum(net_amount) AS sum_net,
    sum(tax_amount) AS sum_tax
FROM invoices
GROUP BY status;
```

---

## Running Tests

Execute the full automated test suite with pytest:

```bash
pytest tests/ -v
```
