# High-Throughput (1M Ops/Sec Target) Invoice Processing & Seeding Architecture

## 1. Overview & Goals
The goal of this project is to build an ultra-high-throughput invoice ingestion, calculation, and processing system in Python connecting directly to a local or remote PostgreSQL database.

### Key Objectives
- **Extreme Ingestion Throughput:** Utilize PostgreSQL declarative partitioning combined with Python `multiprocessing` and streaming binary/text `COPY` protocol to reach maximum hardware write throughput.
- **Partition-Parallel Stream Processing:** Process millions of invoices by streaming them from individual partitions using server-side cursors, performing VAT/tax and total validations in-memory, and updating results via temporary batch tables and single-pass set updates.
- **Self-Seeding & Zero-State Bootstrapping:** Enable one-command initialization (`--drop-schema`, `--total 1000000`) that creates partitioned tables, generates synthetic realistic invoice batches, and measures throughput (ops/sec).
- **Zero Docker Dependency:** Directly configurable with standard PostgreSQL connection environment variables or `.env`.

---

## 2. Data Model & Partitioning Architecture

### 2.1 Table Definition (`invoices`)
The core schema uses a denormalized/semi-structured model to avoid foreign key cascades and relational lock contention during high-speed ingestion:

```sql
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

### 2.2 Hash Partitioning Strategy
- **Partition Count:** Default 16 partitions (`invoices_p0` to `invoices_p15`), dynamically configurable.
- **Partition Generation:**
  ```sql
  CREATE TABLE IF NOT EXISTS invoices_p{i} PARTITION OF invoices
  FOR VALUES WITH (MODULUS {partitions}, REMAINDER {i});
  ```
- **Rationale:** Hash partitioning on `id` ensures uniform data distribution across all physical partition files. Autovacuum, concurrent writes, and page buffer locks are distributed, eliminating single-table write lock bottlenecks.

### 2.3 Indexing Strategy
- **Primary Key:** `(id)` is local to each partition.
- **Secondary Indexes:**
  - `idx_invoices_customer_id` on `customer_id`
  - `idx_invoices_status` on `status`
  - `idx_invoices_created_at` on `created_at`
- **Deferred Indexing Mode:** For bulk loads, secondary indexes can be deferred and created concurrently after data population to prevent index B-Tree maintenance overhead during peak writes.

---

## 3. High-Throughput Seeder Architecture (`src.seed`)

```
                      [ Main Process (CLI & Progress Coordinator) ]
                                      |
                     Spawns N Multiprocessing Workers
                                      |
      +-------------------------------+-------------------------------+
      |                               |                               |
  [Worker 0]                      [Worker 1]                     [Worker N-1]
      |                               |                               |
In-Memory Fast TSV Buffer        In-Memory Fast TSV Buffer       In-Memory Fast TSV Buffer
      |                               |                               |
COPY ... FROM STDIN             COPY ... FROM STDIN            COPY ... FROM STDIN
      |                               |                               |
  (Commit Batch)                  (Commit Batch)                 (Commit Batch)
      \                               |                               /
       +------------------------------+------------------------------+
                                      |
                         [ PostgreSQL Partition Router ]
                           /     |     |     \
                       p0     p1     ...    p15
```

### 3.1 Worker Mechanics
- **Process Model:** `multiprocessing.Process` pool matching the host CPU core count.
- **Fast Buffer Generation:** Workers pre-allocate in-memory buffers (`io.StringIO`) and construct TSV records without per-row object instantiation or JSON serialization overhead.
- **PostgreSQL Streaming `COPY`:** Each worker opens a private connection and uses `psycopg` cursor copy streaming (`COPY invoices (...) FROM STDIN WITH (FORMAT csv, DELIMITER E'\t')`).
- **Batch Commits:** Commits occur every `batch_size` (default: 25,000) records to bound transaction memory while minimizing commit latency.
- **Progress Tracking:** Shared atomic counters / message queue report processed rows to the coordinator for real-time OPS, average throughput, and ETA display.

---

## 4. Partition-Parallel Stream Processor (`src.processor`)

```
  [PostgreSQL Partitioned Table: invoices]
    ├── invoices_p0   <=== [Processor Worker 0]
    ├── invoices_p1   <=== [Processor Worker 1]
    ├── ...
    └── invoices_pN   <=== [Processor Worker M]
                               |
                   1. Server-Side Cursor Fetch (itersize=10,000)
                   2. Parse Items & Compute VAT, Net, Total Validation
                   3. Stream Computed Batch to Temporary Table via COPY
                   4. Execute Single Set-Based UPDATE ... FROM temp_table
                   5. Commit & Report Progress
```

### 4.1 Calculation Business Logic
For each fetched invoice:
1. Decode `items` JSON:
   - Each item contains `quantity`, `unit_price`, and `tax_rate` (e.g. 1%, 10%, 20%).
   - Item net: `subtotal = quantity * unit_price`
   - Item tax: `item_tax = subtotal * (tax_rate / 100)`
2. Aggregate:
   - `computed_net = sum(item_subtotal)`
   - `computed_tax = sum(item_tax)`
   - `computed_total = computed_net + computed_tax`
3. Validation:
   - If `abs(computed_total - total_amount) < 0.01`:
     - `status = 'PROCESSED'`, `net_amount = computed_net`, `tax_amount = computed_tax`
   - Else:
     - `status = 'MISMATCH_FLAGGED'`, `net_amount = computed_net`, `tax_amount = computed_tax`

### 4.2 Bulk Update Optimization
Traditional row-by-row `UPDATE` statements degrade throughput to fewer than 5,000 ops/sec. To maintain ultra-high speed:
1. Each worker creates a session-level temporary staging table:
   ```sql
   CREATE TEMP TABLE temp_invoice_batch (
       id UUID PRIMARY KEY,
       status VARCHAR(20),
       net_amount NUMERIC(12, 2),
       tax_amount NUMERIC(12, 2)
   ) ON COMMIT DROP;
   ```
2. The worker streams calculated records directly into `temp_invoice_batch` via `COPY`.
3. A single bulk set update is executed:
   ```sql
   UPDATE invoices_pX AS inv
   SET status = t.status,
       net_amount = t.net_amount,
       tax_amount = t.tax_amount,
       updated_at = clock_timestamp()
   FROM temp_invoice_batch AS t
   WHERE inv.id = t.id;
   ```
4. Transaction is committed, immediately dropping the temp buffer.

---

## 5. PostgreSQL Performance Tuning (`sql/tune_postgres.sql`)

To achieve maximum write throughput during high-scale benchmark runs, the system provides recommended session/database configurations:

```sql
-- Disable synchronous WAL commit to bypass disk fsync latency on bulk operations
ALTER SYSTEM SET synchronous_commit = 'off';

-- Expand WAL limits to prevent checkpoint spikes
ALTER SYSTEM SET wal_buffers = '64MB';
ALTER SYSTEM SET max_wal_size = '16GB';
ALTER SYSTEM SET checkpoint_timeout = '15min';
ALTER SYSTEM SET checkpoint_completion_target = '0.9';

-- Memory settings for temporary tables and hash joins
ALTER SYSTEM SET shared_buffers = '2GB'; -- or 25% of available RAM
ALTER SYSTEM SET work_mem = '64MB';

-- Reload configuration without database restart
SELECT pg_reload_conf();
```

---

## 6. Directory & Codebase Structure

```text
python-multi-process/
├── docs/
│   └── superpowers/specs/
│       └── 2026-09-03-high-throughput-invoice-system-design.md
├── sql/
│   ├── schema.sql              # Partitioned schema & partition generators
│   └── tune_postgres.sql       # High-throughput PostgreSQL tuning script
├── src/
│   ├── __init__.py
│   ├── config.py               # Settings (DB URL, workers, batch sizes, partitions)
│   ├── db.py                   # Database connection pools, schema initialization
│   ├── utils.py                # Fast synthetic data generator, VAT calculator, progress monitor
│   ├── seed.py                 # Multiprocessing streaming COPY seeder (CLI entrypoint)
│   └── processor.py            # Partition-parallel streaming calculation engine (CLI entrypoint)
├── requirements.txt            # psycopg[binary], python-dotenv, rich
├── .env.example                # Sample database credentials
└── README.md                   # Complete usage, benchmarking, and tuning guide
```

---

## 7. Verification & Success Criteria

1. **Schema Initialization:** Successfully creates the hash-partitioned master table and 16 child partitions without errors.
2. **Seed Performance Test:**
   - Command: `python -m src.seed --drop-schema --total 1000000 --workers 8 --batch-size 25000`
   - Measures row insertion rate, validates that all partitions hold ~1/16th of the data, and displays real-time OPS.
3. **Calculation & Processing Test:**
   - Command: `python -m src.processor --workers 8 --batch-size 10000`
   - Confirms that all 1,000,000 records transition to `PROCESSED` (or `MISMATCH_FLAGGED`), with verified `net_amount` and `tax_amount` populated.
4. **Data Integrity Audit:**
   - SQL queries verify `COUNT(*) = 1000000`, `COUNT(*) FILTER (WHERE status = 'PROCESSED') = 1000000`, and consistency of tax sums.
