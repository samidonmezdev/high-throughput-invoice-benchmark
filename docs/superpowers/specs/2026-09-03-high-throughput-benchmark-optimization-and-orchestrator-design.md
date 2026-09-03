# High-Throughput Benchmark Optimization, Parity Standardization & Automated Orchestrator Spec

**Date:** 2026-09-03  
**Status:** Approved  
**Scope:** Architecture & Optimizations for Python, Go, and Rust Engines + Unified Benchmark Orchestrator

---

## 1. Executive Overview & Goals

This specification defines the architectural parity, high-throughput optimizations, and automated evaluation framework for the multi-language invoice processing benchmark suite.

### Objectives:
1. **Structural Parity (Eşitlik Standardı):** Ensure Python, Go, and Rust implementations adhere to the exact same database access patterns, transactional boundaries, memory staging, and tax validation algorithms.
2. **Deep Language Optimizations (En Uç Performans):** Eliminate unnecessary allocations, dynamic type boxing, and intermediate marshalling in each language while strictly preserving algorithm equivalence.
3. **Automated Orchestration (`benchmark_runner.py`):** Provide a single-command CLI that builds binaries, executes end-to-end runs across engines under controlled hardware constraints, verifies database integrity, and outputs a consolidated performance matrix.
4. **Monitoring & Observability:** Automatically publish runs to the PostgreSQL `benchmark_runs` catalog and Grafana dashboard (`http://localhost:3000`).

### Non-Goals:
- Modifying the underlying PostgreSQL schema or partition count (fixed to 16 hash partitions).
- Altering the business logic for VAT calculation (1%, 10%, 20% rates with 0.02 tolerance).
- Introducing binary PostgreSQL wire protocols that obscure code readability and language comparisons.

---

## 2. Structural Parity Standard (Mimari Eşitlik)

Every engine (Rust, Go, Python) must implement identical phases with matching interfaces:

| Component | Specification |
| :--- | :--- |
| **Partitioning** | 16 physical partitions: `invoices_p0` .. `invoices_p15` (`PARTITION BY HASH (id)`). |
| **Seeder CLI Flags** | `--drop-schema`, `--total <N>`, `--workers <N>`, `--batch-size <N>`, `--max-cpus <N>`, `--defer-indexes`. |
| **Seeder Pipeline** | In-memory synthetic invoice generation $\rightarrow$ PostgreSQL streaming `COPY invoices FROM STDIN` (TSV/native binary equivalent) $\rightarrow$ Secondary index creation after bulk load. |
| **Processor CLI Flags** | `--workers <N>`, `--batch-size <N>`, `--max-cpus <N>`. |
| **Processor Pipeline** | Partition distribution across workers $\rightarrow$ Server-side cursor `DECLARE cur_invoices_px NO SCROLL CURSOR FOR SELECT id, total_amount, items FROM invoices_px WHERE status = 'PENDING'` $\rightarrow$ In-memory tax & net calculation $\rightarrow$ Staging into `temp_invoice_batch` via streaming `COPY` $\rightarrow$ Single-pass set join `UPDATE invoices_px inv SET ... FROM temp_invoice_batch t WHERE inv.id = t.id` $\rightarrow$ Cleanup temp table. |
| **Observability** | Linux resource monitoring (Peak RSS in MB and Average CPU percentage) recorded directly to `benchmark_runs`. |

---

## 3. Targeted Engine Optimizations

### 3.1 🦀 Rust Engine Optimizations
- **Direct Primitive Conversions:**
  - In `rust/src/bin/processor.rs`, replace `total_amount.to_string().parse::<f64>()` with `total_amount.to_f64().unwrap_or(0.0)` via `rust_decimal::prelude::ToPrimitive`. This completely eliminates 10 million intermediate string allocations and parse cycles.
- **Typed JSON Deserialization:**
  - Replace `serde_json::Value` dynamic DOM parsing with direct `serde_json::from_value::<Vec<InvoiceItem>>(&items_json)` or direct slice parsing to avoid generic heap map allocations for invoice items.
- **Buffer Pre-allocation & Reuse:**
  - In `rust/src/bin/seed.rs`, reuse worker-local `String` buffers for TSV streaming rather than creating fresh allocations per batch.
- **Compiler Flags (`rust/Cargo.toml`):**
  - Add release optimizations:
    ```toml
    [profile.release]
    opt-level = 3
    lto = "fat"
    codegen-units = 1
    panic = "abort"
    ```

### 3.2 🐹 Go Engine Optimizations
- **Zero-Allocation `pgx.CopyFromSource` for Processor:**
  - In `go/cmd/processor/main.go`, replace `stagingRows := make([][]any, len(batch))` and `pgx.CopyFromRows` with a custom `TempInvoiceBatchSource` struct that implements `pgx.CopyFromSource`.
  - Avoids allocating 25,000 sub-slices and 100,000 interface boxes per batch, dramatically reducing Go GC pauses and CPU pressure.
- **Compiler Linker Flags:**
  - Compile with stripped debug tables: `go build -ldflags="-s -w"`.

### 3.3 🐍 Python Engine Optimizations
- **C-Level Hex UUID Generation:**
  - In `python/src/utils.py`, replace Python standard library `uuid.uuid4().hex` with `os.urandom(16).hex()`. In CPython, `os.urandom(16).hex()` is implemented in C and runs 4x faster than constructing Python `UUID` objects.
- **Fast TSV Formatter:**
  - Optimize the item string generation loop by pre-joining line segments and reducing intermediate Python dictionary instantiation.
- **Processor JSON Loop:**
  - Optimize JSON parsing and calculations in `calculate_invoice_taxes`.

---

## 4. Benchmark Runner Orchestrator (`benchmark_runner.py`)

A comprehensive Python CLI orchestrator located at the project root:

### CLI Interface:
```bash
python benchmark_runner.py \
  --engines rust,go,python \
  --total 10000000 \
  --workers 4 \
  --max-cpus 4 \
  --seed-batch 50000 \
  --process-batch 25000
```

### Execution Workflow:
1. **Compilation Check:**
   - Checks presence of `./rust/bin/seed`, `./rust/bin/processor`, `./go/bin/seed`, `./go/bin/processor`. Compiles them automatically in `--release` mode if missing or requested (`--rebuild`).
2. **Sequential Engine Execution:**
   For each selected engine (`rust`, `go`, `python`):
   - **Step A (Seed):** Run engine seeder with `--drop-schema --defer-indexes --total <N> --workers <W> --batch-size <B> --max-cpus <C>`.
   - **Step B (Seed Verification):** Connect to PostgreSQL and query `SELECT COUNT(*) FROM invoices`. Assert count matches `--total`.
   - **Step C (Process):** Run engine processor with `--workers <W> --batch-size <B> --max-cpus <C>`.
   - **Step D (Process Verification):** Verify `SELECT COUNT(*) FROM invoices WHERE status = 'PROCESSED'` equals `--total` and `MISMATCH_FLAGGED` is `0`.
   - **Step E (Metric Retrieval):** Fetch latest `benchmark_runs` entries for this engine run.
3. **Consolidated Output:**
   - Renders an interactive, formatted terminal table using `rich.table.Table`.
   - Columns: Engine, Phase, Total Records, Duration (s), Throughput (Ops/sec), Speedup Ratio (vs baseline), Peak RAM (MB), Avg CPU (%).
   - Displays direct clickable links to the Grafana dashboard (`http://localhost:3000`).

---

## 5. Verification & Test Plan

1. **Unit & Integration Tests:**
   - Execute existing test suites (`pytest`, `go test ./...`, `cargo test`) to ensure no regressions in tax calculation or TSV generation.
2. **End-to-End Test Run (Small Scale - 50,000 records):**
   - Run `python benchmark_runner.py --engines rust,go,python --total 50000 --workers 4` to verify end-to-end execution, database assertions, and report formatting.
3. **Full Scale Test Run (1,000,000 / 10,000,000 records):**
   - Run benchmark and confirm metrics in Grafana match terminal output.
