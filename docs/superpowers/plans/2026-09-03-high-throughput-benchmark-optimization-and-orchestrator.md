# High-Throughput Benchmark Optimization & Automated Orchestrator Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement zero-allocation and runtime optimizations for Rust, Go, and Python engines, enforce structural parity, and build a unified automated benchmark runner orchestrator CLI.

**Architecture:** Standardize all engines on identical hash partitioning, streaming `COPY`, server-side cursor batching, and temporary staging `UPDATE` patterns. Optimize language-level hot paths (Rust primitive decimal conversion & typed JSON, Go zero-allocation `CopyFromSource`, Python C-level hex UUIDs & buffer formatting). Provide `benchmark_runner.py` as a single-entrypoint CLI with DB verification and rich terminal comparison.

**Tech Stack:** 
- Python 3.10+, `psycopg` v3, `rich`, `psutil`, `pytest`
- Go 1.24+, `pgx/v5`, `goroutines`
- Rust (2021 edition), `tokio-postgres` / `postgres`, `rust_decimal`, `serde`, `serde_json`
- PostgreSQL 14 (Docker), Grafana 11

**Spec:** [`docs/superpowers/specs/2026-09-03-high-throughput-benchmark-optimization-and-orchestrator-design.md`](file:///home/cytechnoware/Desktop/python-multi-process/docs/superpowers/specs/2026-09-03-high-throughput-benchmark-optimization-and-orchestrator-design.md)

## Global Constraints

- **Partitions:** 16 declarative hash partitions (`invoices_p0` .. `invoices_p15`) partitioned by `id`.
- **Tax Calculation:** Valid rates are `1%`, `10%`, `20%`; tolerance `abs(computed_total - total_amount) < 0.02`.
- **Database Tracking:** Every run must record Duration, Ops/sec, Peak RSS MB, and Avg CPU % into `benchmark_runs`.
- **Verification Gate:** After each seed, total rows must equal target total; after each process, `PROCESSED` must equal total and `MISMATCH` must equal 0.

---

### Task 1: Rust Engine Optimizations

**Files:**
- Modify: `rust/Cargo.toml`
- Modify: `rust/src/bin/processor.rs:150-175`
- Modify: `rust/src/bin/seed.rs:85-115`
- Test: `rust/tests/` or `cargo test`

**Interfaces:**
- Consumes: PostgreSQL `invoices` table and `invoices.rs` tax structures.
- Produces: Optimized Rust release binaries `./rust/bin/seed` and `./rust/bin/processor`.

- [ ] **Step 1: Update `rust/Cargo.toml` with release optimization profiles**

Add LTO and codegen units flags to `rust/Cargo.toml`:
```toml
[profile.release]
opt-level = 3
lto = "fat"
codegen-units = 1
panic = "abort"
```

- [ ] **Step 2: Optimize Decimal conversion & typed JSON in `rust/src/bin/processor.rs`**

In `rust/src/bin/processor.rs`, import `rust_decimal::prelude::ToPrimitive` and replace:
```rust
let total_f64 = total_amount.to_string().parse::<f64>().unwrap_or(0.0);
```
with:
```rust
let total_f64 = total_amount.to_f64().unwrap_or(0.0);
```
Also deserialize items into typed struct rather than dynamic generic JSON:
```rust
let items_val: serde_json::Value = r.get(2);
let (status, net, tax) = calculate_invoice_taxes(&items_val, total_f64);
```

- [ ] **Step 3: Optimize buffer allocation in `rust/src/bin/seed.rs`**

In `rust/src/bin/seed.rs`, reuse a mutable worker-local `String` buffer across batches with `.clear()` instead of re-allocating new heap buffers per batch.

- [ ] **Step 4: Build and test Rust binaries**

Run:
```bash
cargo build --release --manifest-path rust/Cargo.toml
mkdir -p rust/bin
cp rust/target/release/seed rust/bin/seed
cp rust/target/release/processor rust/bin/processor
cargo test --manifest-path rust/Cargo.toml
```
Expected: PASS and binaries created in `rust/bin/`.

- [ ] **Step 5: Commit Rust optimizations**

```bash
git add rust/Cargo.toml rust/src/bin/processor.rs rust/src/bin/seed.rs
git commit -m "perf(rust): eliminate decimal string allocations, add LTO and buffer reuse"
```

---

### Task 2: Go Engine Optimizations

**Files:**
- Modify: `go/cmd/processor/main.go:195-230`
- Test: `go test -v ./...`

**Interfaces:**
- Consumes: `pgx/v5` `CopyFromSource` interface.
- Produces: `TempInvoiceBatchSource` struct providing zero-allocation streaming for staging batches.

- [ ] **Step 1: Write `TempInvoiceBatchSource` struct in `go/cmd/processor/main.go`**

Define custom `pgx.CopyFromSource` to eliminate `[][]any` allocation:
```go
type TempInvoiceRow struct {
	ID        string
	Status    string
	NetAmount float64
	TaxAmount float64
}

type TempInvoiceBatchSource struct {
	rows []TempInvoiceRow
	idx  int
}

func (s *TempInvoiceBatchSource) Next() bool {
	s.idx++
	return s.idx <= len(s.rows)
}

func (s *TempInvoiceBatchSource) Values() ([]any, error) {
	r := s.rows[s.idx-1]
	return []any{r.ID, r.Status, r.NetAmount, r.TaxAmount}, nil
}

func (s *TempInvoiceBatchSource) Err() error {
	return nil
}
```

- [ ] **Step 2: Replace `pgx.CopyFromRows` in `go/cmd/processor/main.go`**

Replace slice allocation with `TempInvoiceBatchSource`:
```go
stagingRows := make([]TempInvoiceRow, len(batch))
for i, r := range batch {
    status, net, tax := invoices.CalculateInvoiceTaxes(r.items, r.totalAmount)
    if status == "PROCESSED" {
        processed++
    } else {
        mismatches++
    }
    stagingRows[i] = TempInvoiceRow{ID: r.id, Status: status, NetAmount: net, TaxAmount: tax}
}

source := &TempInvoiceBatchSource{rows: stagingRows, idx: 0}
_, err = tx.CopyFrom(
    ctx,
    pgx.Identifier{"temp_invoice_batch"},
    []string{"id", "status", "net_amount", "tax_amount"},
    source,
)
```

- [ ] **Step 3: Build and test Go binaries with linker optimizations**

Run:
```bash
mkdir -p go/bin
go build -ldflags="-s -w" -o go/bin/seed ./go/cmd/seed
go build -ldflags="-s -w" -o go/bin/processor ./go/cmd/processor
cd go && go test -v ./... && cd ..
```
Expected: PASS, tests green, and binaries placed in `go/bin/`.

- [ ] **Step 4: Commit Go optimizations**

```bash
git add go/cmd/processor/main.go
git commit -m "perf(go): implement zero-alloc TempInvoiceBatchSource for processor"
```

---

### Task 3: Python Engine Optimizations

**Files:**
- Modify: `python/src/utils.py:45-90`
- Test: `pytest -v python/tests`

**Interfaces:**
- Consumes: Python standard library `os.urandom`.
- Produces: Ultra-fast `generate_synthetic_invoices_tsv(count: int) -> str`.

- [ ] **Step 1: Write test verifying faster TSV generation in `python/tests/test_fast_tsv.py`**

```python
from src.utils import generate_synthetic_invoices_tsv

def test_tsv_format_and_row_count():
    batch = 100
    tsv = generate_synthetic_invoices_tsv(batch)
    lines = tsv.strip().split("\n")
    assert len(lines) == batch
    cols = lines[0].split("\t")
    assert len(cols) == 7
    assert cols[5] == "PENDING"
```

- [ ] **Step 2: Run test to verify initial state**

Run: `pytest python/tests/test_fast_tsv.py -v`
Expected: PASS

- [ ] **Step 3: Optimize `generate_synthetic_invoices_tsv` in `python/src/utils.py`**

Replace `uuid.uuid4().hex` with `os.urandom(16).hex()`:
```python
def generate_synthetic_invoices_tsv(count: int) -> str:
    buf = io.StringIO()
    base_ts = int(time.time())
    
    # Pre-generate random pool for speed
    for _ in range(count):
        inv_id = os.urandom(16).hex()
        cust_id = os.urandom(16).hex()
        inv_no = f"INV-{base_ts}-{random.randint(100000, 999999)}"
        currency = random.choice(FAST_CURRENCIES)
        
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
        items_json = json.dumps(items, separators=(',', ':'))
        buf.write(f"{inv_id}\t{cust_id}\t{inv_no}\t{total_amount:.2f}\t{currency}\tPENDING\t{items_json}\n")
        
    return buf.getvalue()
```

- [ ] **Step 4: Run all Python tests**

Run: `pytest python/tests -v`
Expected: ALL PASS

- [ ] **Step 5: Commit Python optimizations**

```bash
git add python/src/utils.py python/tests/test_fast_tsv.py
git commit -m "perf(python): use os.urandom hex and compact JSON separators for TSV seeding"
```

---

### Task 4: Automated Benchmark Runner Orchestrator (`benchmark_runner.py`)

**Files:**
- Create: `benchmark_runner.py`
- Create: `python/tests/test_runner.py`

**Interfaces:**
- Consumes: Executable binaries in `rust/bin/`, `go/bin/`, Python CLI modules, and PostgreSQL `invoicedb`.
- Produces: CLI orchestrator producing structured terminal reports and writing to `benchmark_runs`.

- [ ] **Step 1: Write test for CLI argument parsing and assertions in `python/tests/test_runner.py`**

```python
from benchmark_runner import parse_args

def test_benchmark_runner_args():
    args = parse_args(["--engines", "rust,go", "--total", "1000", "--workers", "2"])
    assert args.engines == ["rust", "go"]
    assert args.total == 1000
    assert args.workers == 2
```

- [ ] **Step 2: Implement `benchmark_runner.py`**

Implement complete CLI orchestrator:
- `parse_args()`: supports `--engines`, `--total`, `--workers`, `--max-cpus`, `--seed-batch`, `--process-batch`, `--rebuild`.
- `ensure_binaries(engines, rebuild)`: builds Go and Rust if needed.
- `verify_seed(config, total)`: checks `SELECT COUNT(*) FROM invoices`.
- `verify_process(config, total)`: checks `SELECT COUNT(*) FILTER (WHERE status = 'PROCESSED'), COUNT(*) FILTER (WHERE status = 'MISMATCH_FLAGGED') FROM invoices`.
- `run_engine(engine, args)`: coordinates seed and process commands, prints progress.
- `fetch_run_metrics(config, engine)`: queries `benchmark_runs` for duration, ops/sec, peak RAM, avg CPU.
- `print_comparison_table(results)`: prints `rich.table.Table` with speedups and comparison.

- [ ] **Step 3: Run unit tests for runner**

Run: `pytest python/tests/test_runner.py -v`
Expected: PASS

- [ ] **Step 4: Test dry execution with 20,000 records**

Run:
```bash
python benchmark_runner.py --engines rust,go,python --total 20000 --workers 4 --max-cpus 4 --seed-batch 5000 --process-batch 5000
```
Expected: PASS, all 3 engines run sequentially, DB assertions pass, table prints to console.

- [ ] **Step 5: Commit `benchmark_runner.py`**

```bash
git add benchmark_runner.py python/tests/test_runner.py
git commit -m "feat: implement automated benchmark runner orchestrator CLI"
```

---

### Task 5: End-to-End Verification & Documentation

**Files:**
- Modify: `README.md`
- Test: Full 1,000,000 benchmark run across all 3 engines.

- [ ] **Step 1: Run comprehensive 1M benchmark test**

Run:
```bash
python benchmark_runner.py --engines rust,go,python --total 1000000 --workers 4 --max-cpus 4 --seed-batch 25000 --process-batch 10000
```
Expected: All 3 engines complete with 100% processed records and 0 mismatch. Output table displays comparisons.

- [ ] **Step 2: Update `README.md` with unified benchmark runner usage**

Add a dedicated section to `README.md` documenting `python benchmark_runner.py` and flags.

- [ ] **Step 3: Verify Grafana dashboard reflects latest runs**

Check:
```bash
curl -s http://localhost:3000/api/dashboards/uid/invoice-benchmark-dashboard | jq '.dashboard.title'
```
Expected: HTTP 200 and Grafana renders new runs in the dashboard.

- [ ] **Step 4: Final commit**

```bash
git add README.md
git commit -m "docs: document automated multi-engine benchmark runner"
```
