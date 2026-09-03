# High-Throughput Partitioned Invoice Processing System (Rust Edition)

Production-grade Rust implementation matching Python and Go architectures.

## Architecture

- **PostgreSQL 14 Hash Partitioning:** 16 sub-tables (`invoices_p0` ... `invoices_p15`).
- **Streaming Ingestion:** `postgres::Client::copy_in` using raw TSV streaming `COPY FROM STDIN`.
- **Worker Thread Pool:** Native OS threads (`std::thread::spawn`) with dedicated connections.
- **Set-Based Updates:** Bulk temporary table staging and single-pass `UPDATE ... FROM temp_invoice_batch`.
- **Resource Monitoring:** Linux `getrusage` (Peak RSS MB & CPU %) recorded directly to `benchmark_runs`.
- **CPU Constraints:** Hardware CPU affinity restriction via Linux `sched_setaffinity`.

## Build

```bash
cargo build --release
cp target/release/seed bin/seed
cp target/release/processor bin/processor
```

## Running Benchmarks

### 1. Seeder
```bash
./bin/seed --drop-schema --total 10000000 --max-cpus 4 --workers 4 --batch-size 50000 --defer-indexes
```

### 2. Processor
```bash
./bin/processor --max-cpus 4 --workers 4 --batch-size 25000
```
