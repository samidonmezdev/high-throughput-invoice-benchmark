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

-- Benchmark execution runs tracking table (Go vs Python comparison)
CREATE TABLE IF NOT EXISTS benchmark_runs (
    id UUID PRIMARY KEY,
    engine VARCHAR(20) NOT NULL,          -- 'python' or 'go'
    phase VARCHAR(20) NOT NULL,           -- 'seed' or 'process'
    total_records BIGINT NOT NULL,        -- e.g. 1000000
    workers INT NOT NULL,                 -- parallel worker count
    batch_size INT NOT NULL,              -- batch size
    duration_seconds NUMERIC(10, 3) NOT NULL,
    avg_ops_per_sec NUMERIC(12, 2) NOT NULL,
    peak_memory_mb NUMERIC(10, 2) DEFAULT 0,
    avg_cpu_percent NUMERIC(6, 2) DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_benchmark_runs_engine_phase ON benchmark_runs (engine, phase, created_at DESC);
