package db

import (
	"context"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
)

func NewPool(ctx context.Context, connStr string, maxConns int32) (*pgxpool.Pool, error) {
	poolConfig, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse connection string: %w", err)
	}

	if maxConns > 0 {
		poolConfig.MaxConns = maxConns
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create connection pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	return pool, nil
}

func GeneratePartitionDDL(partitions int) []string {
	ddls := make([]string, partitions)
	for i := 0; i < partitions; i++ {
		ddls[i] = fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS invoices_p%d PARTITION OF invoices FOR VALUES WITH (MODULUS %d, REMAINDER %d);",
			i, partitions, i,
		)
	}
	return ddls
}

func findSchemaSQL() (string, error) {
	candidates := []string{
		"../sql/schema.sql",
		"sql/schema.sql",
		"../../sql/schema.sql",
		"python/sql/schema.sql",
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			bytes, err := os.ReadFile(c)
			if err == nil {
				return string(bytes), nil
			}
		}
	}
	// Fallback embedded base schema
	return `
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
) PARTITION BY HASH (id);`, nil
}

func InitSchema(ctx context.Context, pool *pgxpool.Pool, partitions int, dropExisting bool) ([]string, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	if dropExisting {
		if _, err := tx.Exec(ctx, "DROP TABLE IF EXISTS invoices CASCADE;"); err != nil {
			return nil, fmt.Errorf("failed to drop invoices table: %w", err)
		}
	}

	schemaSQL, err := findSchemaSQL()
	if err != nil {
		return nil, err
	}

	if _, err := tx.Exec(ctx, schemaSQL); err != nil {
		return nil, fmt.Errorf("failed to execute master schema DDL: %w", err)
	}

	ddls := GeneratePartitionDDL(partitions)
	for _, ddl := range ddls {
		if _, err := tx.Exec(ctx, ddl); err != nil {
			return nil, fmt.Errorf("failed to execute partition DDL: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit schema transaction: %w", err)
	}

	names := make([]string, partitions)
	for i := 0; i < partitions; i++ {
		names[i] = fmt.Sprintf("invoices_p%d", i)
	}
	return names, nil
}

func CreateSecondaryIndexes(ctx context.Context, pool *pgxpool.Pool) error {
	indexes := []string{
		"CREATE INDEX IF NOT EXISTS idx_invoices_customer_id ON invoices (customer_id);",
		"CREATE INDEX IF NOT EXISTS idx_invoices_status ON invoices (status);",
		"CREATE INDEX IF NOT EXISTS idx_invoices_created_at ON invoices (created_at);",
	}

	for _, idx := range indexes {
		if _, err := pool.Exec(ctx, idx); err != nil {
			return fmt.Errorf("failed to create index '%s': %w", idx, err)
		}
	}
	return nil
}

func GetPartitionNames(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	query := `
    SELECT inhrelid::regclass::text
    FROM pg_inherits
    JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
    WHERE parent.relname = 'invoices'
    ORDER BY inhrelid::regclass::text;
    `
	rows, err := pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var partitionNames []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		partitionNames = append(partitionNames, name)
	}
	return partitionNames, rows.Err()
}

func RecordBenchmarkRun(
	ctx context.Context,
	pool *pgxpool.Pool,
	engine string,
	phase string,
	totalRecords int64,
	workers int,
	batchSize int,
	durationSeconds float64,
	avgOpsPerSec float64,
	peakMemoryMB float64,
	avgCPUPercent float64,
) error {
	query := `
	INSERT INTO benchmark_runs (
		id, engine, phase, total_records, workers, batch_size, duration_seconds, avg_ops_per_sec, peak_memory_mb, avg_cpu_percent
	) VALUES (
		gen_random_uuid(), $1, $2, $3, $4, $5, $6, $7, $8, $9
	);
	`
	_, err := pool.Exec(ctx, query, engine, phase, totalRecords, workers, batchSize, durationSeconds, avgOpsPerSec, peakMemoryMB, avgCPUPercent)
	return err
}

