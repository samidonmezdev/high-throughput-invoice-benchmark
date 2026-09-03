use postgres::{Client, Error, NoTls};

pub fn connect(conn_str: &str) -> Result<Client, Error> {
    Client::connect(conn_str, NoTls)
}

pub fn init_schema(client: &mut Client, partition_count: usize, drop_existing: bool) -> Result<Vec<String>, Error> {
    if drop_existing {
        client.batch_execute("DROP TABLE IF EXISTS invoices CASCADE;")?;
    }

    let create_base_sql = r#"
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

    CREATE TABLE IF NOT EXISTS benchmark_runs (
        id UUID PRIMARY KEY,
        engine VARCHAR(20) NOT NULL,
        phase VARCHAR(20) NOT NULL,
        total_records BIGINT NOT NULL,
        workers INT NOT NULL,
        batch_size INT NOT NULL,
        duration_seconds NUMERIC(10, 3) NOT NULL,
        avg_ops_per_sec NUMERIC(12, 2) NOT NULL,
        peak_memory_mb NUMERIC(10, 2) DEFAULT 0,
        avg_cpu_percent NUMERIC(6, 2) DEFAULT 0,
        created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
    );

    CREATE INDEX IF NOT EXISTS idx_benchmark_runs_engine_phase ON benchmark_runs (engine, phase, created_at DESC);
    "#;
    client.batch_execute(create_base_sql)?;

    let mut partition_names = Vec::with_capacity(partition_count);
    for i in 0..partition_count {
        let part_name = format!("invoices_p{}", i);
        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS {} PARTITION OF invoices FOR VALUES WITH (MODULUS {}, REMAINDER {});",
            part_name, partition_count, i
        );
        client.batch_execute(&ddl)?;
        partition_names.push(part_name);
    }

    Ok(partition_names)
}

pub fn get_partition_names(client: &mut Client) -> Result<Vec<String>, Error> {
    let rows = client.query(
        r#"
        SELECT c.relname::text
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_class p ON p.oid = i.inhparent
        WHERE p.relname = 'invoices'
        ORDER BY c.relname;
        "#,
        &[],
    )?;

    let mut names = Vec::new();
    for row in rows {
        names.push(row.get(0));
    }
    Ok(names)
}

pub fn create_secondary_indexes(client: &mut Client) -> Result<(), Error> {
    let sql = r#"
    CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_invoices_customer_id ON invoices (customer_id);
    CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_invoices_status_created ON invoices (status, created_at);
    "#;
    let _ = client.batch_execute(sql);
    Ok(())
}

use rust_decimal::Decimal;

pub fn record_benchmark_run(
    client: &mut Client,
    engine: &str,
    phase: &str,
    total_records: i64,
    workers: i32,
    batch_size: i32,
    duration_seconds: f64,
    avg_ops_per_sec: f64,
    peak_mem: f64,
    avg_cpu: f64,
) -> Result<(), Error> {
    let query = r#"
    INSERT INTO benchmark_runs (
        id, engine, phase, total_records, workers, batch_size, duration_seconds, avg_ops_per_sec, peak_memory_mb, avg_cpu_percent
    ) VALUES (
        gen_random_uuid(), $1, $2, $3, $4, $5, $6, $7, $8, $9
    );
    "#;
    let duration_dec = Decimal::from_f64_retain(duration_seconds).unwrap_or_default();
    let avg_ops_dec = Decimal::from_f64_retain(avg_ops_per_sec).unwrap_or_default();
    let peak_mem_dec = Decimal::from_f64_retain(peak_mem).unwrap_or_default();
    let avg_cpu_dec = Decimal::from_f64_retain(avg_cpu).unwrap_or_default();

    let res = client.execute(
        query,
        &[
            &engine,
            &phase,
            &total_records,
            &workers,
            &batch_size,
            &duration_dec,
            &avg_ops_dec,
            &peak_mem_dec,
            &avg_cpu_dec,
        ],
    );
    if let Err(ref e) = res {
        eprintln!("Failed to record benchmark run: {}", e);
    }
    res?;
    Ok(())
}
