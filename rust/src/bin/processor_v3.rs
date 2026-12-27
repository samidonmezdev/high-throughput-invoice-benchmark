use clap::Parser;
use invoice_system::config::DatabaseConfig;
use invoice_system::db::{get_partition_names, record_benchmark_run};
use invoice_system::invoices_v3::{calculate_invoice_taxes_v3, InvoiceItemLite};
use invoice_system::tracker::{apply_cpu_constraint, ResourceMonitor, ThroughputTracker};
use postgres::{Client, NoTls};
use rust_decimal::prelude::ToPrimitive;
use std::fmt::Write as FmtWrite;
use std::io::Write as IoWrite;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser, Debug)]
#[command(author, version, about = "High-Throughput Invoice Processor (Rust v3 Apex)")]
struct Args {
    #[arg(long, default_value_t = 0)]
    workers: usize,

    #[arg(long, default_value_t = 10000)]
    batch_size: usize,

    #[arg(long, default_value_t = 0)]
    max_cpus: usize,
}

struct BatchResult {
    count: i64,
    processed: i64,
    mismatches: i64,
}

fn main() {
    let args = Args::parse();
    let cfg = DatabaseConfig::from_env();

    let workers = if args.workers > 0 {
        args.workers
    } else {
        cfg.default_workers
    };
    let batch_size = args.batch_size;

    if args.max_cpus > 0 {
        apply_cpu_constraint(args.max_cpus);
        println!("\x1b[33mConstrained Rust v3 process to {} CPU core(s).\x1b[0m", args.max_cpus);
    }

    println!("\x1b[1;36mStarting Apex Partition-Parallel Processor (Rust v3 Engine)\x1b[0m");
    println!("Workers: \x1b[1;32m{}\x1b[0m | Batch Size: \x1b[1m{}\x1b[0m | Allocator: \x1b[1;35mmimalloc\x1b[0m | Single-Pass JSON: \x1b[1;32mActive\x1b[0m", workers, batch_size);

    let conn_str = cfg.conn_string();
    let mut main_client = Client::connect(&conn_str, NoTls).expect("Database connection failed");

    let partitions = get_partition_names(&mut main_client).expect("Failed to get partition names");
    if partitions.is_empty() {
        eprintln!("\x1b[1;31mNo partitions found! Run seed with --drop-schema first.\x1b[0m");
        return;
    }

    println!(
        "Found \x1b[1;33m{}\x1b[0m partitions. Distributing across \x1b[1;32m{}\x1b[0m workers...",
        partitions.len(),
        workers
    );

    let row = main_client
        .query_one("SELECT COUNT(*) FROM invoices WHERE status = 'PENDING';", &[])
        .expect("Failed to count pending invoices");
    let total_pending: i64 = row.get(0);

    println!("Total Pending Invoices to Process: \x1b[1;33m{}\x1b[0m", total_pending);
    if total_pending == 0 {
        println!("\x1b[33mNo pending invoices found to process.\x1b[0m");
        return;
    }

    let mut worker_partitions: Vec<Vec<String>> = vec![Vec::new(); workers];
    for (i, part) in partitions.iter().enumerate() {
        worker_partitions[i % workers].push(part.clone());
    }

    let monitor = ResourceMonitor::new();
    let start_time = Instant::now();

    let (tx, rx) = channel::<BatchResult>();
    let total_processed = Arc::new(AtomicI64::new(0));
    let total_mismatches = Arc::new(AtomicI64::new(0));

    let mut handles = Vec::with_capacity(workers);

    for w_idx in 0..workers {
        let parts = worker_partitions[w_idx].clone();
        if parts.is_empty() {
            continue;
        }

        let worker_tx = tx.clone();
        let thread_conn_str = conn_str.clone();

        let handle = thread::spawn(move || {
            let mut client = match Client::connect(&thread_conn_str, NoTls) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("Worker {} failed to connect: {}", w_idx, e);
                    return;
                }
            };

            for part in parts {
                let init_temp_sql = r#"
                CREATE TEMP TABLE IF NOT EXISTS temp_invoice_batch (
                    id UUID PRIMARY KEY,
                    status VARCHAR(20),
                    net_amount NUMERIC(12, 2),
                    tax_amount NUMERIC(12, 2)
                ) ON COMMIT PRESERVE ROWS;
                "#;
                if let Err(e) = client.batch_execute(init_temp_sql) {
                    eprintln!("Worker {} temp table error on {}: {}", w_idx, part, e);
                    continue;
                }

                // Prepare statement for fast execution without re-planning
                let prep_stmt_name = format!("stmt_upd_{}", part);
                let prep_sql = format!(
                    r#"
                    PREPARE {} AS
                    UPDATE {} AS inv
                    SET status = t.status,
                        net_amount = t.net_amount,
                        tax_amount = t.tax_amount,
                        updated_at = clock_timestamp()
                    FROM temp_invoice_batch AS t
                    WHERE inv.id = t.id;
                    "#,
                    prep_stmt_name, part
                );
                let _ = client.batch_execute(&prep_sql);

                let cursor_name = format!("cur_{}", part);
                let declare_sql = format!(
                    "DECLARE {} NO SCROLL CURSOR WITH HOLD FOR SELECT id, total_amount, items FROM {} WHERE status = 'PENDING';",
                    cursor_name, part
                );
                if let Err(e) = client.batch_execute(&declare_sql) {
                    eprintln!("Worker {} declare cursor error on {}: {}", w_idx, part, e);
                    continue;
                }

                let fetch_sql = format!("FETCH {} FROM {};", batch_size, cursor_name);
                let exec_update_sql = format!("EXECUTE {}; TRUNCATE temp_invoice_batch;", prep_stmt_name);
                let mut tsv_buf = String::with_capacity(batch_size * 80);

                loop {
                    let rows = match client.query(&fetch_sql, &[]) {
                        Ok(r) => r,
                        Err(e) => {
                            eprintln!("Worker {} fetch error on {}: {}", w_idx, part, e);
                            break;
                        }
                    };

                    if rows.is_empty() {
                        break;
                    }

                    let batch_len = rows.len();
                    let mut processed = 0i64;
                    let mut mismatches = 0i64;
                    tsv_buf.clear();

                    for r in &rows {
                        let id: uuid::Uuid = r.get(0);
                        let total_amount: rust_decimal::Decimal = r.get(1);
                        let total_f64 = total_amount.to_f64().unwrap_or(0.0);

                        // Single-pass direct deserialization - ZERO intermediate DOM!
                        let (status, net, tax) = match r.try_get::<_, postgres_types::Json<Vec<InvoiceItemLite>>>(2) {
                            Ok(postgres_types::Json(items)) => calculate_invoice_taxes_v3(&items, total_f64),
                            Err(_) => ("MISMATCH_FLAGGED", 0.0, 0.0),
                        };

                        if status == "PROCESSED" {
                            processed += 1;
                        } else {
                            mismatches += 1;
                        }

                        let _ = writeln!(tsv_buf, "{}\t{}\t{:.2}\t{:.2}", id, status, net, tax);
                    }

                    // Bulk stream into temp table
                    let copy_sql = "COPY temp_invoice_batch FROM STDIN WITH (FORMAT text, DELIMITER E'\\t');";
                    match client.copy_in(copy_sql) {
                        Ok(mut writer) => {
                            let _ = writer.write_all(tsv_buf.as_bytes());
                            let _ = writer.finish();
                        }
                        Err(e) => {
                            eprintln!("Worker {} copy_in error on {}: {}", w_idx, part, e);
                            break;
                        }
                    }

                    // Execute prepared plan with single query
                    if let Err(e) = client.batch_execute(&exec_update_sql) {
                        eprintln!("Worker {} update execute error on {}: {}", w_idx, part, e);
                        break;
                    }

                    let _ = worker_tx.send(BatchResult {
                        count: batch_len as i64,
                        processed,
                        mismatches,
                    });
                }

                let close_sql = format!("CLOSE {}; DEALLOCATE {};", cursor_name, prep_stmt_name);
                let _ = client.batch_execute(&close_sql);
            }
        });

        handles.push(handle);
    }

    drop(tx);

    let mut tracker = ThroughputTracker::new(total_pending);
    let mut last_print = Instant::now();

    while let Ok(res) = rx.recv() {
        total_processed.fetch_add(res.processed, Ordering::Relaxed);
        total_mismatches.fetch_add(res.mismatches, Ordering::Relaxed);
        let stats = tracker.update(res.count);

        if last_print.elapsed() >= Duration::from_millis(200) || stats.processed >= total_pending {
            print!(
                "\r\x1b[KProcessing (Rust v3): [{:.1}%] {}/{} • \x1b[1;32m{:.0} ops/s\x1b[0m (avg: {:.0}) • elapsed: {}s • ETA: {}s",
                stats.progress_pct,
                stats.processed,
                stats.total,
                stats.current_ops,
                stats.avg_ops,
                stats.elapsed.as_secs(),
                stats.eta.as_secs()
            );
            std::io::stdout().flush().unwrap();
            last_print = Instant::now();
        }
    }

    for handle in handles {
        let _ = handle.join();
    }

    let total_duration = start_time.elapsed().as_secs_f64();
    let final_avg_ops = if total_duration > 0.0 {
        (total_pending as f64) / total_duration
    } else {
        0.0
    };

    let (peak_mem, avg_cpu) = monitor.stop();

    let _ = record_benchmark_run(
        &mut main_client,
        "rust_v3",
        "process",
        total_pending,
        workers as i32,
        batch_size as i32,
        total_duration,
        final_avg_ops,
        peak_mem,
        avg_cpu,
    );

    println!(
        "\n\x1b[1;32mProcessing completed in {:.2}s ({:.0} ops/sec avg)\x1b[0m",
        total_duration, final_avg_ops
    );
    println!(
        "Benchmark Recorded [RUST_V3 PROCESS]: Peak RAM: \x1b[1m{:.2} MB\x1b[0m | Avg CPU: \x1b[1m{:.2}%\x1b[0m",
        peak_mem, avg_cpu
    );
}
