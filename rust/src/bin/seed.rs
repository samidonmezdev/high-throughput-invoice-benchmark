use clap::Parser;
use invoice_system::config::DatabaseConfig;
use invoice_system::db::{create_secondary_indexes, init_schema, record_benchmark_run};
use invoice_system::invoices::generate_synthetic_invoices_tsv_into;
use invoice_system::tracker::{apply_cpu_constraint, ResourceMonitor, ThroughputTracker};
use postgres::{Client, NoTls};
use std::io::Write;
use std::sync::mpsc::channel;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Parser, Debug)]
#[command(author, version, about = "High-Throughput Invoice Seeder (Rust Engine)")]
struct Args {
    #[arg(long, default_value_t = 1000000)]
    total: i64,

    #[arg(long, default_value_t = 0)]
    workers: usize,

    #[arg(long, default_value_t = 25000)]
    batch_size: usize,

    #[arg(long, default_value_t = 0)]
    max_cpus: usize,

    #[arg(long)]
    drop_schema: bool,

    #[arg(long)]
    defer_indexes: bool,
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
    let total = args.total;

    if args.max_cpus > 0 {
        apply_cpu_constraint(args.max_cpus);
        println!("\x1b[33mConstrained Rust process to {} CPU core(s).\x1b[0m", args.max_cpus);
    }

    println!("\x1b[1;36mStarting High-Throughput Seeder (Rust Engine)\x1b[0m");
    println!(
        "Target Total: \x1b[1;33m{}\x1b[0m | Workers: \x1b[1;32m{}\x1b[0m | Batch Size: \x1b[1m{}\x1b[0m",
        total, workers, batch_size
    );

    let conn_str = cfg.conn_string();

    if args.drop_schema {
        println!("\x1b[33mInitializing / dropping schema and recreating partitions...\x1b[0m");
        let mut client = Client::connect(&conn_str, NoTls).expect("Database connection failed");
        let partitions = init_schema(&mut client, cfg.default_partitions, true).expect("Failed to init schema");
        println!("\x1b[32mCreated {} hash partitions.\x1b[0m", partitions.len());
    }

    let monitor = ResourceMonitor::new();
    let start_time = Instant::now();

    let (tx, rx) = channel::<i64>();
    let per_worker = total / (workers as i64);
    let remainder = total % (workers as i64);

    let mut handles = Vec::with_capacity(workers);

    for w_idx in 0..workers {
        let worker_target = per_worker + if w_idx == 0 { remainder } else { 0 };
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

            let mut tsv_buf = String::with_capacity(batch_size * 350);
            let mut remaining = worker_target;
            while remaining > 0 {
                let cur_batch = std::cmp::min(remaining, batch_size as i64) as usize;
                tsv_buf.clear();
                generate_synthetic_invoices_tsv_into(&mut tsv_buf, cur_batch);

                let copy_sql = "COPY invoices (id, customer_id, invoice_no, total_amount, currency, status, items) FROM STDIN WITH (FORMAT text, DELIMITER E'\\t');";
                match client.copy_in(copy_sql) {
                    Ok(mut writer) => {
                        if let Err(e) = writer.write_all(tsv_buf.as_bytes()) {
                            eprintln!("Worker {} copy write error: {}", w_idx, e);
                            break;
                        }
                        if let Err(e) = writer.finish() {
                            eprintln!("Worker {} copy finish error: {}", w_idx, e);
                            break;
                        }
                    }
                    Err(e) => {
                        eprintln!("Worker {} copy_in error: {}", w_idx, e);
                        break;
                    }
                }

                remaining -= cur_batch as i64;
                let _ = worker_tx.send(cur_batch as i64);
            }
        });

        handles.push(handle);
    }

    drop(tx); // Close original sender so rx closes when workers are done

    let mut tracker = ThroughputTracker::new(total);
    let mut last_print = Instant::now();

    while let Ok(count) = rx.recv() {
        let stats = tracker.update(count);
        if last_print.elapsed() >= Duration::from_millis(200) || stats.processed >= total {
            print!(
                "\r\x1b[KSeeding: [{:.1}%] {}/{} • \x1b[1;32m{:.0} ops/s\x1b[0m (avg: {:.0}) • elapsed: {}s • ETA: {}s",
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
        (total as f64) / total_duration
    } else {
        0.0
    };

    let (peak_mem, avg_cpu) = monitor.stop();

    let mut client = Client::connect(&conn_str, NoTls).expect("Database connection failed for recording");
    let _ = record_benchmark_run(
        &mut client,
        "rust",
        "seed",
        total,
        workers as i32,
        batch_size as i32,
        total_duration,
        final_avg_ops,
        peak_mem,
        avg_cpu,
    );

    println!(
        "\n\x1b[1;32mSeeding completed in {:.2}s ({:.0} ops/sec avg)\x1b[0m",
        total_duration, final_avg_ops
    );
    println!(
        "Resources: Peak RAM: \x1b[1;36m{:.1} MB\x1b[0m | Avg CPU: \x1b[1;36m{:.1}%\x1b[0m",
        peak_mem, avg_cpu
    );

    if args.defer_indexes {
        println!("\x1b[36mBuilding secondary indexes concurrently...\x1b[0m");
        if let Err(e) = create_secondary_indexes(&mut client) {
            eprintln!("Failed to create secondary indexes: {}", e);
        } else {
            println!("\x1b[32mIndexes created successfully.\x1b[0m");
        }
    }
}
