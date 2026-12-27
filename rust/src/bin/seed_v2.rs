use clap::Parser;
use invoice_system::config::DatabaseConfig;
use invoice_system::db::{create_secondary_indexes, init_schema, record_benchmark_run};
use invoice_system::invoices_v2::generate_synthetic_invoices_tsv_into_v2;
use invoice_system::tracker::{apply_cpu_constraint, ResourceMonitor, ThroughputTracker};
use postgres::{Client, NoTls};
use std::io::Write;
use std::sync::mpsc::channel;
use std::thread;
use std::time::{Duration, Instant};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser, Debug)]
#[command(author, version, about = "High-Throughput Invoice Seeder (Rust v2 Ultra-Optimized)")]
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
        println!("\x1b[33mConstrained Rust v2 process to {} CPU core(s).\x1b[0m", args.max_cpus);
    }

    println!("\x1b[1;36mStarting Ultra-Optimized Seeder (Rust v2 Engine)\x1b[0m");
    println!(
        "Target Total: \x1b[1;33m{}\x1b[0m | Workers: \x1b[1;32m{}\x1b[0m | Batch Size: \x1b[1m{}\x1b[0m | Allocator: \x1b[1;35mmimalloc\x1b[0m",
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

            let mut remaining = worker_target;
            let mut tsv_data = String::with_capacity(batch_size * 250);

            while remaining > 0 {
                let cur_batch = std::cmp::min(remaining, batch_size as i64) as usize;
                tsv_data.clear();
                generate_synthetic_invoices_tsv_into_v2(&mut tsv_data, cur_batch);

                let copy_sql = "COPY invoices (id, customer_id, invoice_no, total_amount, currency, status, items) FROM STDIN WITH (FORMAT text, DELIMITER E'\\t');";
                match client.copy_in(copy_sql) {
                    Ok(mut writer) => {
                        if let Err(e) = writer.write_all(tsv_data.as_bytes()) {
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

    drop(tx);

    let mut tracker = ThroughputTracker::new(total);
    let mut last_print = Instant::now();

    while let Ok(count) = rx.recv() {
        let stats = tracker.update(count);
        if last_print.elapsed() >= Duration::from_millis(200) || stats.processed >= total {
            print!(
                "\r\x1b[KSeeding (Rust v2): [{:.1}%] {}/{} • \x1b[1;32m{:.0} ops/s\x1b[0m (avg: {:.0}) • elapsed: {}s • ETA: {}s",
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

    let seed_duration = start_time.elapsed().as_secs_f64();
    let seed_avg_ops = if seed_duration > 0.0 {
        (total as f64) / seed_duration
    } else {
        0.0
    };

    println!(
        "\n\x1b[1;32mSeeding completed in {:.2}s ({:.0} ops/sec avg)\x1b[0m",
        seed_duration, seed_avg_ops
    );

    let mut main_client = Client::connect(&conn_str, NoTls).expect("Main DB connection failed");

    if args.defer_indexes {
        println!("\x1b[33mCreating secondary indexes on partitioned tables...\x1b[0m");
        let idx_start = Instant::now();
        create_secondary_indexes(&mut main_client).expect("Failed to create secondary indexes");
        println!("\x1b[32mSecondary indexes created in {:.2}s\x1b[0m", idx_start.elapsed().as_secs_f64());
    }

    let (peak_mem, avg_cpu) = monitor.stop();

    let _ = record_benchmark_run(
        &mut main_client,
        "rust_v2",
        "seed",
        total,
        workers as i32,
        batch_size as i32,
        seed_duration,
        seed_avg_ops,
        peak_mem,
        avg_cpu,
    );

    println!(
        "Benchmark Recorded [RUST_V2 SEED]: Peak RAM: \x1b[1m{:.2} MB\x1b[0m | Avg CPU: \x1b[1m{:.2}%\x1b[0m",
        peak_mem, avg_cpu
    );
}
