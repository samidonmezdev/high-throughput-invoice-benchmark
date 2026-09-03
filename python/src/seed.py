import argparse
import multiprocessing as mp
import time
from typing import Callable, Optional
import psycopg
from rich.console import Console
from rich.progress import (
    BarColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)

from src.config import DatabaseConfig, get_db_config
from src.db import create_secondary_indexes, init_schema, record_benchmark_run
from src.utils import ResourceMonitor, ThroughputTracker, apply_cpu_constraint, generate_synthetic_invoices_tsv

console = Console()

COPY_SQL = """
COPY invoices (id, customer_id, invoice_no, total_amount, currency, status, items)
FROM STDIN WITH (FORMAT text, DELIMITER E'\\t');
"""


def seed_worker(
    worker_id: int,
    target_count: int,
    batch_size: int,
    db_conn_str: str,
    progress_queue: mp.Queue,
    connect_fn: Optional[Callable] = None,
):
    if connect_fn is None:
        conn = psycopg.connect(db_conn_str, autocommit=False)
    else:
        conn = connect_fn(db_conn_str)

    try:
        cur = conn.cursor()
        remaining = target_count

        while remaining > 0:
            current_batch = min(batch_size, remaining)
            tsv_payload = generate_synthetic_invoices_tsv(current_batch)

            with cur.copy(COPY_SQL) as copy:
                copy.write(tsv_payload)

            conn.commit()
            remaining -= current_batch
            progress_queue.put(current_batch)

    finally:
        conn.close()
        progress_queue.put(None)  # Sentinel indicating worker finished


def run_seed(
    total: int,
    workers: int,
    batch_size: int,
    drop_schema: bool,
    defer_indexes: bool,
    config: DatabaseConfig,
    max_cpus: int = 0,
):
    if max_cpus > 0:
        constrained = apply_cpu_constraint(max_cpus)
        console.print(f"[yellow]Constrained execution to {constrained} CPU core(s).[/yellow]")

    console.print(f"[bold cyan]Starting High-Throughput Seeder[/bold cyan]")
    console.print(
        f"Target Total: [bold yellow]{total:,}[/bold yellow] | Workers: [bold green]{workers}[/bold green] | Batch Size: [bold]{batch_size:,}[/bold]"
    )

    if drop_schema:
        console.print(
            "[yellow]Initializing / dropping schema and recreating partitions...[/yellow]"
        )
        partitions = init_schema(
            config, partitions=config.default_partitions, drop_existing=True
        )
        console.print(f"[green]Created {len(partitions)} hash partitions.[/green]")

    monitor = ResourceMonitor()
    monitor.start()

    tracker = ThroughputTracker(total)
    progress_queue = mp.Queue()
    per_worker = total // workers
    remainder = total % workers

    processes = []
    start_time = time.time()

    for w_idx in range(workers):
        worker_target = per_worker + (remainder if w_idx == 0 else 0)
        p = mp.Process(
            target=seed_worker,
            args=(w_idx, worker_target, batch_size, config.conn_str, progress_queue),
        )
        p.start()
        processes.append(p)

    active_workers = workers
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
        TextColumn("• [bold green]{task.fields[ops]:,}[/bold green] ops/s"),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("Seeding invoices...", total=total, ops=0)

        while active_workers > 0:
            msg = progress_queue.get()
            if msg is None:
                active_workers -= 1
            else:
                stats = tracker.update(msg)
                progress.update(
                    task, completed=stats["processed"], ops=int(stats["current_ops"])
                )

    for p in processes:
        p.join()

    total_time = time.time() - start_time
    final_ops = total / total_time if total_time > 0 else 0
    peak_mem, avg_cpu = monitor.stop()

    record_benchmark_run(
        config=config,
        engine="python",
        phase="seed",
        total_records=total,
        workers=workers,
        batch_size=batch_size,
        duration_seconds=total_time,
        avg_ops_per_sec=final_ops,
        peak_memory_mb=peak_mem,
        avg_cpu_percent=avg_cpu,
    )

    console.print(
        f"[bold green]Seeding completed in {total_time:.2f}s ({final_ops:,.0f} ops/sec avg)[/bold green]"
    )
    console.print(
        f"Resources: Peak RAM: [bold cyan]{peak_mem:.1f} MB[/bold cyan] | Avg CPU: [bold cyan]{avg_cpu:.1f}%[/bold cyan]"
    )

    if defer_indexes:
        console.print("[cyan]Building secondary indexes concurrently...[/cyan]")
        create_secondary_indexes(config)
        console.print("[green]Indexes created successfully.[/green]")


def main():
    parser = argparse.ArgumentParser(description="High-Throughput Invoice Seeder")
    cfg = get_db_config()
    parser.add_argument(
        "--total", type=int, default=1000000, help="Total invoices to seed"
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=cfg.default_workers,
        help="Parallel worker count",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=cfg.default_batch_size,
        help="Batch size per copy",
    )
    parser.add_argument(
        "--max-cpus",
        type=int,
        default=0,
        help="Limit execution to N CPU cores",
    )
    parser.add_argument(
        "--drop-schema",
        action="store_true",
        help="Drop and recreate partitioned tables",
    )
    parser.add_argument(
        "--defer-indexes",
        action="store_true",
        help="Create secondary indexes after seeding",
    )

    args = parser.parse_args()
    run_seed(
        total=args.total,
        workers=args.workers,
        batch_size=args.batch_size,
        drop_schema=args.drop_schema,
        defer_indexes=args.defer_indexes,
        config=cfg,
        max_cpus=args.max_cpus,
    )


if __name__ == "__main__":
    main()

