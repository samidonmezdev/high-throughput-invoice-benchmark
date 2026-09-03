import argparse
import io
import multiprocessing as mp
import time
from typing import Callable, List, Optional, Tuple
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
from src.db import get_partition_names, record_benchmark_run
from src.utils import ResourceMonitor, ThroughputTracker, apply_cpu_constraint, calculate_invoice_taxes

console = Console()


def process_partition_batch(
    partition_name: str,
    rows: List[Tuple],
    cur: psycopg.Cursor,
) -> Tuple[int, int, int]:
    if not rows:
        return 0, 0, 0

    processed_count = 0
    mismatch_count = 0
    buf = io.StringIO()

    for row_id, total_amount, items_data in rows:
        status, net, tax = calculate_invoice_taxes(items_data, float(total_amount))
        if status == "PROCESSED":
            processed_count += 1
        else:
            mismatch_count += 1
        buf.write(f"{row_id}\t{status}\t{net:.2f}\t{tax:.2f}\n")

    # Create temporary table for bulk staging
    cur.execute(
        """
        CREATE TEMP TABLE IF NOT EXISTS temp_invoice_batch (
            id UUID PRIMARY KEY,
            status VARCHAR(20),
            net_amount NUMERIC(12, 2),
            tax_amount NUMERIC(12, 2)
        ) ON COMMIT PRESERVE ROWS;
        """
    )

    # Stream batch into temp table via COPY
    with cur.copy(
        "COPY temp_invoice_batch FROM STDIN WITH (FORMAT text, DELIMITER E'\\t')"
    ) as copy:
        copy.write(buf.getvalue())

    # Execute high-speed set-based bulk update
    update_sql = f"""
        UPDATE {partition_name} AS inv
        SET status = t.status,
            net_amount = t.net_amount,
            tax_amount = t.tax_amount,
            updated_at = clock_timestamp()
        FROM temp_invoice_batch AS t
        WHERE inv.id = t.id;
    """
    cur.execute(update_sql)
    cur.execute("TRUNCATE temp_invoice_batch;")

    return len(rows), processed_count, mismatch_count


def partition_worker(
    partitions: List[str],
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
        for part in partitions:
            # Use server-side cursor with hold to stream records efficiently
            cursor_name = f"cur_{part}"
            cur.execute(
                f"DECLARE {cursor_name} NO SCROLL CURSOR WITH HOLD FOR SELECT id, total_amount, items FROM {part} WHERE status = 'PENDING';"
            )

            while True:
                cur.execute(f"FETCH {batch_size} FROM {cursor_name};")
                rows = cur.fetchall()
                if not rows:
                    break

                count, processed, mismatches = process_partition_batch(
                    part, rows, cur
                )
                conn.commit()
                progress_queue.put(
                    {
                        "count": count,
                        "processed": processed,
                        "mismatches": mismatches,
                    }
                )

            cur.execute(f"CLOSE {cursor_name};")
            conn.commit()
    finally:
        conn.close()
        progress_queue.put(None)


def run_processor(workers: int, batch_size: int, config: DatabaseConfig, max_cpus: int = 0):
    if max_cpus > 0:
        constrained = apply_cpu_constraint(max_cpus)
        console.print(f"[yellow]Constrained execution to {constrained} CPU core(s).[/yellow]")

    console.print(
        f"[bold cyan]Starting Partition-Parallel Invoice Calculation Engine[/bold cyan]"
    )

    partitions = get_partition_names(config)
    if not partitions:
        console.print(
            "[bold red]No partitions found! Run seed with --drop-schema first.[/bold red]"
        )
        return

    console.print(
        f"Found [bold yellow]{len(partitions)}[/bold yellow] partitions. Distributing across [bold green]{workers}[/bold green] workers..."
    )

    # Distribute partitions evenly among workers
    worker_partitions: List[List[str]] = [[] for _ in range(workers)]
    for idx, part in enumerate(partitions):
        worker_partitions[idx % workers].append(part)

    # Get total count of pending records
    with psycopg.connect(config.conn_str) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM invoices WHERE status = 'PENDING';")
            total_pending = cur.fetchone()[0]

    console.print(
        f"Total Pending Invoices to Process: [bold yellow]{total_pending:,}[/bold yellow]"
    )
    if total_pending == 0:
        console.print("[yellow]No pending invoices found to process.[/yellow]")
        return

    monitor = ResourceMonitor()
    monitor.start()

    tracker = ThroughputTracker(total_pending)
    progress_queue = mp.Queue()
    processes = []
    start_time = time.time()

    for w_idx in range(workers):
        parts = worker_partitions[w_idx]
        if not parts:
            continue
        p = mp.Process(
            target=partition_worker,
            args=(parts, batch_size, config.conn_str, progress_queue),
        )
        p.start()
        processes.append(p)

    active_workers = len(processes)
    total_processed = 0
    total_mismatches = 0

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
        task = progress.add_task(
            "Calculating & updating invoices...", total=total_pending, ops=0
        )

        while active_workers > 0:
            msg = progress_queue.get()
            if msg is None:
                active_workers -= 1
            else:
                total_processed += msg["processed"]
                total_mismatches += msg["mismatches"]
                stats = tracker.update(msg["count"])
                progress.update(
                    task, completed=stats["processed"], ops=int(stats["current_ops"])
                )

    for p in processes:
        p.join()

    total_time = time.time() - start_time
    avg_ops = total_pending / total_time if total_time > 0 else 0
    peak_mem, avg_cpu = monitor.stop()

    record_benchmark_run(
        config=config,
        engine="python",
        phase="process",
        total_records=total_pending,
        workers=workers,
        batch_size=batch_size,
        duration_seconds=total_time,
        avg_ops_per_sec=avg_ops,
        peak_memory_mb=peak_mem,
        avg_cpu_percent=avg_cpu,
    )

    console.print(
        f"[bold green]Processing completed in {total_time:.2f}s ({avg_ops:,.0f} ops/sec avg)[/bold green]"
    )
    console.print(
        f"Resources: Peak RAM: [bold cyan]{peak_mem:.1f} MB[/bold cyan] | Avg CPU: [bold cyan]{avg_cpu:.1f}%[/bold cyan]"
    )
    console.print(
        f"Status breakdown: [green]PROCESSED: {total_processed:,}[/green] | [red]MISMATCH: {total_mismatches:,}[/red]"
    )


def main():
    parser = argparse.ArgumentParser(
        description="Partition-Parallel Invoice Processing Engine"
    )
    cfg = get_db_config()
    parser.add_argument(
        "--workers",
        type=int,
        default=cfg.default_workers,
        help="Number of parallel worker processes",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=10000,
        help="Batch size per streaming fetch and update",
    )
    parser.add_argument(
        "--max-cpus",
        type=int,
        default=0,
        help="Limit execution to N CPU cores",
    )

    args = parser.parse_args()
    run_processor(
        workers=args.workers,
        batch_size=args.batch_size,
        config=cfg,
        max_cpus=args.max_cpus,
    )


if __name__ == "__main__":
    main()

