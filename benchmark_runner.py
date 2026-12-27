#!/usr/bin/env python3
"""Automated Benchmark Runner Orchestrator.

Sequentially executes invoice generation and processing benchmarks across
Rust, Go, and Python engines, asserts database correctness, records execution
metrics, and prints consolidated performance comparison tables.
"""

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

# Ensure python/ is in sys.path for database and config imports
REPO_ROOT = Path(__file__).resolve().parent
PYTHON_DIR = REPO_ROOT / "python"
if str(PYTHON_DIR) not in sys.path:
    sys.path.insert(0, str(PYTHON_DIR))

from src.config import DatabaseConfig, get_db_config  # noqa: E402
from src.db import get_connection  # noqa: E402

SUPPORTED_ENGINES = ["rust", "rust_v2", "rust_v3", "go", "python"]
ENGINE_LABELS = {
    "rust": "🦀 Rust (v1)",
    "rust_v2": "⚡ Rust (v2 Ultra)",
    "rust_v3": "🚀 Rust (v3 Apex)",
    "go": "🐹 Go",
    "python": "🐍 Python",
}


def parse_args(args: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Unified Multi-Engine High-Throughput Benchmark Runner",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--engines",
        type=str,
        default="rust,go,python",
        help="Comma-separated list of engines to run (e.g. 'rust,go,python')",
    )
    parser.add_argument(
        "--total",
        type=int,
        default=1000000,
        help="Total number of invoices to seed and process per engine",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=os.cpu_count() or 4,
        help="Number of parallel worker threads / goroutines / processes",
    )
    parser.add_argument(
        "--max-cpus",
        type=int,
        default=0,
        help="Limit execution to N CPU cores (0 for unconstrained)",
    )
    parser.add_argument(
        "--seed-batch",
        type=int,
        default=25000,
        help="Batch size per streaming COPY / CopyFrom during seeding",
    )
    parser.add_argument(
        "--process-batch",
        type=int,
        default=10000,
        help="Batch size per cursor fetch and bulk update during processing",
    )
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="Force recompilation of Go and Rust binaries before running",
    )

    parsed = parser.parse_args(args)

    raw_engines = [e.strip().lower() for e in parsed.engines.split(",") if e.strip()]
    for eng in raw_engines:
        if eng not in SUPPORTED_ENGINES:
            parser.error(
                f"Unsupported engine: '{eng}'. Must be one or more of {SUPPORTED_ENGINES}"
            )
    parsed.engines = raw_engines
    return parsed


def get_cargo_bin() -> str:
    cargo = shutil.which("cargo")
    if cargo:
        return cargo
    home_cargo = Path.home() / ".cargo" / "bin" / "cargo"
    if home_cargo.exists():
        return str(home_cargo)
    raise FileNotFoundError(
        "Cargo binary not found. Please install Rust or add cargo to PATH."
    )


def get_go_bin() -> str:
    go = shutil.which("go")
    if go:
        return go
    candidates = [
        Path("/usr/local/go/bin/go"),
        Path.home() / "go" / "bin" / "go",
    ]
    for candidate in candidates:
        if candidate.exists():
            return str(candidate)
    raise FileNotFoundError(
        "Go binary not found. Please install Go or add go to PATH."
    )


def ensure_binaries(
    engines: List[str], rebuild: bool = False, repo_root: Optional[Path] = None
) -> None:
    root = repo_root or REPO_ROOT
    console = Console()

    if any(e in engines for e in ["rust", "rust_v2", "rust_v3"]):
        rust_dir = root / "rust"
        bin_dir = rust_dir / "bin"
        all_bins = ["seed", "processor", "seed_v2", "processor_v2", "seed_v3", "processor_v3"]

        needs_build = rebuild or any(not (bin_dir / b).exists() for b in all_bins)
        if needs_build:
            console.print(
                "[bold yellow]Building Rust binaries in release mode...[/bold yellow]"
            )
            cargo_cmd = get_cargo_bin()
            subprocess.run(
                [cargo_cmd, "build", "--release"],
                cwd=str(rust_dir),
                check=True,
            )
            os.makedirs(str(bin_dir), exist_ok=True)
            for b in all_bins:
                src = rust_dir / "target" / "release" / b
                if src.exists():
                    dst = bin_dir / b
                    shutil.copy2(str(src), str(dst))
                    os.chmod(str(dst), 0o755)
            console.print(
                "[bold green]Rust binaries compiled successfully.[/bold green]"
            )

    if "go" in engines:
        go_dir = root / "go"
        bin_dir = go_dir / "bin"
        seed_bin = bin_dir / "seed"
        proc_bin = bin_dir / "processor"

        needs_build = rebuild or not (
            os.path.exists(seed_bin) and os.path.exists(proc_bin)
        )
        if needs_build:
            console.print(
                "[bold yellow]Building Go binaries with stripped debug tables...[/bold yellow]"
            )
            go_cmd = get_go_bin()
            os.makedirs(str(bin_dir), exist_ok=True)
            subprocess.run(
                [
                    go_cmd,
                    "build",
                    "-ldflags=-s -w",
                    "-o",
                    "bin/seed",
                    "./cmd/seed",
                ],
                cwd=str(go_dir),
                check=True,
            )
            subprocess.run(
                [
                    go_cmd,
                    "build",
                    "-ldflags=-s -w",
                    "-o",
                    "bin/processor",
                    "./cmd/processor",
                ],
                cwd=str(go_dir),
                check=True,
            )
            os.chmod(str(seed_bin), 0o755)
            os.chmod(str(proc_bin), 0o755)
            console.print(
                "[bold green]Go binaries compiled successfully.[/bold green]"
            )


def verify_seed(config: Optional[DatabaseConfig], total: int) -> int:
    with get_connection(config) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM invoices;")
            row = cur.fetchone()
            count = row[0] if row else 0

    if count != total:
        raise AssertionError(
            f"Seed verification failed: expected {total} invoices, but found {count} in database."
        )
    return count


def verify_process(
    config: Optional[DatabaseConfig], total: int
) -> Tuple[int, int]:
    with get_connection(config) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 
                    COUNT(*) FILTER (WHERE status = 'PROCESSED'),
                    COUNT(*) FILTER (WHERE status = 'MISMATCH_FLAGGED')
                FROM invoices;
                """
            )
            row = cur.fetchone()
            processed = row[0] if row and row[0] is not None else 0
            mismatches = row[1] if row and row[1] is not None else 0

    if processed != total or mismatches != 0:
        raise AssertionError(
            f"Process verification failed: expected {total} PROCESSED and 0 MISMATCH_FLAGGED, "
            f"but found {processed} PROCESSED and {mismatches} MISMATCH_FLAGGED."
        )
    return processed, mismatches


def fetch_run_metrics(
    config: Optional[DatabaseConfig], engine: str
) -> Dict[str, Any]:
    metrics = {}
    with get_connection(config) as conn:
        with conn.cursor() as cur:
            for phase in ["seed", "process"]:
                cur.execute(
                    """
                    SELECT 
                        total_records, 
                        workers, 
                        batch_size, 
                        duration_seconds, 
                        avg_ops_per_sec, 
                        peak_memory_mb, 
                        avg_cpu_percent, 
                        created_at
                    FROM benchmark_runs
                    WHERE engine = %s AND phase = %s
                    ORDER BY created_at DESC
                    LIMIT 1;
                    """,
                    (engine, phase),
                )
                row = cur.fetchone()
                if row:
                    metrics[phase] = {
                        "total_records": int(row[0]),
                        "workers": int(row[1]),
                        "batch_size": int(row[2]),
                        "duration_seconds": float(row[3])
                        if row[3] is not None
                        else 0.0,
                        "avg_ops_per_sec": float(row[4])
                        if row[4] is not None
                        else 0.0,
                        "peak_memory_mb": float(row[5])
                        if row[5] is not None
                        else 0.0,
                        "avg_cpu_percent": float(row[6])
                        if row[6] is not None
                        else 0.0,
                        "created_at": str(row[7]),
                    }
    return metrics


def run_engine(
    engine: str,
    args: argparse.Namespace,
    config: Optional[DatabaseConfig] = None,
    repo_root: Optional[Path] = None,
) -> Dict[str, Any]:
    root = repo_root or REPO_ROOT
    console = Console()
    label = ENGINE_LABELS.get(engine, engine.capitalize())

    console.print(
        Panel(
            f"[bold cyan]Running {label} Engine Benchmark[/bold cyan]",
            expand=False,
        )
    )

    if engine in ["rust", "rust_v2", "rust_v3"]:
        bin_suffix = "_v3" if engine == "rust_v3" else ("_v2" if engine == "rust_v2" else "")
        seed_bin_name = f"seed{bin_suffix}"
        proc_bin_name = f"processor{bin_suffix}"
        seed_cmd = [
            str(root / "rust" / "bin" / seed_bin_name),
            "--drop-schema",
            "--defer-indexes",
            "--total",
            str(args.total),
            "--workers",
            str(args.workers),
            "--batch-size",
            str(args.seed_batch),
        ]
        if args.max_cpus > 0:
            seed_cmd.extend(["--max-cpus", str(args.max_cpus)])

        process_cmd = [
            str(root / "rust" / "bin" / proc_bin_name),
            "--workers",
            str(args.workers),
            "--batch-size",
            str(args.process_batch),
        ]
        if args.max_cpus > 0:
            process_cmd.extend(["--max-cpus", str(args.max_cpus)])
        env = os.environ.copy()

    elif engine == "go":
        seed_cmd = [
            str(root / "go" / "bin" / "seed"),
            "-drop-schema",
            "-defer-indexes",
            "-total",
            str(args.total),
            "-workers",
            str(args.workers),
            "-batch",
            str(args.seed_batch),
        ]
        if args.max_cpus > 0:
            seed_cmd.extend(["-max-cpus", str(args.max_cpus)])

        process_cmd = [
            str(root / "go" / "bin" / "processor"),
            "-workers",
            str(args.workers),
            "-batch",
            str(args.process_batch),
        ]
        if args.max_cpus > 0:
            process_cmd.extend(["-max-cpus", str(args.max_cpus)])
        env = os.environ.copy()

    elif engine == "python":
        py_exe = sys.executable
        seed_cmd = [
            py_exe,
            "-m",
            "src.seed",
            "--drop-schema",
            "--defer-indexes",
            "--total",
            str(args.total),
            "--workers",
            str(args.workers),
            "--batch-size",
            str(args.seed_batch),
        ]
        if args.max_cpus > 0:
            seed_cmd.extend(["--max-cpus", str(args.max_cpus)])

        process_cmd = [
            py_exe,
            "-m",
            "src.processor",
            "--workers",
            str(args.workers),
            "--batch-size",
            str(args.process_batch),
        ]
        if args.max_cpus > 0:
            process_cmd.extend(["--max-cpus", str(args.max_cpus)])

        env = os.environ.copy()
        pythonpath = str(root / "python")
        if "PYTHONPATH" in env:
            env["PYTHONPATH"] = f"{pythonpath}:{env['PYTHONPATH']}"
        else:
            env["PYTHONPATH"] = pythonpath

    else:
        raise ValueError(f"Unknown engine: {engine}")

    # Phase 1: Seed
    console.print(
        f"[{label}] [bold]Phase 1/2: Seeding {args.total:,} invoices...[/bold]"
    )
    subprocess.run(seed_cmd, check=True, env=env)

    # Verify Seed
    console.print(f"[{label}] [dim]Verifying seeded count in PostgreSQL...[/dim]")
    seed_count = verify_seed(config, args.total)
    console.print(
        f"[{label}] [green]✓ Seed verified: {seed_count:,} records loaded successfully.[/green]"
    )

    # Phase 2: Process
    console.print(
        f"[{label}] [bold]Phase 2/2: Processing {args.total:,} invoices...[/bold]"
    )
    subprocess.run(process_cmd, check=True, env=env)

    # Verify Process
    console.print(
        f"[{label}] [dim]Verifying processed records and mismatches in PostgreSQL...[/dim]"
    )
    processed_count, mismatch_count = verify_process(config, args.total)
    console.print(
        f"[{label}] [green]✓ Process verified: {processed_count:,} processed, {mismatch_count} mismatches.[/green]"
    )

    # Fetch Metrics
    metrics = fetch_run_metrics(config, engine)
    return metrics


def print_comparison_table(
    results: Dict[str, Dict[str, Any]], console: Optional[Console] = None
) -> Table:
    if console is None:
        console = Console()

    table = Table(
        title="⚡ High-Throughput Invoice Benchmark Results & Comparison",
        show_header=True,
        header_style="bold magenta",
        title_style="bold green",
    )
    table.add_column("Engine", style="bold", justify="left")
    table.add_column("Phase", justify="left")
    table.add_column("Total Records", justify="right")
    table.add_column("Duration (s)", justify="right")
    table.add_column("Throughput (Ops/sec)", justify="right", style="bold")
    table.add_column("Speedup Ratio", justify="right")
    table.add_column("Peak RAM (MB)", justify="right")
    table.add_column("Avg CPU (%)", justify="right")

    # Determine baseline throughput per phase
    baseline_ops = {}
    for phase in ["seed", "process"]:
        if (
            "python" in results
            and phase in results["python"]
            and results["python"][phase]["avg_ops_per_sec"] > 0
        ):
            baseline_ops[phase] = results["python"][phase]["avg_ops_per_sec"]
        else:
            all_ops = [
                res[phase]["avg_ops_per_sec"]
                for eng, res in results.items()
                if phase in res and res[phase].get("avg_ops_per_sec", 0) > 0
            ]
            baseline_ops[phase] = min(all_ops) if all_ops else 1.0

    engine_order = ["rust", "go", "python"]
    ordered_engines = [e for e in engine_order if e in results] + [
        e for e in results if e not in engine_order
    ]

    for engine in ordered_engines:
        engine_res = results[engine]
        label = ENGINE_LABELS.get(engine, engine.capitalize())

        for phase in ["seed", "process"]:
            if phase not in engine_res:
                continue
            m = engine_res[phase]
            ops = m.get("avg_ops_per_sec", 0.0)
            dur = m.get("duration_seconds", 0.0)
            total = m.get("total_records", 0)
            ram = m.get("peak_memory_mb", 0.0)
            cpu = m.get("avg_cpu_percent", 0.0)

            base = baseline_ops.get(phase, 1.0)
            ratio = (ops / base) if base > 0 else 1.0

            if abs(ratio - 1.0) < 0.01:
                speedup_str = "1.00x (baseline)"
            elif ratio > 1.0:
                speedup_str = f"[bold green]{ratio:.2f}x[/bold green]"
            else:
                speedup_str = f"[bold red]{ratio:.2f}x[/bold red]"

            phase_label = (
                "Seed (COPY)" if phase == "seed" else "Process (Tax & Update)"
            )

            table.add_row(
                label,
                phase_label,
                f"{total:,}",
                f"{dur:.2f}s",
                f"[bold cyan]{ops:,.0f}[/bold cyan]",
                speedup_str,
                f"{ram:.1f} MB",
                f"{cpu:.1f}%",
            )

    console.print()
    console.print(table)
    console.print(
        "\n📊 [bold]Grafana Dashboard:[/bold] "
        "[link=http://localhost:3000/d/invoice-benchmark-dashboard]http://localhost:3000/d/invoice-benchmark-dashboard[/link] "
        "(or [link=http://localhost:3000]http://localhost:3000[/link])\n"
    )
    return table


def main():
    args = parse_args()
    config = get_db_config()
    console = Console()

    console.print(
        Panel.fit(
            f"[bold cyan]High-Throughput Invoice Benchmark Orchestrator[/bold cyan]\n"
            f"Engines: [bold yellow]{', '.join(args.engines)}[/bold yellow] | "
            f"Total: [bold green]{args.total:,}[/bold green] | "
            f"Workers: [bold green]{args.workers}[/bold green] | "
            f"Max CPUs: [bold green]{args.max_cpus}[/bold green]",
            border_style="cyan",
        )
    )

    ensure_binaries(args.engines, args.rebuild)

    results = {}
    for engine in args.engines:
        results[engine] = run_engine(engine, args, config)

    print_comparison_table(results, console)


if __name__ == "__main__":
    main()
