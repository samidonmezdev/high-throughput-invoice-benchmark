import os
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmark_runner import (
    parse_args,
    ensure_binaries,
    verify_seed,
    verify_process,
    fetch_run_metrics,
    run_engine,
    print_comparison_table,
)


def test_benchmark_runner_args():
    args = parse_args(["--engines", "rust,go", "--total", "1000", "--workers", "2"])
    assert args.engines == ["rust", "go"]
    assert args.total == 1000
    assert args.workers == 2


def test_parse_args_defaults():
    args = parse_args([])
    assert args.engines == ["rust", "go", "python"]
    assert args.total == 1000000
    assert args.workers >= 1
    assert args.max_cpus == 0
    assert args.seed_batch == 25000
    assert args.process_batch == 10000
    assert args.rebuild is False


def test_parse_args_all_flags():
    args = parse_args([
        "--engines", "python",
        "--total", "50000",
        "--workers", "4",
        "--max-cpus", "2",
        "--seed-batch", "5000",
        "--process-batch", "2500",
        "--rebuild",
    ])
    assert args.engines == ["python"]
    assert args.total == 50000
    assert args.workers == 4
    assert args.max_cpus == 2
    assert args.seed_batch == 5000
    assert args.process_batch == 2500
    assert args.rebuild is True


def test_parse_args_invalid_engine():
    with pytest.raises(SystemExit):
        parse_args(["--engines", "unknown_engine"])


def test_verify_seed_success():
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_cur.fetchone.return_value = (5000,)

    with patch("benchmark_runner.get_connection", return_value=mock_conn):
        count = verify_seed(None, 5000)
        assert count == 5000


def test_verify_seed_failure():
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_cur.fetchone.return_value = (4999,)

    with patch("benchmark_runner.get_connection", return_value=mock_conn):
        with pytest.raises(AssertionError, match="Seed verification failed"):
            verify_seed(None, 5000)


def test_verify_process_success():
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_cur.fetchone.return_value = (5000, 0)

    with patch("benchmark_runner.get_connection", return_value=mock_conn):
        processed, mismatched = verify_process(None, 5000)
        assert processed == 5000
        assert mismatched == 0


def test_verify_process_failure_count():
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_cur.fetchone.return_value = (4990, 0)

    with patch("benchmark_runner.get_connection", return_value=mock_conn):
        with pytest.raises(AssertionError, match="Process verification failed"):
            verify_process(None, 5000)


def test_verify_process_failure_mismatch():
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_cur.fetchone.return_value = (5000, 5)

    with patch("benchmark_runner.get_connection", return_value=mock_conn):
        with pytest.raises(AssertionError, match="Process verification failed"):
            verify_process(None, 5000)


def test_fetch_run_metrics():
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    # Return seed row, then process row
    mock_cur.fetchone.side_effect = [
        (10000, 4, 5000, 0.2, 50000.0, 150.5, 75.2, "2026-09-04T00:00:00Z"),
        (10000, 4, 2500, 0.1, 100000.0, 180.0, 80.0, "2026-09-04T00:00:01Z"),
    ]

    with patch("benchmark_runner.get_connection", return_value=mock_conn):
        metrics = fetch_run_metrics(None, "rust")
        assert "seed" in metrics
        assert "process" in metrics
        assert metrics["seed"]["avg_ops_per_sec"] == 50000.0
        assert metrics["seed"]["peak_memory_mb"] == 150.5
        assert metrics["process"]["avg_ops_per_sec"] == 100000.0


def test_print_comparison_table_with_python_baseline():
    results = {
        "python": {
            "seed": {"total_records": 10000, "duration_seconds": 0.5, "avg_ops_per_sec": 20000.0, "peak_memory_mb": 200.0, "avg_cpu_percent": 80.0},
            "process": {"total_records": 10000, "duration_seconds": 0.4, "avg_ops_per_sec": 25000.0, "peak_memory_mb": 220.0, "avg_cpu_percent": 85.0},
        },
        "rust": {
            "seed": {"total_records": 10000, "duration_seconds": 0.1, "avg_ops_per_sec": 100000.0, "peak_memory_mb": 50.0, "avg_cpu_percent": 90.0},
            "process": {"total_records": 10000, "duration_seconds": 0.08, "avg_ops_per_sec": 125000.0, "peak_memory_mb": 55.0, "avg_cpu_percent": 95.0},
        },
    }
    table = print_comparison_table(results)
    assert table is not None
    assert len(table.rows) == 4  # 2 phases * 2 engines


def test_print_comparison_table_without_python():
    results = {
        "go": {
            "seed": {"total_records": 10000, "duration_seconds": 0.2, "avg_ops_per_sec": 50000.0, "peak_memory_mb": 100.0, "avg_cpu_percent": 85.0},
            "process": {"total_records": 10000, "duration_seconds": 0.15, "avg_ops_per_sec": 66666.0, "peak_memory_mb": 110.0, "avg_cpu_percent": 90.0},
        },
        "rust": {
            "seed": {"total_records": 10000, "duration_seconds": 0.1, "avg_ops_per_sec": 100000.0, "peak_memory_mb": 50.0, "avg_cpu_percent": 90.0},
            "process": {"total_records": 10000, "duration_seconds": 0.08, "avg_ops_per_sec": 125000.0, "peak_memory_mb": 55.0, "avg_cpu_percent": 95.0},
        },
    }
    table = print_comparison_table(results)
    assert table is not None
    assert len(table.rows) == 4


def test_ensure_binaries_already_exist():
    with patch("os.path.exists", return_value=True), patch("subprocess.run") as mock_run:
        ensure_binaries(["rust", "go"], rebuild=False)
        mock_run.assert_not_called()


def test_ensure_binaries_rebuild():
    with patch("subprocess.run") as mock_run, patch("shutil.copy2") as mock_copy, patch("os.makedirs"):
        ensure_binaries(["rust", "go"], rebuild=True)
        assert mock_run.call_count >= 2


def test_run_engine_flow():
    args = parse_args(["--engines", "rust", "--total", "1000", "--workers", "2", "--max-cpus", "2", "--seed-batch", "500", "--process-batch", "250"])
    with patch("subprocess.run") as mock_run, \
         patch("benchmark_runner.verify_seed") as mock_vseed, \
         patch("benchmark_runner.verify_process") as mock_vproc, \
         patch("benchmark_runner.fetch_run_metrics") as mock_fetch:

        mock_vseed.return_value = 1000
        mock_vproc.return_value = (1000, 0)
        mock_fetch.return_value = {
            "seed": {"avg_ops_per_sec": 50000.0},
            "process": {"avg_ops_per_sec": 70000.0},
        }

        res = run_engine("rust", args, None)
        assert mock_run.call_count == 2
        mock_vseed.assert_called_once()
        mock_vproc.assert_called_once()
        mock_fetch.assert_called_once_with(None, "rust")
        assert res == mock_fetch.return_value
