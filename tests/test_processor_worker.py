from unittest.mock import MagicMock
from src.processor import process_partition_batch

def test_process_partition_batch():
    mock_cur = MagicMock()
    mock_copy = MagicMock()
    mock_cur.copy.return_value.__enter__.return_value = mock_copy

    raw_rows = [
        ("uuid-1", 120.0, '[{"quantity": 1, "unit_price": 100.0, "tax_rate": 20}]'),
        ("uuid-2", 500.0, '[{"quantity": 2, "unit_price": 200.0, "tax_rate": 10}]')
    ]
    count, processed, mismatches = process_partition_batch("invoices_p0", raw_rows, mock_cur)
    assert count == 2
    assert processed == 1
    assert mismatches == 1
    assert mock_cur.copy.called
    assert mock_cur.execute.called

def test_process_partition_batch_empty():
    mock_cur = MagicMock()
    count, processed, mismatches = process_partition_batch("invoices_p0", [], mock_cur)
    assert count == 0
    assert processed == 0
    assert mismatches == 0
    assert not mock_cur.copy.called

def test_partition_worker():
    progress_queue = MagicMock()
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.cursor.return_value = mock_cur
    mock_copy = MagicMock()
    mock_cur.copy.return_value.__enter__.return_value = mock_copy

    # 1st fetch returns 1 row, 2nd fetch returns empty (end of partition)
    mock_cur.fetchall.side_effect = [
        [("uuid-1", 120.0, '[{"quantity": 1, "unit_price": 100.0, "tax_rate": 20}]')],
        []
    ]

    from src.processor import partition_worker
    partition_worker(
        partitions=["invoices_p0"],
        batch_size=10,
        db_conn_str="postgresql://user:pass@localhost:5432/db",
        progress_queue=progress_queue,
        connect_fn=lambda _: mock_conn
    )

    # Queue receives the batch progress dict and then None sentinel
    assert progress_queue.put.call_count == 2
    assert progress_queue.put.call_args_list[0][0][0] == {
        "count": 1,
        "processed": 1,
        "mismatches": 0
    }
    assert progress_queue.put.call_args_list[1][0][0] is None
    assert mock_conn.commit.call_count == 2
    assert mock_conn.close.called

