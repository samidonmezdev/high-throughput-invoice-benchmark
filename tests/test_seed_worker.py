from unittest.mock import MagicMock
from src.seed import seed_worker

def test_seed_worker_execution():
    progress_queue = MagicMock()
    # Mock psycopg connect
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.cursor.return_value = mock_cur
    mock_copy = MagicMock()
    mock_cur.copy.return_value.__enter__.return_value = mock_copy

    seed_worker(
        worker_id=0,
        target_count=100,
        batch_size=50,
        db_conn_str="postgresql://user:pass@localhost:5432/db",
        progress_queue=progress_queue,
        connect_fn=lambda _: mock_conn
    )

    # Expected 2 batches of 50 + sentinel None
    # Calls: put(50), put(50), put(None)
    assert progress_queue.put.call_count == 3
    assert progress_queue.put.call_args_list[0][0][0] == 50
    assert progress_queue.put.call_args_list[1][0][0] == 50
    assert progress_queue.put.call_args_list[2][0][0] is None
    assert mock_conn.commit.call_count == 2
    assert mock_conn.close.called

def test_seed_worker_zero_target():
    progress_queue = MagicMock()
    mock_conn = MagicMock()

    seed_worker(
        worker_id=1,
        target_count=0,
        batch_size=50,
        db_conn_str="postgresql://user:pass@localhost:5432/db",
        progress_queue=progress_queue,
        connect_fn=lambda _: mock_conn
    )

    assert progress_queue.put.call_count == 1
    assert progress_queue.put.call_args[0][0] is None
    assert mock_conn.close.called

