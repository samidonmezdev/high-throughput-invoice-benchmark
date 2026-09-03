from unittest.mock import MagicMock, patch
import pytest

from src.config import DatabaseConfig
from src.db import (
    create_secondary_indexes,
    generate_partition_ddl,
    get_connection,
    get_partition_names,
    init_schema,
)


@pytest.fixture
def mock_db_config():
    return DatabaseConfig(
        host="127.0.0.1",
        port=5432,
        dbname="test_invoicedb",
        user="test_user",
        password="test_password",
        default_workers=4,
        default_batch_size=1000,
        default_partitions=8,
    )


def test_generate_partition_ddl_custom():
    ddls = generate_partition_ddl(partitions=4)
    assert len(ddls) == 4
    assert "invoices_p0" in ddls[0]
    assert "FOR VALUES WITH (MODULUS 4, REMAINDER 0)" in ddls[0]
    assert "invoices_p3" in ddls[3]
    assert "FOR VALUES WITH (MODULUS 4, REMAINDER 3)" in ddls[3]


def test_generate_partition_ddl_default():
    ddls = generate_partition_ddl()
    assert len(ddls) == 16
    assert "invoices_p0" in ddls[0]
    assert "FOR VALUES WITH (MODULUS 16, REMAINDER 0)" in ddls[0]
    assert "invoices_p15" in ddls[15]
    assert "FOR VALUES WITH (MODULUS 16, REMAINDER 15)" in ddls[15]


@patch("src.db.psycopg.connect")
def test_get_connection_with_config(mock_connect, mock_db_config):
    mock_conn = MagicMock()
    mock_connect.return_value = mock_conn

    conn = get_connection(mock_db_config)

    mock_connect.assert_called_once_with(mock_db_config.conn_str, autocommit=False)
    assert conn == mock_conn


@patch("src.db.get_db_config")
@patch("src.db.psycopg.connect")
def test_get_connection_default_config(mock_connect, mock_get_db_config, mock_db_config):
    mock_get_db_config.return_value = mock_db_config
    mock_conn = MagicMock()
    mock_connect.return_value = mock_conn

    conn = get_connection()

    mock_get_db_config.assert_called_once()
    mock_connect.assert_called_once_with(mock_db_config.conn_str, autocommit=False)
    assert conn == mock_conn


@patch("src.db.get_connection")
def test_init_schema_drop_existing(mock_get_conn, mock_db_config):
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_get_conn.return_value.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    partitions = init_schema(mock_db_config, partitions=4, drop_existing=True)

    assert partitions == ["invoices_p0", "invoices_p1", "invoices_p2", "invoices_p3"]
    # Verify DROP TABLE executed first
    executed_calls = [c[0][0] for c in mock_cur.execute.call_args_list]
    assert "DROP TABLE IF EXISTS invoices CASCADE;" in executed_calls[0]
    # Verify schema.sql was executed (CREATE TABLE IF NOT EXISTS invoices)
    assert any("CREATE TABLE IF NOT EXISTS invoices" in sql for sql in executed_calls)
    # Verify all 4 partition DDLs executed
    for i in range(4):
        assert any(f"invoices_p{i}" in sql for sql in executed_calls)
    mock_conn.commit.assert_called_once()


@patch("src.db.get_connection")
def test_init_schema_no_drop(mock_get_conn, mock_db_config):
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_get_conn.return_value.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    partitions = init_schema(mock_db_config, partitions=2, drop_existing=False)

    assert partitions == ["invoices_p0", "invoices_p1"]
    executed_calls = [c[0][0] for c in mock_cur.execute.call_args_list]
    assert not any("DROP TABLE" in sql for sql in executed_calls)
    assert any("CREATE TABLE IF NOT EXISTS invoices" in sql for sql in executed_calls)
    assert any("invoices_p0" in sql for sql in executed_calls)
    assert any("invoices_p1" in sql for sql in executed_calls)
    mock_conn.commit.assert_called_once()


@patch("src.db.get_db_config")
@patch("src.db.get_connection")
def test_init_schema_default_config(mock_get_conn, mock_get_db_config, mock_db_config):
    mock_get_db_config.return_value = mock_db_config
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_get_conn.return_value.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    partitions = init_schema()
    mock_get_db_config.assert_called_once()
    assert len(partitions) == 16


@patch("src.db.get_connection")
def test_create_secondary_indexes(mock_get_conn, mock_db_config):
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_get_conn.return_value.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    create_secondary_indexes(mock_db_config)

    executed_calls = [c[0][0] for c in mock_cur.execute.call_args_list]
    assert len(executed_calls) == 3
    assert any("idx_invoices_customer_id" in sql for sql in executed_calls)
    assert any("idx_invoices_status" in sql for sql in executed_calls)
    assert any("idx_invoices_created_at" in sql for sql in executed_calls)
    mock_conn.commit.assert_called_once()


@patch("src.db.get_db_config")
@patch("src.db.get_connection")
def test_create_secondary_indexes_default_config(mock_get_conn, mock_get_db_config, mock_db_config):
    mock_get_db_config.return_value = mock_db_config
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_get_conn.return_value.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    create_secondary_indexes()
    mock_get_db_config.assert_called_once()
    mock_conn.commit.assert_called_once()


@patch("src.db.get_connection")
def test_get_partition_names(mock_get_conn, mock_db_config):
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_get_conn.return_value.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_cur.fetchall.return_value = [("invoices_p0",), ("invoices_p1",), ("invoices_p2",)]

    partition_names = get_partition_names(mock_db_config)

    assert partition_names == ["invoices_p0", "invoices_p1", "invoices_p2"]
    mock_cur.execute.assert_called_once()
    query_executed = mock_cur.execute.call_args[0][0]
    assert "pg_inherits" in query_executed
    assert "invoices" in query_executed


@patch("src.db.get_db_config")
@patch("src.db.get_connection")
def test_get_partition_names_default_config(mock_get_conn, mock_get_db_config, mock_db_config):
    mock_get_db_config.return_value = mock_db_config
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_get_conn.return_value.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    mock_cur.fetchall.return_value = [("invoices_p0",)]

    partition_names = get_partition_names()

    mock_get_db_config.assert_called_once()
    assert partition_names == ["invoices_p0"]
