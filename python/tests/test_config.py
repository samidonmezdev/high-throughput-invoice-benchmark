import os
import pytest
from src.config import get_db_config, DatabaseConfig

def test_get_db_config_defaults(monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "127.0.0.1")
    monkeypatch.setenv("POSTGRES_PORT", "5432")
    monkeypatch.setenv("POSTGRES_DB", "test_invoicedb")
    monkeypatch.setenv("POSTGRES_USER", "tester")
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret")
    
    cfg = get_db_config()
    assert isinstance(cfg, DatabaseConfig)
    assert cfg.host == "127.0.0.1"
    assert cfg.port == 5432
    assert cfg.dbname == "test_invoicedb"
    assert cfg.user == "tester"
    assert "tester:secret@127.0.0.1:5432/test_invoicedb" in cfg.conn_str

def test_get_db_config_custom_env(monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "db.example.com")
    monkeypatch.setenv("POSTGRES_PORT", "5433")
    monkeypatch.setenv("POSTGRES_DB", "customdb")
    monkeypatch.setenv("POSTGRES_USER", "admin")
    monkeypatch.setenv("POSTGRES_PASSWORD", "pass123")
    monkeypatch.setenv("DEFAULT_WORKERS", "12")
    monkeypatch.setenv("DEFAULT_BATCH_SIZE", "50000")
    monkeypatch.setenv("DEFAULT_PARTITIONS", "32")

    cfg = get_db_config()
    assert cfg.host == "db.example.com"
    assert cfg.port == 5433
    assert cfg.dbname == "customdb"
    assert cfg.user == "admin"
    assert cfg.password == "pass123"
    assert cfg.default_workers == 12
    assert cfg.default_batch_size == 50000
    assert cfg.default_partitions == 32
    assert cfg.conn_str == "postgresql://admin:pass123@db.example.com:5433/customdb"

def test_database_config_immutability():
    cfg = DatabaseConfig(
        host="localhost",
        port=5432,
        dbname="db",
        user="u",
        password="p",
        default_workers=4,
        default_batch_size=1000,
        default_partitions=8,
    )
    with pytest.raises(Exception):
        cfg.host = "other"

def test_get_db_config_fallback_defaults(monkeypatch):
    for key in [
        "POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB",
        "POSTGRES_USER", "POSTGRES_PASSWORD", "DEFAULT_WORKERS",
        "DEFAULT_BATCH_SIZE", "DEFAULT_PARTITIONS"
    ]:
        monkeypatch.delenv(key, raising=False)

    cfg = get_db_config()
    assert cfg.host == "localhost"
    assert cfg.port == 5432
    assert cfg.dbname == "invoicedb"
    assert cfg.user == "postgres"
    assert cfg.password == "postgres"
    assert cfg.default_workers == (os.cpu_count() or 4)
    assert cfg.default_batch_size == 25000
    assert cfg.default_partitions == 16
    assert cfg.conn_str == "postgresql://postgres:postgres@localhost:5432/invoicedb"

