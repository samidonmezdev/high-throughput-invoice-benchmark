package config

import (
	"os"
	"testing"
)

func TestGetDBConfig(t *testing.T) {
	os.Setenv("POSTGRES_HOST", "db.internal")
	os.Setenv("POSTGRES_PORT", "5433")
	os.Setenv("POSTGRES_DB", "testdb")
	os.Setenv("POSTGRES_USER", "admin")
	os.Setenv("POSTGRES_PASSWORD", "secret")
	os.Setenv("DEFAULT_WORKERS", "16")
	os.Setenv("DEFAULT_BATCH_SIZE", "50000")
	os.Setenv("DEFAULT_PARTITIONS", "32")
	defer func() {
		os.Unsetenv("POSTGRES_HOST")
		os.Unsetenv("POSTGRES_PORT")
		os.Unsetenv("POSTGRES_DB")
		os.Unsetenv("POSTGRES_USER")
		os.Unsetenv("POSTGRES_PASSWORD")
		os.Unsetenv("DEFAULT_WORKERS")
		os.Unsetenv("DEFAULT_BATCH_SIZE")
		os.Unsetenv("DEFAULT_PARTITIONS")
	}()

	cfg := GetDBConfig()
	if cfg.Host != "db.internal" {
		t.Errorf("expected db.internal, got %s", cfg.Host)
	}
	if cfg.Port != 5433 {
		t.Errorf("expected 5433, got %d", cfg.Port)
	}
	if cfg.DBName != "testdb" {
		t.Errorf("expected testdb, got %s", cfg.DBName)
	}
	if cfg.DefaultWorkers != 16 {
		t.Errorf("expected 16 workers, got %d", cfg.DefaultWorkers)
	}
	if cfg.DefaultBatchSize != 50000 {
		t.Errorf("expected 50000 batch size, got %d", cfg.DefaultBatchSize)
	}
	if cfg.DefaultPartitions != 32 {
		t.Errorf("expected 32 partitions, got %d", cfg.DefaultPartitions)
	}
	expectedConn := "postgres://admin:secret@db.internal:5433/testdb?sslmode=disable"
	if cfg.ConnString() != expectedConn {
		t.Errorf("expected %s, got %s", expectedConn, cfg.ConnString())
	}
}
