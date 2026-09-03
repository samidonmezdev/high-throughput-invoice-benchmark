package config

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
)

type DatabaseConfig struct {
	Host             string
	Port             int
	DBName           string
	User             string
	Password         string
	DefaultWorkers   int
	DefaultBatchSize int
	DefaultPartitions int
}

func (c DatabaseConfig) ConnString() string {
	return fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable",
		c.User, c.Password, c.Host, c.Port, c.DBName)
}

func getEnv(key, defaultVal string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	if valStr, ok := os.LookupEnv(key); ok && valStr != "" {
		if val, err := strconv.Atoi(valStr); err == nil {
			return val
		}
	}
	return defaultVal
}

func GetDBConfig() DatabaseConfig {
	workers := getEnvInt("DEFAULT_WORKERS", runtime.NumCPU())
	if workers < 1 {
		workers = 4
	}

	return DatabaseConfig{
		Host:             getEnv("POSTGRES_HOST", "localhost"),
		Port:             getEnvInt("POSTGRES_PORT", 5432),
		DBName:           getEnv("POSTGRES_DB", "invoicedb"),
		User:             getEnv("POSTGRES_USER", "postgres"),
		Password:         getEnv("POSTGRES_PASSWORD", "postgres"),
		DefaultWorkers:   workers,
		DefaultBatchSize: getEnvInt("DEFAULT_BATCH_SIZE", 25000),
		DefaultPartitions: getEnvInt("DEFAULT_PARTITIONS", 16),
	}
}
