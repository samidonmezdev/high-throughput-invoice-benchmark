package config

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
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

func loadDotEnv() {
	candidates := []string{".env", "../.env", "../../.env"}
	for _, path := range candidates {
		if data, err := os.ReadFile(path); err == nil {
			for _, line := range strings.Split(string(data), "\n") {
				line = strings.TrimSpace(line)
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				parts := strings.SplitN(line, "=", 2)
				if len(parts) == 2 {
					k := strings.TrimSpace(parts[0])
					v := strings.TrimSpace(parts[1])
					if _, exists := os.LookupEnv(k); !exists {
						os.Setenv(k, v)
					}
				}
			}
			return
		}
	}
}

func GetDBConfig() DatabaseConfig {
	loadDotEnv()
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
