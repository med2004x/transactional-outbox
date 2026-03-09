package app

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
)

type Config struct {
	AppPort             int
	LogLevel            zerolog.Level
	APIKey              string
	DatabasePath        string
	DispatchInterval    time.Duration
	DispatchBatchSize   int
	MaxDispatchAttempts int
	RetryBackoff        time.Duration
	MigrationsPath      string
}

func LoadConfig() (Config, error) {
	appPort, err := readInt("APP_PORT", 8093)
	if err != nil {
		return Config{}, fmt.Errorf("read APP_PORT: %w", err)
	}

	dispatchIntervalMs, err := readInt("DISPATCH_INTERVAL_MS", 500)
	if err != nil {
		return Config{}, fmt.Errorf("read DISPATCH_INTERVAL_MS: %w", err)
	}

	dispatchBatchSize, err := readInt("DISPATCH_BATCH_SIZE", 4)
	if err != nil {
		return Config{}, fmt.Errorf("read DISPATCH_BATCH_SIZE: %w", err)
	}

	maxAttempts, err := readInt("MAX_DISPATCH_ATTEMPTS", 4)
	if err != nil {
		return Config{}, fmt.Errorf("read MAX_DISPATCH_ATTEMPTS: %w", err)
	}

	retryBackoffMs, err := readInt("RETRY_BACKOFF_MS", 500)
	if err != nil {
		return Config{}, fmt.Errorf("read RETRY_BACKOFF_MS: %w", err)
	}

	logLevel, err := zerolog.ParseLevel(readString("LOG_LEVEL", "info"))
	if err != nil {
		return Config{}, fmt.Errorf("parse LOG_LEVEL: %w", err)
	}

	return Config{
		AppPort:             appPort,
		LogLevel:            logLevel,
		APIKey:              readString("API_KEY", "local-outbox-key"),
		DatabasePath:        readString("DATABASE_PATH", "./data/outbox.sqlite"),
		DispatchInterval:    time.Duration(dispatchIntervalMs) * time.Millisecond,
		DispatchBatchSize:   dispatchBatchSize,
		MaxDispatchAttempts: maxAttempts,
		RetryBackoff:        time.Duration(retryBackoffMs) * time.Millisecond,
		MigrationsPath:      readString("MIGRATIONS_PATH", "./src/migrations"),
	}, nil
}

func readString(key string, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func readInt(key string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("parse integer %s: %w", key, err)
	}
	return parsed, nil
}
