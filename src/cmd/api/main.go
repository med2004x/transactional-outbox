package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/med2004x/transactional-outbox/src/app"
	"github.com/med2004x/transactional-outbox/src/httpapi"
	"github.com/rs/zerolog"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		if err := runHealthcheck(); err != nil {
			fmt.Fprintf(os.Stderr, "healthcheck failed: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "service terminated: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := app.LoadConfig()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	zerolog.TimeFieldFormat = time.RFC3339Nano
	logger := zerolog.New(os.Stdout).With().Timestamp().Str("service", "transactional-outbox").Logger().Level(cfg.LogLevel)

	repository, err := app.OpenRepository(cfg.DatabasePath, cfg.MigrationsPath)
	if err != nil {
		return fmt.Errorf("open repository: %w", err)
	}
	defer repository.Close()

	service := app.NewService(
		repository,
		app.PolicyRelay{},
		logger,
		cfg.DispatchInterval,
		cfg.DispatchBatchSize,
		cfg.MaxDispatchAttempts,
		cfg.RetryBackoff,
	)

	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.AppPort),
		Handler:           httpapi.NewHandler(logger, cfg.APIKey, service),
		ReadHeaderTimeout: 5 * time.Second,
	}

	runContext, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	service.RunDispatcher(runContext)

	serverErrors := make(chan error, 1)
	go func() {
		logger.Info().Int("port", cfg.AppPort).Str("database_path", cfg.DatabasePath).Msg("server_starting")
		serverErrors <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErrors:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("listen and serve: %w", err)
		}
	case <-runContext.Done():
		logger.Info().Msg("shutdown_signal_received")
	}

	shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownContext); err != nil {
		return fmt.Errorf("shutdown http server: %w", err)
	}

	service.Wait()
	return nil
}

func runHealthcheck() error {
	cfg, err := app.LoadConfig()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	client := &http.Client{Timeout: 3 * time.Second}
	response, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/healthz", cfg.AppPort))
	if err != nil {
		return fmt.Errorf("request health endpoint: %w", err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected health status %d", response.StatusCode)
	}

	return nil
}

func init() {
	if os.Getenv("MIGRATIONS_PATH") == "" {
		_ = os.Setenv("MIGRATIONS_PATH", filepath.Join(".", "src", "migrations"))
	}
}
