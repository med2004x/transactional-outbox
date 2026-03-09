package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed"
)

var ErrNotFound = errors.New("record not found")

type Repository struct {
	db *sql.DB
}

func OpenRepository(databasePath string, migrationsPath string) (*Repository, error) {
	if err := os.MkdirAll(filepath.Dir(databasePath), 0o755); err != nil {
		return nil, fmt.Errorf("create database directory: %w", err)
	}

	db, err := sql.Open("sqlite3", "file:"+databasePath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite database: %w", err)
	}

	db.SetMaxOpenConns(1)
	if _, err := db.Exec("PRAGMA journal_mode=WAL;"); err != nil {
		return nil, fmt.Errorf("set journal mode: %w", err)
	}
	if _, err := db.Exec("PRAGMA busy_timeout=5000;"); err != nil {
		return nil, fmt.Errorf("set busy timeout: %w", err)
	}

	repository := &Repository{db: db}
	if err := repository.applyMigrations(migrationsPath); err != nil {
		return nil, fmt.Errorf("apply migrations: %w", err)
	}

	return repository, nil
}

func (r *Repository) Close() error {
	if err := r.db.Close(); err != nil {
		return fmt.Errorf("close database: %w", err)
	}
	return nil
}

func (r *Repository) CreateOrderWithOutbox(ctx context.Context, command CreateOrderCommand) (CreateOrderResult, error) {
	now := time.Now().UTC()
	orderID := newID()
	eventID := newID()
	payloadBytes, err := json.Marshal(dispatchPayload{
		OrderID:                  orderID,
		TenantID:                 command.TenantID,
		CustomerID:               command.CustomerID,
		AmountCents:              command.AmountCents,
		Currency:                 command.Currency,
		SimulateDispatchFailures: command.SimulateDispatchFailures,
	})
	if err != nil {
		return CreateOrderResult{}, fmt.Errorf("marshal outbox payload: %w", err)
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return CreateOrderResult{}, fmt.Errorf("begin create order transaction: %w", err)
	}
	defer tx.Rollback()

	order := Order{
		ID:          orderID,
		TenantID:    command.TenantID,
		CustomerID:  command.CustomerID,
		AmountCents: command.AmountCents,
		Currency:    strings.ToUpper(command.Currency),
		Status:      "accepted",
		CreatedAt:   now,
	}

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO orders (id, tenant_id, customer_id, amount_cents, currency, status, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		order.ID,
		order.TenantID,
		order.CustomerID,
		order.AmountCents,
		order.Currency,
		order.Status,
		order.CreatedAt.Format(time.RFC3339Nano),
	); err != nil {
		return CreateOrderResult{}, fmt.Errorf("insert order: %w", err)
	}

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO outbox_events (
			id, aggregate_id, aggregate_type, event_type, payload, status, attempts, available_at, created_at
		) VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?)`,
		eventID,
		order.ID,
		"order",
		"order.created",
		string(payloadBytes),
		now.Format(time.RFC3339Nano),
		now.Format(time.RFC3339Nano),
	); err != nil {
		return CreateOrderResult{}, fmt.Errorf("insert outbox event: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return CreateOrderResult{}, fmt.Errorf("commit create order transaction: %w", err)
	}

	return CreateOrderResult{
		Order:         order,
		OutboxEventID: eventID,
	}, nil
}

func (r *Repository) GetOrder(ctx context.Context, orderID string) (Order, error) {
	row := r.db.QueryRowContext(
		ctx,
		`SELECT id, tenant_id, customer_id, amount_cents, currency, status, created_at
		 FROM orders WHERE id = ?`,
		orderID,
	)

	var order Order
	var createdAt string
	if err := row.Scan(
		&order.ID,
		&order.TenantID,
		&order.CustomerID,
		&order.AmountCents,
		&order.Currency,
		&order.Status,
		&createdAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Order{}, ErrNotFound
		}
		return Order{}, fmt.Errorf("scan order: %w", err)
	}

	parsedCreatedAt, err := time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return Order{}, fmt.Errorf("parse order created_at: %w", err)
	}
	order.CreatedAt = parsedCreatedAt
	return order, nil
}

func (r *Repository) ListOutboxEvents(ctx context.Context, status string, limit int) ([]OutboxEvent, error) {
	if limit < 1 {
		limit = 20
	}

	query := `SELECT id, aggregate_id, event_type, payload, status, attempts, available_at, last_error, dispatched_at, created_at
		FROM outbox_events`
	args := []any{}
	if strings.TrimSpace(status) != "" {
		query += ` WHERE status = ?`
		args = append(args, status)
	}
	query += ` ORDER BY created_at LIMIT ?`
	args = append(args, limit)

	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query outbox events: %w", err)
	}
	defer rows.Close()

	var events []OutboxEvent
	for rows.Next() {
		event, scanErr := scanOutboxEvent(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan outbox event: %w", scanErr)
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox rows: %w", err)
	}

	return events, nil
}

func (r *Repository) ListDeliveries(ctx context.Context, limit int) ([]DeliveryRecord, error) {
	if limit < 1 {
		limit = 20
	}

	rows, err := r.db.QueryContext(
		ctx,
		`SELECT id, outbox_event_id, event_type, payload, delivered_at
		 FROM delivery_log ORDER BY delivered_at DESC LIMIT ?`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("query delivery log: %w", err)
	}
	defer rows.Close()

	var records []DeliveryRecord
	for rows.Next() {
		var record DeliveryRecord
		var deliveredAt string
		if err := rows.Scan(
			&record.ID,
			&record.OutboxEventID,
			&record.EventType,
			&record.Payload,
			&deliveredAt,
		); err != nil {
			return nil, fmt.Errorf("scan delivery record: %w", err)
		}

		parsedDeliveredAt, err := time.Parse(time.RFC3339Nano, deliveredAt)
		if err != nil {
			return nil, fmt.Errorf("parse delivered_at: %w", err)
		}
		record.DeliveredAt = parsedDeliveredAt
		records = append(records, record)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate delivery rows: %w", err)
	}

	return records, nil
}

func (r *Repository) ClaimDueEvent(ctx context.Context, asOf time.Time) (*OutboxEvent, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin claim transaction: %w", err)
	}
	defer tx.Rollback()

	row := tx.QueryRowContext(
		ctx,
		`SELECT id, aggregate_id, event_type, payload, status, attempts, available_at, last_error, dispatched_at, created_at
		 FROM outbox_events
		 WHERE status = 'pending' AND available_at <= ?
		 ORDER BY created_at
		 LIMIT 1`,
		asOf.Format(time.RFC3339Nano),
	)

	event, err := scanOutboxEvent(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("scan due outbox event: %w", err)
	}

	result, err := tx.ExecContext(
		ctx,
		`UPDATE outbox_events
		 SET status = 'dispatching', attempts = attempts + 1
		 WHERE id = ? AND status = 'pending'`,
		event.ID,
	)
	if err != nil {
		return nil, fmt.Errorf("mark event dispatching: %w", err)
	}

	affectedRows, err := result.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("read affected rows: %w", err)
	}
	if affectedRows == 0 {
		return nil, ErrNotFound
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim transaction: %w", err)
	}

	event.Attempts++
	event.Status = "dispatching"
	return &event, nil
}

func (r *Repository) MarkPublished(ctx context.Context, event OutboxEvent, deliveredAt time.Time) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin publish transaction: %w", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO delivery_log (id, outbox_event_id, event_type, payload, delivered_at)
		 VALUES (?, ?, ?, ?, ?)`,
		newID(),
		event.ID,
		event.EventType,
		event.Payload,
		deliveredAt.Format(time.RFC3339Nano),
	); err != nil {
		return fmt.Errorf("insert delivery log: %w", err)
	}

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE outbox_events
		 SET status = 'published', dispatched_at = ?, last_error = NULL
		 WHERE id = ?`,
		deliveredAt.Format(time.RFC3339Nano),
		event.ID,
	); err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit publish transaction: %w", err)
	}

	return nil
}

func (r *Repository) MarkDispatchFailure(ctx context.Context, event OutboxEvent, dispatchErr error, nextAttemptAt time.Time, finalStatus string) error {
	if _, err := r.db.ExecContext(
		ctx,
		`UPDATE outbox_events
		 SET status = ?, available_at = ?, last_error = ?, dispatched_at = NULL
		 WHERE id = ?`,
		finalStatus,
		nextAttemptAt.Format(time.RFC3339Nano),
		dispatchErr.Error(),
		event.ID,
	); err != nil {
		return fmt.Errorf("mark outbox failure: %w", err)
	}
	return nil
}

func (r *Repository) applyMigrations(migrationsPath string) error {
	entries, err := os.ReadDir(migrationsPath)
	if err != nil {
		return fmt.Errorf("read migrations directory: %w", err)
	}

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}

		payload, err := os.ReadFile(filepath.Join(migrationsPath, entry.Name()))
		if err != nil {
			return fmt.Errorf("read migration %s: %w", entry.Name(), err)
		}

		if _, err := r.db.Exec(string(payload)); err != nil {
			return fmt.Errorf("execute migration %s: %w", entry.Name(), err)
		}
	}

	return nil
}

type scanner interface {
	Scan(dest ...any) error
}

func scanOutboxEvent(source scanner) (OutboxEvent, error) {
	var event OutboxEvent
	var availableAt string
	var dispatchedAt sql.NullString
	var lastError sql.NullString
	var createdAt string
	if err := source.Scan(
		&event.ID,
		&event.AggregateID,
		&event.EventType,
		&event.Payload,
		&event.Status,
		&event.Attempts,
		&availableAt,
		&lastError,
		&dispatchedAt,
		&createdAt,
	); err != nil {
		return OutboxEvent{}, err
	}

	parsedAvailableAt, err := time.Parse(time.RFC3339Nano, availableAt)
	if err != nil {
		return OutboxEvent{}, fmt.Errorf("parse available_at: %w", err)
	}
	event.AvailableAt = parsedAvailableAt

	parsedCreatedAt, err := time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return OutboxEvent{}, fmt.Errorf("parse created_at: %w", err)
	}
	event.CreatedAt = parsedCreatedAt

	if lastError.Valid {
		value := lastError.String
		event.LastError = &value
	}
	if dispatchedAt.Valid {
		parsedDispatchedAt, err := time.Parse(time.RFC3339Nano, dispatchedAt.String)
		if err != nil {
			return OutboxEvent{}, fmt.Errorf("parse dispatched_at: %w", err)
		}
		event.DispatchedAt = &parsedDispatchedAt
	}

	return event, nil
}
