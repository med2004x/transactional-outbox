package app

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
)

type Relay interface {
	Publish(ctx context.Context, event OutboxEvent) error
}

type PolicyRelay struct{}

func (r PolicyRelay) Publish(_ context.Context, event OutboxEvent) error {
	var payload dispatchPayload
	if err := json.Unmarshal([]byte(event.Payload), &payload); err != nil {
		return fmt.Errorf("unmarshal dispatch payload: %w", err)
	}

	if payload.SimulateDispatchFailures >= event.Attempts {
		return fmt.Errorf("simulated relay failure on attempt %d", event.Attempts)
	}

	return nil
}

type Service struct {
	repository           *Repository
	relay                Relay
	logger               zerolog.Logger
	dispatchInterval     time.Duration
	dispatchBatchSize    int
	maxDispatchAttempts  int
	retryBackoff         time.Duration
	dispatcherWaitGroup  sync.WaitGroup
	dispatcherCancelOnce sync.Once
}

func NewService(
	repository *Repository,
	relay Relay,
	logger zerolog.Logger,
	dispatchInterval time.Duration,
	dispatchBatchSize int,
	maxDispatchAttempts int,
	retryBackoff time.Duration,
) *Service {
	return &Service{
		repository:          repository,
		relay:               relay,
		logger:              logger,
		dispatchInterval:    dispatchInterval,
		dispatchBatchSize:   dispatchBatchSize,
		maxDispatchAttempts: maxDispatchAttempts,
		retryBackoff:        retryBackoff,
	}
}

func (s *Service) CreateOrder(ctx context.Context, command CreateOrderCommand) (CreateOrderResult, error) {
	if command.TenantID == "" || command.CustomerID == "" || command.AmountCents <= 0 || command.Currency == "" {
		return CreateOrderResult{}, fmt.Errorf("tenant_id, customer_id, amount_cents, and currency are required")
	}

	result, err := s.repository.CreateOrderWithOutbox(ctx, command)
	if err != nil {
		return CreateOrderResult{}, fmt.Errorf("create order with outbox: %w", err)
	}

	return result, nil
}

func (s *Service) GetOrder(ctx context.Context, orderID string) (Order, error) {
	order, err := s.repository.GetOrder(ctx, orderID)
	if err != nil {
		return Order{}, fmt.Errorf("get order: %w", err)
	}
	return order, nil
}

func (s *Service) ListOutboxEvents(ctx context.Context, status string, limit int) ([]OutboxEvent, error) {
	events, err := s.repository.ListOutboxEvents(ctx, status, limit)
	if err != nil {
		return nil, fmt.Errorf("list outbox events: %w", err)
	}
	return events, nil
}

func (s *Service) ListDeliveries(ctx context.Context, limit int) ([]DeliveryRecord, error) {
	records, err := s.repository.ListDeliveries(ctx, limit)
	if err != nil {
		return nil, fmt.Errorf("list delivery records: %w", err)
	}
	return records, nil
}

func (s *Service) DispatchBatch(ctx context.Context, maxItems int) (DispatchSummary, error) {
	if maxItems < 1 {
		maxItems = s.dispatchBatchSize
	}

	summary := DispatchSummary{}
	for index := 0; index < maxItems; index++ {
		event, err := s.repository.ClaimDueEvent(ctx, time.Now().UTC())
		if err != nil {
			if err == ErrNotFound {
				break
			}
			return summary, fmt.Errorf("claim due outbox event: %w", err)
		}

		summary.Processed++
		publishErr := s.relay.Publish(ctx, *event)
		if publishErr == nil {
			if err := s.repository.MarkPublished(ctx, *event, time.Now().UTC()); err != nil {
				return summary, fmt.Errorf("mark event published: %w", err)
			}
			summary.Published++
			continue
		}

		nextAttemptAt := time.Now().UTC().Add(s.retryBackoff * time.Duration(1<<(event.Attempts-1)))
		finalStatus := "pending"
		if event.Attempts >= s.maxDispatchAttempts {
			finalStatus = "dead"
			summary.Dead++
		} else {
			summary.Retried++
		}

		if err := s.repository.MarkDispatchFailure(ctx, *event, publishErr, nextAttemptAt, finalStatus); err != nil {
			return summary, fmt.Errorf("mark dispatch failure: %w", err)
		}

		s.logger.Warn().
			Err(publishErr).
			Str("event_id", event.ID).
			Str("status", finalStatus).
			Int("attempts", event.Attempts).
			Msg("outbox_dispatch_failed")
	}

	return summary, nil
}

func (s *Service) RunDispatcher(ctx context.Context) {
	s.dispatcherWaitGroup.Add(1)
	go func() {
		defer s.dispatcherWaitGroup.Done()

		ticker := time.NewTicker(s.dispatchInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				summary, err := s.DispatchBatch(context.Background(), s.dispatchBatchSize)
				if err != nil {
					s.logger.Error().Err(err).Msg("dispatch_batch_failed")
					continue
				}
				if summary.Processed > 0 {
					s.logger.Info().
						Int("processed", summary.Processed).
						Int("published", summary.Published).
						Int("retried", summary.Retried).
						Int("dead", summary.Dead).
						Msg("dispatch_batch_completed")
				}
			}
		}
	}()
}

func (s *Service) Wait() {
	s.dispatcherWaitGroup.Wait()
}

func newID() string {
	return uuid.NewString()
}
