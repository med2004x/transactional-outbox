package app

import "time"

type Order struct {
	ID          string    `json:"id"`
	TenantID    string    `json:"tenant_id"`
	CustomerID  string    `json:"customer_id"`
	AmountCents int64     `json:"amount_cents"`
	Currency    string    `json:"currency"`
	Status      string    `json:"status"`
	CreatedAt   time.Time `json:"created_at"`
}

type OutboxEvent struct {
	ID           string     `json:"id"`
	AggregateID  string     `json:"aggregate_id"`
	EventType    string     `json:"event_type"`
	Payload      string     `json:"payload"`
	Status       string     `json:"status"`
	Attempts     int        `json:"attempts"`
	AvailableAt  time.Time  `json:"available_at"`
	LastError    *string    `json:"last_error,omitempty"`
	DispatchedAt *time.Time `json:"dispatched_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
}

type DeliveryRecord struct {
	ID            string    `json:"id"`
	OutboxEventID string    `json:"outbox_event_id"`
	EventType     string    `json:"event_type"`
	Payload       string    `json:"payload"`
	DeliveredAt   time.Time `json:"delivered_at"`
}

type CreateOrderCommand struct {
	TenantID                 string `json:"tenant_id"`
	CustomerID               string `json:"customer_id"`
	AmountCents              int64  `json:"amount_cents"`
	Currency                 string `json:"currency"`
	SimulateDispatchFailures int    `json:"simulate_dispatch_failures"`
}

type CreateOrderResult struct {
	Order         Order  `json:"order"`
	OutboxEventID string `json:"outbox_event_id"`
}

type DispatchSummary struct {
	Processed int `json:"processed"`
	Published int `json:"published"`
	Retried   int `json:"retried"`
	Dead      int `json:"dead"`
}

type dispatchPayload struct {
	OrderID                  string `json:"order_id"`
	TenantID                 string `json:"tenant_id"`
	CustomerID               string `json:"customer_id"`
	AmountCents              int64  `json:"amount_cents"`
	Currency                 string `json:"currency"`
	SimulateDispatchFailures int    `json:"simulate_dispatch_failures"`
}
