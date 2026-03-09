package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/med2004x/transactional-outbox/src/app"
	"github.com/med2004x/transactional-outbox/src/httpapi"
	"github.com/rs/zerolog"
)

const testAPIKey = "test-outbox-key"

func TestCreateOrderWritesOutboxRowAtomically(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()

	response := postJSON(t, server.URL+"/orders", map[string]any{
		"tenant_id":    "tenant-acme",
		"customer_id":  "cust-42",
		"amount_cents": 12500,
		"currency":     "USD",
	})

	if response.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 from create order, got %d", response.StatusCode)
	}

	var result struct {
		Order struct {
			ID string `json:"id"`
		} `json:"order"`
	}
	decodeJSON(t, response, &result)

	orderResponse := getWithAPIKey(t, server.URL+"/orders/"+result.Order.ID)
	if orderResponse.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from get order, got %d", orderResponse.StatusCode)
	}
	orderResponse.Body.Close()

	outboxResponse := getWithAPIKey(t, server.URL+"/outbox/events?status=pending&limit=10")
	var outboxBody struct {
		Events []any `json:"events"`
	}
	decodeJSON(t, outboxResponse, &outboxBody)
	if len(outboxBody.Events) != 1 {
		t.Fatalf("expected one pending outbox row, got %d", len(outboxBody.Events))
	}
}

func TestManualDispatchPublishesDeliveryRecord(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()

	response := postJSON(t, server.URL+"/orders", map[string]any{
		"tenant_id":    "tenant-acme",
		"customer_id":  "cust-77",
		"amount_cents": 5000,
		"currency":     "USD",
	})
	if response.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 from create order, got %d", response.StatusCode)
	}
	response.Body.Close()

	dispatchResponse := postJSON(t, server.URL+"/outbox/dispatch", map[string]any{"max_items": 2})
	if dispatchResponse.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from dispatch, got %d", dispatchResponse.StatusCode)
	}
	dispatchResponse.Body.Close()

	deliveriesResponse := getWithAPIKey(t, server.URL+"/deliveries?limit=10")
	var deliveriesBody struct {
		Deliveries []any `json:"deliveries"`
	}
	decodeJSON(t, deliveriesResponse, &deliveriesBody)
	if len(deliveriesBody.Deliveries) != 1 {
		t.Fatalf("expected one delivery record, got %d", len(deliveriesBody.Deliveries))
	}
}

func TestFailedDispatchEventuallyMovesEventToDead(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()

	response := postJSON(t, server.URL+"/orders", map[string]any{
		"tenant_id":                  "tenant-acme",
		"customer_id":                "cust-dead",
		"amount_cents":               9100,
		"currency":                   "USD",
		"simulate_dispatch_failures": 5,
	})
	if response.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 from create order, got %d", response.StatusCode)
	}
	response.Body.Close()

	for range 3 {
		dispatchResponse := postJSON(t, server.URL+"/outbox/dispatch", map[string]any{"max_items": 1})
		if dispatchResponse.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 from dispatch, got %d", dispatchResponse.StatusCode)
		}
		dispatchResponse.Body.Close()
		time.Sleep(600 * time.Millisecond)
	}

	deadResponse := getWithAPIKey(t, server.URL+"/outbox/events?status=dead&limit=10")
	var deadBody struct {
		Events []any `json:"events"`
	}
	decodeJSON(t, deadResponse, &deadBody)
	if len(deadBody.Events) != 1 {
		t.Fatalf("expected one dead outbox row, got %d", len(deadBody.Events))
	}
}

func TestListEndpointsReturnEmptyArraysWhenNoRecordsExist(t *testing.T) {
	server, cleanup := newTestServer(t)
	defer cleanup()

	outboxResponse := getWithAPIKey(t, server.URL+"/outbox/events?status=pending&limit=10")
	var outboxBody struct {
		Events []any `json:"events"`
	}
	decodeJSON(t, outboxResponse, &outboxBody)
	if outboxBody.Events == nil {
		t.Fatal("expected empty outbox events array, got null")
	}
	if len(outboxBody.Events) != 0 {
		t.Fatalf("expected zero outbox events, got %d", len(outboxBody.Events))
	}

	deliveriesResponse := getWithAPIKey(t, server.URL+"/deliveries?limit=10")
	var deliveriesBody struct {
		Deliveries []any `json:"deliveries"`
	}
	decodeJSON(t, deliveriesResponse, &deliveriesBody)
	if deliveriesBody.Deliveries == nil {
		t.Fatal("expected empty deliveries array, got null")
	}
	if len(deliveriesBody.Deliveries) != 0 {
		t.Fatalf("expected zero delivery records, got %d", len(deliveriesBody.Deliveries))
	}
}

func newTestServer(t *testing.T) (*httptest.Server, func()) {
	t.Helper()

	root := t.TempDir()
	databasePath := filepath.Join(root, "test-outbox.sqlite")
	migrationsPath := filepath.Join("..", "src", "migrations")
	repository, err := app.OpenRepository(databasePath, migrationsPath)
	if err != nil {
		t.Fatalf("open repository: %v", err)
	}

	logger := zerolog.New(os.Stdout).Level(zerolog.Disabled)
	service := app.NewService(
		repository,
		app.PolicyRelay{},
		logger,
		250*time.Millisecond,
		2,
		3,
		500*time.Millisecond,
	)

	ctx, cancel := context.WithCancel(context.Background())
	service.RunDispatcher(ctx)
	server := httptest.NewServer(httpapi.NewHandler(logger, testAPIKey, service))

	cleanup := func() {
		cancel()
		server.Close()
		service.Wait()
		if err := repository.Close(); err != nil {
			t.Fatalf("close repository: %v", err)
		}
	}

	return server, cleanup
}

func postJSON(t *testing.T, url string, payload any) *http.Response {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	request, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-API-Key", testAPIKey)

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("post json: %v", err)
	}
	return response
}

func getWithAPIKey(t *testing.T, url string) *http.Response {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("build get request: %v", err)
	}
	request.Header.Set("X-API-Key", testAPIKey)

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("get with api key: %v", err)
	}
	return response
}

func decodeJSON(t *testing.T, response *http.Response, destination any) {
	t.Helper()
	defer response.Body.Close()

	if err := json.NewDecoder(response.Body).Decode(destination); err != nil {
		t.Fatalf("decode json: %v", err)
	}
}
