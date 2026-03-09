package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/med2004x/transactional-outbox/src/app"
	"github.com/rs/zerolog"
)

type Service interface {
	CreateOrder(ctx context.Context, command app.CreateOrderCommand) (app.CreateOrderResult, error)
	GetOrder(ctx context.Context, orderID string) (app.Order, error)
	ListOutboxEvents(ctx context.Context, status string, limit int) ([]app.OutboxEvent, error)
	ListDeliveries(ctx context.Context, limit int) ([]app.DeliveryRecord, error)
	DispatchBatch(ctx context.Context, maxItems int) (app.DispatchSummary, error)
}

type Handler struct {
	logger zerolog.Logger
	apiKey string
	svc    Service
}

type dispatchRequest struct {
	MaxItems int `json:"max_items"`
}

func NewHandler(logger zerolog.Logger, apiKey string, svc Service) http.Handler {
	handler := &Handler{
		logger: logger,
		apiKey: apiKey,
		svc:    svc,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handler.handleHealth)
	mux.HandleFunc("POST /orders", handler.handleCreateOrder)
	mux.HandleFunc("GET /orders/{id}", handler.handleGetOrder)
	mux.HandleFunc("GET /outbox/events", handler.handleListOutbox)
	mux.HandleFunc("POST /outbox/dispatch", handler.handleDispatch)
	mux.HandleFunc("GET /deliveries", handler.handleDeliveries)

	return withRecovery(logger, withRequestLogging(logger, withAPIKey(apiKey, mux)))
}

func (h *Handler) handleHealth(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, http.StatusOK, map[string]string{
		"service": "transactional-outbox",
		"status":  "ok",
	})
}

func (h *Handler) handleCreateOrder(writer http.ResponseWriter, request *http.Request) {
	var command app.CreateOrderCommand
	if err := json.NewDecoder(request.Body).Decode(&command); err != nil {
		writeError(writer, http.StatusBadRequest, "request body must be valid json")
		return
	}

	command.TenantID = strings.TrimSpace(command.TenantID)
	command.CustomerID = strings.TrimSpace(command.CustomerID)
	command.Currency = strings.TrimSpace(command.Currency)

	result, err := h.svc.CreateOrder(request.Context(), command)
	if err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}

	writeJSON(writer, http.StatusAccepted, result)
}

func (h *Handler) handleGetOrder(writer http.ResponseWriter, request *http.Request) {
	order, err := h.svc.GetOrder(request.Context(), request.PathValue("id"))
	if err != nil {
		statusCode := http.StatusInternalServerError
		if errors.Is(err, app.ErrNotFound) {
			statusCode = http.StatusNotFound
		}
		writeError(writer, statusCode, err.Error())
		return
	}

	writeJSON(writer, http.StatusOK, order)
}

func (h *Handler) handleListOutbox(writer http.ResponseWriter, request *http.Request) {
	limit := parseLimit(request.URL.Query().Get("limit"), 20)
	events, err := h.svc.ListOutboxEvents(request.Context(), request.URL.Query().Get("status"), limit)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	if events == nil {
		events = make([]app.OutboxEvent, 0)
	}

	writeJSON(writer, http.StatusOK, map[string]any{"events": events})
}

func (h *Handler) handleDispatch(writer http.ResponseWriter, request *http.Request) {
	var command dispatchRequest
	if request.Body != nil {
		_ = json.NewDecoder(request.Body).Decode(&command)
	}

	summary, err := h.svc.DispatchBatch(request.Context(), command.MaxItems)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(writer, http.StatusOK, summary)
}

func (h *Handler) handleDeliveries(writer http.ResponseWriter, request *http.Request) {
	limit := parseLimit(request.URL.Query().Get("limit"), 20)
	records, err := h.svc.ListDeliveries(request.Context(), limit)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, err.Error())
		return
	}
	if records == nil {
		records = make([]app.DeliveryRecord, 0)
	}

	writeJSON(writer, http.StatusOK, map[string]any{"deliveries": records})
}

func withAPIKey(apiKey string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/healthz" {
			next.ServeHTTP(writer, request)
			return
		}

		if request.Header.Get("X-API-Key") != apiKey {
			writeError(writer, http.StatusUnauthorized, "missing or invalid api key")
			return
		}

		next.ServeHTTP(writer, request)
	})
}

func withRequestLogging(logger zerolog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requestID := request.Header.Get("X-Request-ID")
		if requestID == "" {
			requestID = uuid.NewString()
		}

		startedAt := time.Now()
		recorder := &statusRecorder{ResponseWriter: writer, statusCode: http.StatusOK}
		recorder.Header().Set("X-Request-ID", requestID)
		next.ServeHTTP(recorder, request)

		logger.Info().
			Str("request_id", requestID).
			Str("method", request.Method).
			Str("path", request.URL.Path).
			Int("status_code", recorder.statusCode).
			Dur("duration", time.Since(startedAt)).
			Msg("http_request_completed")
	})
}

func withRecovery(logger zerolog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.Error().
					Interface("panic", recovered).
					Str("method", request.Method).
					Str("path", request.URL.Path).
					Msg("panic_recovered")
				writeError(writer, http.StatusInternalServerError, "internal server error")
			}
		}()

		next.ServeHTTP(writer, request)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode int
}

func (r *statusRecorder) WriteHeader(statusCode int) {
	r.statusCode = statusCode
	r.ResponseWriter.WriteHeader(statusCode)
}

func parseLimit(raw string, fallback int) int {
	if strings.TrimSpace(raw) == "" {
		return fallback
	}

	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 1 {
		return fallback
	}
	return parsed
}

func writeJSON(writer http.ResponseWriter, statusCode int, payload any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(statusCode)
	_ = json.NewEncoder(writer).Encode(payload)
}

func writeError(writer http.ResponseWriter, statusCode int, message string) {
	writeJSON(writer, statusCode, map[string]string{"error": message})
}
