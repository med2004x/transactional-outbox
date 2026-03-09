# Transactional Outbox

Transactional Outbox is a Go service for order writes that must persist domain state and outbound events atomically, then relay those events asynchronously without losing retry visibility. It packages the outbox pattern into a single runnable service with SQL migrations, a real dispatcher loop, and observable failure handling.

## Problem Statement
Systems that write business records and publish integration events in separate steps eventually lose one side of the transaction: the order is stored but no event is emitted, or the event is emitted without durable business state. This repository solves that by writing orders and outbox events in the same SQL transaction, then using a background relay to publish pending entries with retry backoff and a dead-letter path.

## Architecture
See [`docs/diagrams/architecture.mmd`](docs/diagrams/architecture.mmd).

## Key Design Decisions
- Orders and outbox entries are inserted in the same SQLite transaction, so domain state and integration intent commit or roll back together.
- The relay loop is configuration-driven and runs continuously in the background, but operators can also trigger a bounded dispatch batch through the API.
- Delivery is implemented as a real relay component that writes published payloads to a delivery ledger, making success and retry behavior queryable without hiding work in logs.
- Retry behavior is explicit in the schema: every failed dispatch increments attempts, stores the last error, and schedules the next attempt with exponential backoff.
- API-key, request logging, and recovery middleware are built into the HTTP stack so the service has a defensible operational surface instead of a bare mux.

## Tech Stack
- Go 1.24
- SQLite via `github.com/ncruces/go-sqlite3`
- zerolog 1.34.0
- Docker Compose v2

## How It Works
`POST /orders` validates an order command and opens a SQL transaction. The handler writes the order row and an `order.created` outbox row before committing. A background dispatcher polls due outbox records, attempts relay delivery, writes successful deliveries into `delivery_log`, and updates the outbox row to `published`. If the relay fails, the dispatcher increments `attempts`, stores `last_error`, and either reschedules the event or marks it `dead` once the retry budget is exhausted.

## Scalability Model
This service is optimized for single-writer local validation and small operational workloads. Throughput is bounded by SQLite write concurrency and the configured dispatch batch size. Horizontal scale would require moving the storage layer to a database with stronger multi-writer semantics and implementing row-level claiming, but the service boundaries and interfaces are already structured for that evolution.

## Running Locally
```bash
go build -mod=vendor -o dist/transactional-outbox ./src/cmd/api
docker compose up --build
```

Health check:

```bash
curl http://localhost:8093/healthz
```

## Configuration
- `APP_PORT`: HTTP port exposed by the API
- `LOG_LEVEL`: zerolog level for API and dispatcher logs
- `API_KEY`: required value for `X-API-Key` on non-health routes
- `DATABASE_PATH`: SQLite file used for orders, outbox rows, and delivery ledger records
- `MIGRATIONS_PATH`: filesystem path where SQL migrations are loaded on startup
- `DISPATCH_INTERVAL_MS`: background poll interval for due outbox entries
- `DISPATCH_BATCH_SIZE`: maximum number of entries processed per dispatch pass
- `MAX_DISPATCH_ATTEMPTS`: retry ceiling before an outbox row becomes `dead`
- `RETRY_BACKOFF_MS`: base backoff used for exponential retry scheduling

## API Reference or CLI Usage
Examples live in [`examples/requests.http`](examples/requests.http). Example order write:

```bash
curl -X POST http://localhost:8093/orders \
  -H "content-type: application/json" \
  -H "x-api-key: local-outbox-key" \
  -d '{"tenant_id":"tenant-acme","customer_id":"cust-42","amount_cents":12500,"currency":"USD","simulate_dispatch_failures":1}'
```

## Tests
```bash
go test ./...
```

The suite covers atomic order creation, successful relay publication, and the retry-to-dead-letter failure path against a real SQLite database on a temporary filesystem path.

## License
MIT
