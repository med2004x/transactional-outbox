# System Design

The service uses SQLite because it keeps local validation deterministic while still supporting explicit SQL transactions and migrations. The repository layer owns atomic writes: order rows and outbox entries are inserted in the same transaction, which is the core correctness guarantee of the pattern.

The dispatcher is separated from the HTTP path and works against durable outbox rows only. That means request latency is not coupled to downstream relay availability, and failures remain visible through `attempts`, `available_at`, `last_error`, and `status` fields rather than being hidden in logs.

The relay implementation writes successful deliveries to a `delivery_log` table. In production, that interface could target Kafka, NATS, or a webhook sink, but the local ledger keeps the example self-contained while still exercising real success and failure transitions.
