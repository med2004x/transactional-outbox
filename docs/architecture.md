# Architecture Overview

`transactional-outbox` is a single binary with four core responsibilities:

1. HTTP handlers accept order writes and inspection requests.
2. A SQL repository persists orders and outbox rows in one transaction.
3. A background dispatcher claims due outbox rows and relays them.
4. A delivery ledger records published payloads so relay behavior is inspectable.
