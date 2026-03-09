$payload = @{
  tenant_id = "tenant-acme"
  customer_id = "cust-42"
  amount_cents = 12500
  currency = "USD"
  simulate_dispatch_failures = 1
} | ConvertTo-Json -Depth 4

Invoke-RestMethod -Uri http://localhost:8093/orders -Method Post -ContentType "application/json" -Headers @{ "X-API-Key" = "local-outbox-key" } -Body $payload
