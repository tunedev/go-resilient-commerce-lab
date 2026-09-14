---
title: "System topology"
description: "The order path, the four separate databases, and the transaction boundary that holds one order together."
---

An interactive walk through what runs today: one client, four services, four
separate databases (three of them written to), three background publishers, and
the telemetry stack. Pick a path from the tab bar and step through it; drag
nodes to rearrange, and press `T` to switch themes.

{{< diagram name="system-topology" title="The order path and the transaction boundary" >}}

## The point of the picture

`POST /orders` writes four rows: the order, its item rows, its `OrderCreated`
outbox row, and the completion of its idempotency key. All four are written
inside one transaction against one database, and the diagram draws that boundary
as the loudest thing on the canvas. It is a boundary in both directions: nothing
inside it can commit alone, and nothing outside it can join.

`inventory` and `payments` are now written to, but each by its own service's
transactions, never by the order-service transaction above: nothing in this
diagram's order path reads or writes either of them. `notifications` remains
created by the same Postgres container with nothing reading or writing it at
all. All three are drawn because their separateness is what makes the boundary
meaningful: a transaction spanning two of them is not discouraged, it is
impossible.

## Components

| Node | What it is |
| --- | --- |
| `labctl` | The Go CLI that drives the lab and asserts its own outcomes. |
| `order-service` | Serves `POST /orders`, `GET /orders/{id}`, `/healthz`, `/readyz` and `/metrics` on `:8080`. This diagram walks its write path. |
| `inventory-service` | Serves `PUT /inventory/items/{sku}`, `POST /inventory/reservations`, the commit and release routes, `/healthz`, `/readyz` and `/metrics` on `:8080` (published on host port `8081`). The order service never calls it; nothing in this diagram's paths does either. |
| `payment-service` | Serves `POST /payments`, `GET /payments/{id}`, `/healthz`, `/readyz` and `/metrics` on `:8080` (published on host port `8082`). Calls the mock payment provider; nothing calls it. |
| `mock-payment-provider` | A stateless test double serving `POST /charges`, `GET /charges/{idempotency_key}`, `GET /admin/stats/{idempotency_key}`, `/healthz`, `/readyz` and `/metrics` on `:8080` (published on host port `8083`). Six magic `payment_method_id` values select its behaviour. It has no database and is handed no `DATABASE_DSN`. |
| `orders` database | Holds `orders`, `order_items`, `outbox_events` and `idempotency_keys`. |
| `inventory` database | Holds `inventory_items`, `inventory_reservations` and its own `outbox_events`. Read and written only by inventory-service. |
| `payments` database | Holds `payments` and its own `outbox_events`. Read and written only by payment-service. |
| `notifications` | A separate database in the same Postgres container. No reader, no writer. |
| outbox publishers | One goroutine per stateful service, each in its own process, each claiming its own database's due outbox rows with `FOR UPDATE SKIP LOCKED` and handing them to a sink. |
| expiry sweeper | A goroutine in the inventory-service process. Claims reservations past `expires_at` with `FOR UPDATE SKIP LOCKED`, expires them and returns their quantity to available stock. Has no counterpart in the other services. |
| reconciler | A goroutine in the payment-service process. Claims payments left in `unknown` or in a stale `reconciling` lease, asks the provider what it recorded under each payment's idempotency key, and settles them. It holds a `ChargeQuerier`, which has no `Charge` method, so it cannot take money. |
| log sink | The only `Sink` implementation. Writes a structured log line and reports success. Used by every publisher. |
| `otel-collector` | Receives OTLP over gRPC on `:4317`, batches, and exports to Jaeger. A traces pipeline only. |
| Jaeger | Trace storage and UI on `:16686`. |
| Prometheus | Scrapes `order:8080/metrics`, `inventory:8080/metrics` and `payment:8080/metrics` directly on a five second interval. The mock payment provider is not scraped. |
| Grafana | Published on host port `3300`. Provisioned with Prometheus and Jaeger as datasources. |

There is no message broker in this system, and no notification service. No
business service calls another: order, inventory and payment are independent,
each against its own database. The one cross-process call anywhere here is
payment-service to the mock payment provider, which stands in for an external
system rather than being a peer. The event path ends at the log sink.

## The paths

### Create an order

1. `labctl` sends `POST /orders` with an `Idempotency-Key`. The header is
   required on this route.
2. The middleware claims the key with an insert-or-nothing. Exactly one
   concurrent request gets a row back and owns the work.
3. The transaction opens and the order row is inserted in the `pending` state.
4. One row per line item is inserted.
5. The `OrderCreated` event is appended to `outbox_events`.
6. The claimed key flips to `completed`, storing the exact response bytes, and
   the transaction commits.
7. `202 Accepted` returns with the order id and status.

### Repeat the key

The same key with the same body loses the claim, reads the stored row, and gets
the stored status code and body back verbatim under `Idempotent-Replay: true`.
No handler runs, so no second order exists.

The same key with a different body is refused with `409 idempotency_key_reused`.
The body is canonicalised before it is hashed, so a reordered but equivalent
JSON body still matches.

### Drain the outbox

The publisher ticks, opens a transaction, and claims up to a batch of due rows
with `FOR UPDATE SKIP LOCKED`, which lets a second publisher take different rows
rather than block on the same ones. Each claimed event goes to the sink; a
success marks the row `published`, a failure records the error, increments the
attempt count and pushes `next_attempt_at` out by a doubling backoff. Past the
retry limit the row is marked `dead_lettered` and logged.

### Traces and metrics

Spans are batched and exported over OTLP to the collector, which forwards them
to Jaeger. Each request produces one server span, named after its route pattern
for every route registered through `httpx.Route`, and the request-duration
histogram carries that same pattern as an `http.route` label. The `/metrics`
scrape is registered with `mux.Handle` instead, so it gets neither. There are no per-query database spans, and no outgoing HTTP client is
instrumented, so a payment-service request and the provider request it causes
land in two separate traces. Metrics take a different path entirely: Prometheus
pulls `/metrics` from each scraped service, so the metric path never touches the
collector. Grafana reads both.

## The mode toggle

**Command wires** shows the synchronous request and response path. **Event
wires** adds the outbox publisher and the log sink, and relabels
`outbox_events` as what it is on that path: a queue that lives inside the
database. Switching to event wires does not reveal a broker, because there is
none.
