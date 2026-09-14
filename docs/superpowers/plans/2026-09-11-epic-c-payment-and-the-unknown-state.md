# Epic C: Payment and the Unknown State — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A payment service that records "I do not know whether the customer was charged" as a first-class state, and a reconciliation worker that resolves it by asking the provider rather than by guessing.

**Architecture:** A `payment` service in the established hexagonal shape, plus a `mock-payment-provider` service whose behaviour is selected by a magic `payment_method_id` in the request. The payment service calls the provider over HTTP with a timeout. Only two provider answers are definitive — succeeded and declined. Every other outcome, timeout included, is recorded as `unknown`. A ticker-driven reconciler polls unknown payments against the provider's read API and drives them to a terminal state. The reconciler is structurally incapable of charging: it holds a port that has no charge method on it.

**Tech Stack:** Go 1.27, stdlib `net/http` routing, pgx v5, goose, OpenTelemetry v1.46.0, testcontainers-go, Postgres 18.

**Spec:** `docs/superpowers/specs/2026-09-07-go-resilient-commerce-lab-design.md` (sections 5.7, 5.8, 5.9, 6, 8, 13)

## Global Constraints

- Go 1.27, single module. Use the module's existing dependency versions; do not bump anything.
- Stdlib `net/http` routing with Go 1.22+ method patterns. No chi, no gin.
- Ports are declared consumer-side in `app/`, never in the adapter.
- Every event accompanying a state change is written in the same transaction as that change.
- `services/<name>/domain` imports only the standard library.
- Stage `go.mod`/`go.sum` in the same commit as any code that needs them. Verify each commit builds standalone from a clean checkout (`git archive HEAD | tar -x -C <tmpdir>`), not from the working tree.
- Comments describe CURRENT behaviour only. No history, no rationale narratives, no commit references, no test or fixture counts. Rationale gets one short clause at most.
- Never use emojis in code, print statements or logging.
- Do not overengineer. Do not program defensively.
- Tests must discriminate: for each test, be able to name the specific code mutation it would catch.
- Restore any file broken for mutation testing with `git checkout -- <path>`, never `cp` — `cp` is aliased to `cp -ipdv` in this environment and a scripted overwrite hangs forever on a prompt.

## Scope decisions taken before this plan was written

**There is no `labctl` scenario in this epic.** The spec's epic table lists `timeout-but-charged` as Epic C's demo and describes it as "unknown -> reconciled -> confirmed, inventory never released". Both *confirmed* and *inventory never released* require the order saga, which is Epic D. Rather than ship a scenario that demonstrates half its own name, the scenario moves to Epic D in full, and Epic C's end-to-end proof is Task 11's integration test driving the real payment service against the real mock provider over HTTP. Task 12 updates the spec's epic table so the binding document stops claiming a demo this epic does not ship.

**No retry machinery.** A non-definitive provider answer becomes `unknown` on the first attempt. Backoff, jitter, retry classification and the circuit breaker are Epic F; building a second retry implementation here would be thrown away.

**No `processed_events` table.** The payments database gets `payments` and `outbox_events`. Inbox dedupe arrives with the Kafka consumers in Epic E, as it did for inventory.

**The provider has no database.** It holds charges in memory. The spec lists four databases and the provider is not one of them.

**One deliberate divergence from the spec's column list.** The spec names the payments column `amount`; this plan calls it `amount_minor` and types it `bigint`. Money in this system is minor units in an integer, never a float or an ambiguous decimal, and the column name is where that is easiest to enforce on a reader. `internal/idempotency`'s hash already has a `float64` defect tracked in the Icebox; a column called `amount` invites the same class of mistake every time someone writes a migration against it.

---

## The rule this epic teaches

> `failed` means the provider told us it failed. Anything else is `unknown`.

A `200` carrying `declined` is a definitive answer and becomes `failed`. A timeout, a connection reset, a `503`, a `429` and a malformed body are all non-answers: the charge may or may not have landed, and the only honest record is `unknown`. Every task below exists to make that rule true, enforce it, or demonstrate it.

The contrast that carries both posts is `pm_timeout_charged` against `pm_timeout_uncharged`. From the payment service's side the two are **indistinguishable** — same request shape, same timeout, same `unknown`. Only the reconciler, by asking the provider, can tell them apart, and it drives them to opposite terminal states. Identical wires, opposite correct outcomes.

---

## File structure

```
internal/httpx/routes.go                          Route also labels metrics       (T1)

services/payment/
  domain/payment.go                               Status, Payment, transitions    (T2)
  domain/errors.go                                sentinels                       (T2)
  migrations/00001_payments.sql                   payments                        (T3)
  migrations/00002_infrastructure.sql             outbox_events                   (T3)
  migrations/migrations.go                        //go:embed *.sql                (T3)
  app/ports.go                                    PaymentStore, Charger,
                                                  ChargeQuerier                   (T5)
  app/charge.go                                   Charge use case                 (T5)
  app/reconcile.go                                Reconciler                      (T8)
  adapter/postgres/store.go                       PaymentStore impl               (T6)
  adapter/provider/client.go                      Charger + ChargeQuerier impl    (T7)
  adapter/http/handler.go                         two endpoints                   (T9)
  adapter/http/routes.go                          Register                        (T9)

services/mockpay/
  provider.go                                     six modes, in-memory charges    (T4)
  routes.go                                       Register                        (T4)

cmd/mock-payment-provider/main.go                 provider binary                 (T4)
cmd/payment/main.go                               composition root                (T10)

deploy/docker-compose.yml                         payment, mock-payment-provider  (T10)
deploy/prometheus.yml                             payment scrape target           (T10)

internal/config/config.go                         four new fields                 (T3)
```

---

## Task 1: `http.route` on metrics, at the source

**Closes:** PL-48.

**Files:**
- Modify: `internal/httpx/routes.go`
- Create: `internal/httpx/routes_test.go`

**Interfaces produced:** `httpx.Route`'s signature is unchanged.

This is Epic B's leftover and it lands first so the payment service is born correct rather than retrofitted.

**The mechanism, verified from `otelhttp@v0.71.0` source rather than inferred.** `handler.go:187` reads `r.Pattern` off *otelhttp's own* `*http.Request` to rename the span, and `handler.go:206` passes that same stale request as `MetricAttributes.Req`, from which `internal/semconv/server.go` fills the route. `net/http`'s `ServeMux.ServeHTTP` sets `r.Pattern` by mutating the request it is handed, **in place**. `httpx.RequestID` calls `r.WithContext`, which clones. So the mux mutates a different object and otelhttp's copy keeps an empty `Pattern`: the span name is already fixed by `httpx.Route`, but `http.route` is missing from `http.server.request.duration` in **both** existing services.

The labeler does not have this problem. `handler.go:179-182` puts a `*Labeler` into the context *before* calling next, and reads `labeler.Get()` after it returns. Because the context holds a pointer, a clone made by `RequestID` carries the same labeler, and anything downstream can add to it.

So `Route` gains one more line of work at the same site that already fixes the span name:

```go
if labeler, ok := otelhttp.LabelerFromContext(r.Context()); ok {
    labeler.Add(semconv.HTTPRoute(pattern))
}
```

`LabelerFromContext` returns `(*Labeler, bool)`; the bool reports whether one was found. A labeler that was not found is not wired to anything, so only add when `ok`. Use `semconv "go.opentelemetry.io/otel/semconv/v1.43.0"`, matching `internal/otelx/otelx.go`.

- [ ] **Step 1: Write the failing test**

`TestRouteLabelsTheRouteOnMetrics` in `internal/httpx/routes_test.go`. It must use the **real production chain**, because that is the only chain in which the bug exists: `otelhttp.NewHandler(RequestID(RequestLogging(Recovery(mux))), "http.server")`, matching `NewServer`. Read `internal/httpx/server.go` and copy the order exactly — a test that builds a different chain proves something about a chain that does not exist.

Register a route with `Route(mux, "GET /widgets/{id}", h)`, serve one request through the chain with a `sdkmetric.NewManualReader`, collect, and assert the `http.server.request.duration` data point carries `http.route = "GET /widgets/{id}"`.

- [ ] **Step 2: Run it and watch it fail**

Expected: the attribute set has no `http.route` key.

- [ ] **Step 3: Add the labeler call to `Route`**

- [ ] **Step 4: Run it and watch it pass**

- [ ] **Step 5: Prove it discriminates**

Delete the labeler call, re-run, confirm failure, restore with `git checkout --`. Then run `services/inventory/adapter/http/routes_test.go`'s `TestRegisterNamesTheSpanAfterTheRoutePattern`, which is the only existing test covering `Route`, and confirm it still passes — the span name and the metric label are independent and both must hold. `internal/httpx/routes.go` has no test of its own today; yours is the first.

- [ ] **Step 6: Commit**

```bash
git add internal/httpx/routes.go internal/httpx/routes_test.go
git commit -m "fix(httpx): label metrics with the route pattern"
```

---

## Task 2: the payment state machine

**Closes:** PL-49.

**Files:**
- Create: `services/payment/domain/payment.go`, `services/payment/domain/errors.go`
- Test: `services/payment/domain/payment_test.go`

**Interfaces produced:**

```go
type Status string

const (
	StatusProcessing   Status = "processing"
	StatusSucceeded    Status = "succeeded"
	StatusFailed       Status = "failed"
	StatusUnknown      Status = "unknown"
	StatusReconciling  Status = "reconciling"
	StatusManualReview Status = "manual_review"
)

type Payment struct {
	ID                string
	OrderID           string
	ProviderReference string
	IdempotencyKey    string
	AmountMinor       int64
	Currency          string
	Status            Status
	AttemptCount      int
	LastPolledAt      time.Time
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

func (p Payment) CanTransitionTo(next Status) bool
func (p *Payment) TransitionTo(next Status) error
func Validate(orderID, currency, paymentMethodID, idempotencyKey string, amountMinor int64) error
```

Money is `AmountMinor int64` — minor units, never a float. `internal/idempotency`'s hash has a known `float64` defect tracked in the Icebox; more importantly, a float amount is wrong in a payments system regardless.

**The transition table, which is the epic's teaching artifact:**

```go
var transitions = map[Status][]Status{
	StatusProcessing:  {StatusSucceeded, StatusFailed, StatusUnknown},
	StatusUnknown:     {StatusReconciling, StatusManualReview},
	StatusReconciling: {StatusSucceeded, StatusFailed, StatusUnknown, StatusManualReview},
}
```

Read what is absent. **There is no edge from `unknown` to `failed`, and none from `unknown` to `succeeded`.** An unknown payment cannot reach a terminal money state without first passing through `reconciling` — that is, without someone actually having asked the provider what happened. The only other exit is `manual_review`, which is a human asking instead. A direct `unknown -> failed` edge would let the system decide a customer was not charged on no evidence, which is the bug this epic exists to prevent.

`reconciling -> unknown` exists because a poll can be inconclusive: the provider itself may be down. The payment goes back to unknown and is polled again.

`succeeded`, `failed` and `manual_review` are terminal and have no entry in the map.

- [ ] **Step 1: Write the failing tests**

`TestLegalTransitions` — table-driven over all nine edges above.

`TestIllegalTransitions` — table-driven, each asserting `CanTransitionTo` is false:

| from | to |
|---|---|
| `unknown` | `succeeded` |
| `unknown` | `failed` |
| `processing` | `reconciling` |
| `processing` | `manual_review` |
| `succeeded` | `failed` |
| `succeeded` | `reconciling` |
| `failed` | `succeeded` |
| `failed` | `reconciling` |
| `manual_review` | `succeeded` |
| `manual_review` | `failed` |
| `processing` | `processing` |

`TestAnUnknownPaymentCannotSettleWithoutReconciling` — its own named test, separate from the table, asserting both `unknown -> succeeded` and `unknown -> failed` are refused, with a failure message saying why: an unknown payment must be reconciled against the provider before it can be called settled.

`TestTransitionToRejectsIllegalEdge` — asserts `TransitionTo` returns `ErrIllegalTransition` **and leaves `p.Status` unchanged**.

`TestTransitionToUpdatesStatus` — asserts the legal case mutates.

`TestValidate` — six cases, each varying one field from a valid baseline: missing order id, missing currency, missing payment method id, missing idempotency key, zero amount, negative amount. Each asserts its own sentinel.

- [ ] **Step 2: Run them and watch them fail**

Expected: the package does not exist.

- [ ] **Step 3: Write `payment.go` and `errors.go`**

Sentinels in `errors.go`, following `services/inventory/domain/errors.go` exactly: `ErrPaymentNotFound`, `ErrIllegalTransition`, `ErrMissingOrderID`, `ErrMissingCurrency`, `ErrMissingPaymentMethodID`, `ErrMissingIdempotencyKey`, `ErrInvalidAmount`.

- [ ] **Step 4: Run them and watch them pass**

- [ ] **Step 5: Prove the invariant test discriminates**

Add `StatusUnknown: {StatusFailed}` to the table, run, confirm both `TestIllegalTransitions/unknown_to_failed` and `TestAnUnknownPaymentCannotSettleWithoutReconciling` fail. Restore.

- [ ] **Step 6: Confirm domain purity and commit**

```bash
go list -deps ./services/payment/domain
git add services/payment/domain
git commit -m "feat(payment): payment state machine as pure functions"
```

---

## Task 3: migrations and the four config fields

**Closes:** PL-50.

**Files:**
- Create: `services/payment/migrations/00001_payments.sql`, `00002_infrastructure.sql`, `migrations.go`
- Create: `services/payment/migrations/migrations_test.go` (`//go:build integration`)
- Modify: `internal/config/config.go`, `internal/config/config_test.go`

**Interfaces produced:**

```go
// services/payment/migrations
func FS() fs.FS

// internal/config — four fields added to the existing Config struct
ProviderBaseURL     string        // PROVIDER_BASE_URL, default "" (payment only)
ProviderTimeout     time.Duration // PROVIDER_TIMEOUT, default 5s
ReconcileInterval   time.Duration // RECONCILE_INTERVAL, default 10s
ReconcileAgeCap     time.Duration // RECONCILE_AGE_CAP, default 5m
```

`ProviderTimeout` defaults to `5s` rather than something shorter because `pm_slow_3s` must succeed, and it succeeds after three seconds. Tests that exercise the timeout modes construct the client with their own short timeout rather than waiting.

`ProviderBaseURL` defaults to empty and is **not** required by `config.Load`. `Config` is shared by every service binary, and `Load` may hard-require only what every service needs — `DATABASE_DSN` qualifies, a payment provider URL does not. Making it required here stops `order` and `inventory` booting. A payment service pointed at nothing must still fail at startup rather than at the first charge, so that check lives in `cmd/payment/main.go` (Task 10), which is the only place that knows it is needed.

The three durations go through the existing `parseDuration` helper, so a malformed value fails at startup naming the variable.

Add assertions for all four to `TestLoadAppliesDefaults` and `TestLoadReadsOverrides`. **`TestLoadAppliesDefaults` must set only `DATABASE_DSN`** — it is the one test that loads configuration the way a service actually does, and any other variable it sets is a blind spot in exactly the shape that lets a shared-config change break a service silently.

- [ ] **Step 1: Write `00001_payments.sql`**

```sql
-- +goose Up
CREATE TABLE payments (
    id                 text        PRIMARY KEY,
    order_id           text        NOT NULL,
    provider_reference text        NOT NULL DEFAULT '',
    idempotency_key    text        NOT NULL UNIQUE,
    amount_minor       bigint      NOT NULL CHECK (amount_minor > 0),
    currency           text        NOT NULL,
    status             text        NOT NULL,
    attempt_count      integer     NOT NULL DEFAULT 0,
    last_polled_at     timestamptz,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT payments_status_valid
        CHECK (status IN ('processing', 'succeeded', 'failed', 'unknown',
                          'reconciling', 'manual_review'))
);

CREATE INDEX payments_reconcilable
    ON payments (last_polled_at NULLS FIRST)
    WHERE status IN ('unknown', 'reconciling');

-- +goose Down
DROP INDEX payments_reconcilable;
DROP TABLE payments;
```

`last_polled_at` is nullable and `NULLS FIRST` orders never-polled payments ahead of already-polled ones, so a new unknown payment is reconciled before an old one is re-polled.

`amount_minor` is `CHECK (amount_minor > 0)`, strictly positive: a zero-amount charge is not a payment.

- [ ] **Step 2: Write `00002_infrastructure.sql`**

`outbox_events` and its `outbox_events_claimable` index, copied verbatim from `services/inventory/migrations/00002_infrastructure.sql`. Read that file and copy; do not retype from memory. The duplication across services is intended — each service owns its own schema and they must be free to diverge.

- [ ] **Step 3: Write `migrations.go`**

Identical in shape to `services/inventory/migrations/migrations.go`, with the doc comment naming the payment service.

- [ ] **Step 4: Write the migration tests**

`//go:build integration`, following `services/inventory/migrations/migrations_test.go`:

- `TestMigrationsApply` — migrations run and `payments` exists.
- `TestZeroAmountIsRejected` — inserting `amount_minor = 0` violates the CHECK.
- `TestUnknownStatusIsRejected` — inserting `status = 'refunded'` violates `payments_status_valid`. This is the database layer of the invariant: it catches hand-written SQL that the Go transition function never sees.
- `TestDuplicateIdempotencyKeyIsRejected` — the UNIQUE holds.

- [ ] **Step 5: Add the config fields and their assertions**

- [ ] **Step 6: Run everything and commit**

```bash
make lint && go vet ./... && go test ./internal/config/...
go test -tags=integration ./services/payment/migrations/...
git add services/payment/migrations internal/config
git commit -m "feat(payment): schema and provider configuration"
```

---

## Task 4: the mock payment provider

**Closes:** PL-51.

**Files:**
- Create: `services/mockpay/provider.go`, `services/mockpay/routes.go`
- Create: `services/mockpay/provider_test.go`
- Create: `cmd/mock-payment-provider/main.go`

**Interfaces produced:**

```go
// services/mockpay
func New(clock func() time.Time) *Provider
func (p *Provider) Register(mux *http.ServeMux)

// Test seam: the hang durations are fields so tests need not wait 30 seconds.
type Provider struct {
	HangFor time.Duration // default 30s, used by the two timeout modes
	SlowFor time.Duration // default 3s, used by pm_slow_3s
	// unexported: charges, postCounts, mutex, clock
}
```

**The six modes, keyed off `payment_method_id`.** Stripe-style magic values: no global mutable state, so scenarios and tests run concurrently without interfering.

| `payment_method_id` | Charge recorded? | Response |
|---|---|---|
| `pm_ok` | yes, before responding | `200 {"charge_id":..., "status":"succeeded"}` |
| `pm_decline` | no | `200 {"charge_id":..., "status":"declined"}` |
| `pm_timeout_charged` | **yes, before sleeping** | sleeps `HangFor`, then `200 succeeded` |
| `pm_timeout_uncharged` | **no** | sleeps `HangFor`, then `503` |
| `pm_down` | no | `503` |
| `pm_slow_3s` | yes, before sleeping | sleeps `SlowFor`, then `200 succeeded` |

The ordering inside `pm_timeout_charged` is the entire point of the epic and must be exactly this: record the charge, *then* sleep. The caller's timeout fires while a real charge exists. `pm_timeout_uncharged` is indistinguishable from the caller's side — the client times out long before either mode answers — and leaves nothing behind. It ends in a `503` rather than a success so the mock never contradicts itself: a provider that reported success while holding no charge would undermine the one claim this epic rests on, that the provider is the only source of truth.

Both timeout modes must honour request-context cancellation while sleeping — when the client gives up, the handler should stop rather than hold a goroutine for the full `HangFor`. Select on `ctx.Done()` and the timer. **The charge, once recorded, stays recorded**: cancellation must not undo it, because a real provider that has taken money does not give it back when the caller hangs up.

An unrecognised `payment_method_id` is a `400`. Charging is idempotent on `idempotency_key`: a repeat returns the existing charge and does not record a second one.

**API:**

```
POST /charges
  {"idempotency_key":..., "order_id":..., "amount_minor":..., "currency":..., "payment_method_id":...}
  -> 200 {"charge_id":..., "status":"succeeded"|"declined"}
  -> 400 {"error":{"code":"unknown_payment_method"}}
  -> 503

GET /charges/{idempotency_key}
  -> 200 {"charge_id":..., "status":"succeeded"|"declined"}
  -> 404 {"error":{"code":"charge_not_found"}}

GET /admin/stats/{idempotency_key}
  -> 200 {"post_charges":N}
```

`GET /charges/{idempotency_key}` is the reconciler's only question: *what happened to this key?* `GET /admin/stats` exists so tests can prove the reconciler never re-charged — it counts `POST /charges` calls received for a key, including ones that recorded nothing.

- [ ] **Step 1: Write the failing tests**

Drive everything through `Register` on a real `http.ServeMux` and `httptest.Server`, never by calling handlers directly.

- `TestChargeOKRecordsAndSucceeds` — `pm_ok` returns succeeded; `GET /charges/{key}` then finds it.
- `TestDeclineRecordsNothing` — `pm_decline` returns declined; `GET /charges/{key}` returns 404. A declined charge took no money, so there is nothing for a reconciler to find.
- `TestTimeoutChargedRecordsBeforeHanging` — set `HangFor` to 2s, issue the POST with a 100ms client timeout, assert the client times out, then assert `GET /charges/{key}` returns 200 succeeded. **This is the epic's central fixture.**
- `TestTimeoutUnchargedRecordsNothing` — same shape, assert `GET /charges/{key}` returns 404.
- `TestDownReturns503`.
- `TestSlowSucceedsAfterSlowFor` — set `SlowFor` to 50ms and assert success.
- `TestUnknownPaymentMethodIsRejected` — 400.
- `TestChargingTwiceUnderOneKeyRecordsOneCharge` — two `pm_ok` POSTs under one key return the same `charge_id`, and `GET /admin/stats` reports `post_charges = 2` while only one charge exists.
- `TestCancellingAHangingChargeKeepsTheCharge` — cancel the request context mid-hang on `pm_timeout_charged`, then assert the charge is still findable.

- [ ] **Step 2: Run them and watch them fail**

- [ ] **Step 3: Write `provider.go`, `routes.go` and the binary**

Guard the in-memory maps with a mutex; the tests run under `-race` and concurrent charges are the normal case. `cmd/mock-payment-provider/main.go` follows `cmd/order/main.go`'s shape for config, logger, `slog.SetDefault` and `httpx.NewServer`, but takes no database and runs no migrations.

- [ ] **Step 4: Run them and watch them pass**

- [ ] **Step 5: Prove the central fixture discriminates**

Swap the order inside `pm_timeout_charged` so it sleeps before recording. `TestTimeoutChargedRecordsBeforeHanging` must fail — the client times out and the charge does not exist yet. Restore. Report what you observed.

- [ ] **Step 6: Commit**

```bash
make lint && go vet ./... && go test -race ./services/mockpay/...
git add services/mockpay cmd/mock-payment-provider
git commit -m "feat(mockpay): payment provider with six selectable behaviours"
```

---

## Task 5: the charge use case and the two provider ports

**Closes:** PL-52.

**Files:**
- Create: `services/payment/app/ports.go`, `services/payment/app/charge.go`
- Test: `services/payment/app/charge_test.go`

**Interfaces produced:**

```go
// ErrDuplicateKey is returned by PaymentStore.Create when the idempotency_key
// unique constraint rejects the insert.
var ErrDuplicateKey = errors.New("idempotency key already claimed")

type PaymentStore interface {
	// Create writes a processing payment. Returns ErrDuplicateKey when the
	// unique constraint rejects it. No event accompanies it: a payment that has
	// not yet been attempted tells a consumer nothing.
	Create(ctx context.Context, p domain.Payment) error

	// Settle moves a payment to next, records the provider reference and appends
	// the events in one transaction. Returns domain.ErrIllegalTransition when the
	// payment is not in a state with an edge to next.
	Settle(ctx context.Context, id string, next domain.Status, providerRef string, events []outbox.Event) (domain.Payment, error)

	// ByKey returns the payment carrying the idempotency key, or
	// domain.ErrPaymentNotFound.
	ByKey(ctx context.Context, key string) (domain.Payment, error)

	// ByID returns the payment, or domain.ErrPaymentNotFound.
	ByID(ctx context.Context, id string) (domain.Payment, error)
}

// ChargeResult is the provider's answer. Definitive is false for every outcome
// that does not say what happened to the money.
type ChargeResult struct {
	Reference  string
	Definitive bool
	Succeeded  bool
}

// Charger takes money. Only the Charge use case holds one.
type Charger interface {
	Charge(ctx context.Context, in ChargeInput) (ChargeResult, error)
}

// ChargeQuerier asks what happened. It cannot take money.
type ChargeQuerier interface {
	// ChargeByKey returns the provider's record for the key, or
	// ErrChargeNotFound when the provider has no charge under it.
	ChargeByKey(ctx context.Context, key string) (ChargeResult, error)
}

var ErrChargeNotFound = errors.New("provider has no charge for this key")

type ChargeInput struct {
	IdempotencyKey  string
	OrderID         string
	AmountMinor     int64
	Currency        string
	PaymentMethodID string
}

type ChargeCommand struct {
	OrderID         string
	AmountMinor     int64
	Currency        string
	PaymentMethodID string
	IdempotencyKey  string
}

func NewCharge(store PaymentStore, charger Charger, newID func() string) *Charge

// Execute charges cmd. The bool reports whether this call created the payment:
// true for a new charge, false when a previously used idempotency key replayed
// an existing one. The HTTP adapter answers 201 or 200 from it.
func (uc *Charge) Execute(ctx context.Context, cmd ChargeCommand) (domain.Payment, bool, error)
```

**`Charger` and `ChargeQuerier` are two interfaces on purpose.** One adapter implements both, but the reconciler in Task 8 accepts only a `ChargeQuerier`. It therefore cannot re-charge — not because it remembers not to, but because it holds no value with a `Charge` method on it. This is the compile-time layer of the unknown invariant, and it is cheaper and more honest than the `FailureCause` trick the spec describes for Epic D.

**`Execute`'s order of operations:**

1. `domain.Validate`; return the sentinel on failure.
2. `store.ByKey`; on a hit, return that payment (a replay). On `ErrPaymentNotFound`, continue. On any other error, return it — a lookup failure is not a miss.
3. Build the payment with `Status: processing` and `store.Create` it. On `ErrDuplicateKey`, re-read by key and return that — a concurrent request won.
4. `charger.Charge`.
5. Map the answer to the next status **by this rule and no other**:
   - `err == nil && res.Definitive && res.Succeeded` -> `succeeded`, event `PaymentSucceeded`
   - `err == nil && res.Definitive && !res.Succeeded` -> `failed`, event `PaymentFailed`
   - **everything else, `err != nil` included** -> `unknown`, event `PaymentUnknown`
6. `store.Settle` with that status, the provider reference and the event.

Step 5 has no branch that inspects the error's kind. A timeout, a refused connection, a `503` and a garbled body are all the same thing to this code: *the provider did not tell us what happened.* Resisting the urge to classify here is the point.

**The created flag is explicit, not inferred from `CreatedAt`.** Inventory signals a replay by returning a reservation the caller built in memory, with a zero `CreatedAt`. That does not transfer here: `Execute` ends by returning `store.Settle`, which is a database row with `created_at` populated, so both the new and the replayed path would look identical. The bool says it outright.

- [ ] **Step 1: Write the failing tests**

Fake at `PaymentStore` and `Charger`, never at the use case. The fake charger must be able to return `(ChargeResult{}, someError)` as well as each definitive shape.

- `TestChargeSucceedsOnADefinitiveSuccess` — status `succeeded`, one `PaymentSucceeded` event.
- `TestChargeFailsOnADefinitiveDecline` — status `failed`, one `PaymentFailed` event.
- `TestChargeIsUnknownWhenTheProviderErrors` — charger returns `context.DeadlineExceeded`; status `unknown`, one `PaymentUnknown` event, and **`Execute` returns no error** — an unknown payment is a recorded outcome, not a failed call.
- `TestChargeIsUnknownWhenTheAnswerIsNotDefinitive` — charger returns `ChargeResult{Definitive: false}` with a nil error; still `unknown`.
- `TestChargeReplaysAKnownKey` — `ByKey` hits; the charger is never called. Assert `chargeCalls == 0`: a replay must not reach the provider a second time.
- `TestChargeRecoversFromADuplicateKeyRace` — `Create` returns `ErrDuplicateKey`, the second `ByKey` returns the winner.
- `TestChargeSurfacesALookupFailure` — the first `ByKey` returns a transport error; `Execute` returns it and never calls the charger.
- `TestChargeRejectsInvalidCommands` — table-driven over the six validation cases; assert the store is never touched.

- [ ] **Step 2: Run them and watch them fail**

- [ ] **Step 3: Write `ports.go` and `charge.go`**

- [ ] **Step 4: Run them and watch them pass**

- [ ] **Step 5: Prove the unknown mapping discriminates**

Change step 5's fallthrough to map a non-nil error to `failed`. `TestChargeIsUnknownWhenTheProviderErrors` must fail. Restore. This is the single most important mutation in the epic: report exactly what you observed.

- [ ] **Step 6: Commit**

```bash
git add services/payment/app
git commit -m "feat(payment): charge, and the rule that a non-answer is unknown"
```

---

## Task 6: the Postgres adapter

**Closes:** PL-53.

**Files:**
- Create: `services/payment/adapter/postgres/store.go`
- Test: `services/payment/adapter/postgres/store_test.go` (`//go:build integration`)

**Consumes:** `app.PaymentStore` from Task 5. Read its doc comments; they state each method's contract.

`services/inventory/adapter/postgres/store.go` is the precedent for the store struct, `infrapg.WithTx`, pgx error mapping, row scanning and the testcontainers setup. Read it end to end first.

**`Settle` guards its transition in SQL**, exactly as inventory's `transitionReservation` does. The `WHERE` clause carries the precondition, built from the transition table's inbound edges for `next`:

```sql
UPDATE payments
   SET status = $2, provider_reference = $3, updated_at = now()
 WHERE id = $1 AND status = ANY($4)
RETURNING id, order_id, provider_reference, idempotency_key, amount_minor,
          currency, status, attempt_count, last_polled_at, created_at, updated_at
```

`$4` is the set of statuses that may legally precede `next`. Zero rows means either the payment does not exist or the edge is illegal; a follow-up read inside the same transaction distinguishes `domain.ErrPaymentNotFound` from `domain.ErrIllegalTransition`, as inventory's `classifyMissingTransition` does.

**This is the database layer of the unknown invariant.** Because the legal predecessors of `succeeded` and `failed` are `{processing, reconciling}` and never `unknown`, a `Settle(id, succeeded)` against an unknown payment matches zero rows and fails, even if a caller bypasses the domain function entirely.

`Create` returns `app.ErrDuplicateKey` on SQLSTATE `23505` against `payments_idempotency_key_key`, matched structurally with `errors.As` on `*pgconn.PgError` and checked by `ConstraintName` so a different unique violation cannot masquerade as a replay.

- [ ] **Step 1: Write the failing tests**

- `TestCreateWritesTheProcessingPayment` — one payment row, no outbox row.
- `TestSettleWritesTheStatusAndTheOutboxRowAtomically` — one status change, one outbox event.
- `TestSettleRollsBackEverythingWhenTheOutboxAppendFails` — the status is unchanged and no outbox row exists. Mutation caught: moving `outbox.Append` outside `WithTx`.
- `TestCreateReturnsDuplicateKeyForARepeatedKey`.
- `TestCreateDoesNotMaskAnIDCollisionAsDuplicateKey` — reuse an `id` with a fresh key; the error must not be `ErrDuplicateKey`.
- `TestSettleMovesProcessingToSucceeded` — status and `provider_reference` both written.
- `TestSettleRefusesToSettleAnUnknownPaymentDirectly` — a payment in `unknown`, `Settle(id, succeeded)` returns `ErrIllegalTransition` and **the row is unchanged**. Assert the status is still `unknown` afterwards. This is the invariant at the database layer.
- `TestSettleOnUnknownIDReturnsNotFound`.
- `TestByKeyAndByIDReturnNotFoundForAMiss`.

- [ ] **Step 2: Run them and watch them fail**

- [ ] **Step 3: Write the adapter**

- [ ] **Step 4: Run them and watch them pass**

- [ ] **Step 5: Prove the invariant test discriminates**

Add `unknown` to the legal predecessors of `succeeded`. `TestSettleRefusesToSettleAnUnknownPaymentDirectly` must fail. Restore.

- [ ] **Step 6: Commit**

```bash
git add services/payment/adapter/postgres
git commit -m "feat(payment): guard every settlement in the WHERE clause"
```

---

## Task 7: the provider client

**Closes:** PL-54.

**Files:**
- Create: `services/payment/adapter/provider/client.go`
- Test: `services/payment/adapter/provider/client_test.go`

**Interfaces produced:**

```go
func NewClient(baseURL string, timeout time.Duration) *Client
// *Client implements both app.Charger and app.ChargeQuerier.
```

**Consumes:** `app.ChargeResult`, `app.ChargeInput`, `app.ErrChargeNotFound` from Task 5.

This adapter decides what counts as an answer, and it is where `Definitive` is set:

| Provider outcome | `Definitive` | `Succeeded` | error |
|---|---|---|---|
| `200 {"status":"succeeded"}` | true | true | nil |
| `200 {"status":"declined"}` | true | false | nil |
| `200` with an unparseable body | false | false | non-nil |
| `503`, or any non-200 | false | false | non-nil |
| timeout or transport error | false | false | non-nil |

`ChargeByKey` maps `404` to `app.ErrChargeNotFound` and a `200` to a definitive result. Any other outcome is an error, which the reconciler treats as "still do not know".

Give the client its own `http.Client` with the timeout set; do not use `http.DefaultClient`. Close each response body per call, never with a `defer` inside a loop.

- [ ] **Step 1: Write the failing tests**

Run against a real `httptest.Server` wrapping `services/mockpay`'s `Register`, not a hand-rolled stub. Testing the client against the same provider the service talks to is the point, and it costs nothing.

- `TestChargeReturnsADefinitiveSuccess` — `pm_ok`.
- `TestChargeReturnsADefinitiveDecline` — `pm_decline`; `Definitive` true, `Succeeded` false, error nil. A decline is an answer.
- `TestChargeOnATimeoutReturnsAnErrorAndNoDefiniteAnswer` — provider `HangFor` 2s, client timeout 100ms. Assert the error is non-nil and `res.Definitive` is false.
- `TestChargeOnA503ReturnsAnErrorAndNoDefiniteAnswer` — `pm_down`.
- `TestChargeByKeyFindsAChargeThatLanded` — drive `pm_timeout_charged` with a 100ms client timeout, then `ChargeByKey` finds it succeeded.
- `TestChargeByKeyReturnsNotFoundWhenNothingLanded` — same with `pm_timeout_uncharged`; `errors.Is(err, app.ErrChargeNotFound)`.

The last two are the twin that the whole epic turns on: identical calls, identical timeouts, opposite truths, and only the query can tell them apart.

- [ ] **Step 2: Run them and watch them fail**

- [ ] **Step 3: Write the client**

- [ ] **Step 4: Run them and watch them pass**

- [ ] **Step 5: Prove the timeout test discriminates**

Make the client treat a timeout as `Definitive: true, Succeeded: false`. `TestChargeOnATimeoutReturnsAnErrorAndNoDefiniteAnswer` must fail. Restore.

- [ ] **Step 6: Commit**

```bash
git add services/payment/adapter/provider
git commit -m "feat(payment): only the provider's own verdict is definitive"
```

---

## Task 8: the reconciliation worker

**Closes:** PL-55.

**Files:**
- Create: `services/payment/app/reconcile.go`
- Test: `services/payment/app/reconcile_test.go` (`//go:build integration`)
- Modify: `services/payment/app/ports.go` (add `ClaimReconcilable`)
- Modify: `services/payment/adapter/postgres/store.go` (implement it)

**Interfaces produced:**

```go
type Reconciler struct{ ... }

type ReconcilerOptions struct {
	Interval             time.Duration
	AgeCap               time.Duration
	BatchSize            int
	StaleProcessingAfter time.Duration
}

// NewReconciler takes a ChargeQuerier, not a Charger. The reconciler asks what
// happened; it has no way to charge.
func NewReconciler(store PaymentStore, querier ChargeQuerier, logger *slog.Logger, opts ReconcilerOptions) *Reconciler
func (r *Reconciler) Run(ctx context.Context) error
func (r *Reconciler) ReconcileOnce(ctx context.Context) (int, error)
```

**Strand nothing in `processing`.** `Charge.Execute` can attempt a charge and then fail to `Settle` — a crash, a database blip, a cancelled context. The money may well have moved, and the row stays `processing`. That is precisely the state this epic exists to handle, and nothing would ever look at it: `ClaimReconcilable` takes `unknown` rows, and the `AgeCap` path to `manual_review` is only reachable through that claim. A payment could sit in `processing` forever, never reconciled, never escalated, never seen.

So the reconciler's pass begins by promoting stranded rows:

```go
// PromoteStaleProcessing moves payments left in processing for longer than
// olderThan to unknown, appending one PaymentUnknown event each. A charge was
// attempted and the outcome was never recorded, which is what unknown means.
PromoteStaleProcessing(ctx context.Context, olderThan time.Duration, limit int, buildEvent func(domain.Payment) (outbox.Event, error)) (int, error)
```

**Every non-terminal state must be reachable by a claim.** `processing` was not, which is what this promotion fixes; `reconciling` is not either, which the claim itself fixes by also taking rows left there by a pass that died. A process killed between claiming and settling, a graceful shutdown cancelling the context after the claim committed, or any `Settle` failure all leave a row in `reconciling`, and a payment that may have been charged must never be one crash away from invisible. Re-claiming such a row renews its lease rather than transitioning it, so the state machine is not bypassed.

The promotion uses the `processing -> unknown` edge the transition table already allows, so the domain needs no change, and the existing claim then handles those rows exactly like any other unknown. `StaleProcessingAfter` is wired in Task 10 from `cfg.ProviderTimeout * 2` — long enough that a charge still in flight is never promoted, short enough that a stranded row is picked up on the next pass. It is derived rather than a new environment variable, because it is not an independent knob: it only means "longer than a charge could possibly still be running".

Test it: insert a `processing` payment with `updated_at` well in the past, run one pass, and assert it ends `unknown` with one `PaymentUnknown` event. Then assert a *fresh* `processing` payment is left alone — a promotion that fires too eagerly would mark live charges unknown and send the reconciler to ask about payments still in flight.

**Event type names are shared with Task 5 now.** `PaymentSucceeded`, `PaymentFailed` and `PaymentUnknown` appear in both `charge.go` and here. Lift them into a `const` block in `app/` and use it from both — this is the second case, which is what earns the constant.

Added to `PaymentStore`:

```go
// ClaimReconcilable claims up to limit payments and returns them, oldest
// unpolled first: rows in unknown, and rows left in reconciling by a pass that
// did not finish. Claiming moves unknown to reconciling and renews the lease on
// a row already there, so a worker killed between claiming and settling does
// not strand the payment. The lease is updated_at, which is NOT NULL, stamped
// by every writer, and ordered on, so a long-stale row sorts ahead of a fresh
// arrival; last_polled_at is nullable and would make a row that was never
// polled permanently invisible to this query. Claimed rows are locked for the transaction with
// FOR UPDATE SKIP LOCKED so a second worker takes different rows rather than
// queueing; the status guard in the UPDATE is what makes a double claim
// harmless.
ClaimReconcilable(ctx context.Context, staleAfter time.Duration, limit int) ([]domain.Payment, error)
```

`ReconcileOnce` is exported so tests drive one pass deterministically instead of sleeping on a ticker. `Run` is the ticker loop and matches `services/inventory/app/sweeper.go` exactly — same shutdown shape, same error handling, same logging. Read it and follow it. A batch that fails is logged and retried next tick; it does not kill the loop.

**Per claimed payment:**

| Query outcome | Next status | Event |
|---|---|---|
| found, succeeded | `succeeded` | `PaymentSucceeded` |
| found, declined | `failed` | `PaymentFailed` |
| `ErrChargeNotFound` | `failed` | `PaymentFailed` |
| any other error | back to `unknown` | none |

A `404` from the provider is a definitive answer to the question *did you take the money?* — no. That is the one place the reconciler may conclude `failed`, and it may do so only because it asked.

Before settling, if `now - payment.CreatedAt > AgeCap`, move to `manual_review` with a `PaymentManualReviewRequired` event and do not query. A payment nobody can resolve becomes a human's problem rather than a row that is polled forever.

Each payment's settlement is its own transaction. One payment that fails to settle must not roll back the rest of the batch.

- [ ] **Step 1: Write the failing tests**

Integration, against real Postgres and a real `httptest` mock provider.

- `TestReconcileDrivesAChargedTimeoutToSucceeded` — charge with `pm_timeout_charged` and a short client timeout, assert `unknown`, run `ReconcileOnce`, assert `succeeded` and one `PaymentSucceeded` outbox row.
- `TestReconcileDrivesAnUnchargedTimeoutToFailed` — the twin, with `pm_timeout_uncharged`, ending `failed`.
- `TestReconcileNeverCharges` — after the first test's flow, assert the provider's `GET /admin/stats/{key}` reports `post_charges = 1`. The reconciler asked and did not pay.
- `TestReconcileLeavesAPaymentUnknownWhenTheProviderIsUnreachable` — point the querier at a closed server; the payment returns to `unknown`, not `failed`, and `attempt_count` advances.
- `TestReconcileMovesAnAgedPaymentToManualReview` — `AgeCap` of zero; the payment goes to `manual_review` and the provider is never queried.
- `TestRunReturnsPromptlyAfterCancellation` — `Run` returns within 500ms of cancellation.
- `TestRunSurvivesAFailingBatch` — a store error on one tick does not stop the loop.

- [ ] **Step 2: Run them and watch them fail**

- [ ] **Step 3: Write `ClaimReconcilable`, then the reconciler**

- [ ] **Step 4: Run them and watch them pass**

- [ ] **Step 5: Prove the twin discriminates**

Make the reconciler map `ErrChargeNotFound` to `succeeded`. `TestReconcileDrivesAnUnchargedTimeoutToFailed` must fail. Restore.

Then confirm the structural guarantee: try to make the reconciler call `Charge`. It will not compile, because `ChargeQuerier` has no such method. Report the compiler error verbatim — it is the evidence the post quotes.

- [ ] **Step 6: Commit**

```bash
git add services/payment/app services/payment/adapter/postgres
git commit -m "feat(payment): reconcile by asking, never by charging"
```

---

## Task 9: the HTTP adapter

**Closes:** PL-56.

**Files:**
- Create: `services/payment/adapter/http/handler.go`, `routes.go`
- Test: `services/payment/adapter/http/handler_test.go`, `routes_integration_test.go` (`//go:build integration`)

**Interfaces produced:**

```go
func NewHandler(charge *app.Charge, store app.PaymentStore) *Handler
func Register(mux *http.ServeMux, h *Handler)
```

**Routes**, registered with `httpx.Route` so both the span name and the metric route label are set:

```
POST /payments        -> 201 new, 200 replay
GET  /payments/{id}   -> 200
```

`Charge.Execute` returns `(domain.Payment, bool, error)`; the bool is true only when this call created the payment, and is what selects 201 over 200. Do not infer it from `CreatedAt` — every path returns a row with that field populated.

**Request:** `{"order_id", "amount_minor", "currency", "payment_method_id", "idempotency_key"}`
**Response:** `{"payment_id", "order_id", "status", "amount_minor", "currency", "provider_reference"}`

**The HTTP status describes the request; the body describes the payment.** A declined card is a successful request about a failed payment: `201` with `"status":"failed"`. An unknown outcome is `201` with `"status":"unknown"`. Neither is a 4xx or a 5xx. A caller that treats a non-2xx as "no charge" would be wrong about `unknown`, and this shape never puts it in that position.

Error mapping, exhaustive over `services/payment/domain/errors.go`:

| Sentinel | Status | Code |
|---|---|---|
| every validation sentinel in `domain/errors.go` | 400 | `invalid_request` |
| `ErrPaymentNotFound` | 404 | `payment_not_found` |
| `ErrIllegalTransition` | 409 | `illegal_transition` |
| anything else | 500 | `internal_error`, body never echoes the error |

Decode with `DisallowUnknownFields`, following `services/inventory/adapter/http/handler.go`.

- [ ] **Step 1: Write the failing tests**

Unit tests fake at `app.PaymentStore` and `app.Charger` and drive `mux.ServeHTTP` through the real `Register`. Never call a handler directly — Epic A shipped a defect that lived entirely in `Register`'s wiring, and it survived every per-component review because nothing exercised it.

- `TestPostPaymentReturns201WithTheCreatedPayment`
- `TestPostPaymentReturns200ForAReplayedKey`
- `TestPostPaymentReturns201WithStatusUnknownWhenTheProviderDidNotAnswer` — **assert the status code is 201 and the body status is `unknown`.** A 5xx here would tell a caller the request failed when a charge may have landed.
- `TestPostPaymentReturns201WithStatusFailedOnADecline`
- `TestPostPaymentRejectsAnUnknownField` — 400.
- `TestPostPaymentRejectsMalformedJSON` — 400, asserting a message that distinguishes a decode failure from a validation failure.
- `TestGetPaymentReturnsTheStoredPayment` and `TestGetPaymentReturns404ForAMiss`.
- `TestUnmappedErrorsDoNotLeak` — a store error yields 500 and a body that does not contain the error text.
- `TestRegisterNamesTheSpanAfterTheRoutePattern` — build the full production chain as in Task 1 and assert the span name. Mutation: swapping `httpx.Route` for `mux.Handle` must fail it.

`routes_integration_test.go` drives the registered routes against real Postgres and a real mock provider, end to end.

- [ ] **Step 2-4: Run, write, run**

- [ ] **Step 5: Prove the unknown status code test discriminates**

Make the handler return 502 when the payment status is `unknown`. `TestPostPaymentReturns201WithStatusUnknownWhenTheProviderDidNotAnswer` must fail. Restore.

- [ ] **Step 6: Commit**

```bash
git add services/payment/adapter/http
git commit -m "feat(payment): charge and read endpoints"
```

---

## Task 10: `cmd/payment`, Compose and the scrape target

**Closes:** PL-57.

**Files:**
- Create: `cmd/payment/main.go`
- Modify: `deploy/docker-compose.yml`, `deploy/prometheus.yml`

`cmd/payment/main.go` mirrors `cmd/inventory/main.go`. Read it and follow it exactly: config, logger, `slog.SetDefault`, otelx with a deferred flush registered before any later `return err`, pool, **migrations before the server listens**, routes, then the HTTP server, the outbox publisher and the reconciler under one `errgroup`.

**Require `PROVIDER_BASE_URL` here.** `config.Load` leaves it empty because `Config` is shared with services that have no provider. `main` returns an error naming the variable when it is empty, before building anything — a payment service pointed at nothing must fail at startup, not at the first charge.

**Wire the reconciler.** `app.NewReconciler(store, providerClient, logger, app.ReconcilerOptions{Interval: cfg.ReconcileInterval, AgeCap: cfg.ReconcileAgeCap, BatchSize: 50, StaleProcessingAfter: 2 * cfg.ProviderTimeout})` and `group.Go(func() error { return reconciler.Run(groupCtx) })`. A reconciler that is constructed but never started compiles, passes every test, and means unknown payments stay unknown forever.

`/healthz`, `/readyz` and `/metrics` as in the other services — `/metrics` via `mux.Handle`, not `httpx.Route`.

**Compose:** two new services, both built from the existing `deploy/Dockerfile` with `args: SERVICE: payment` and `SERVICE: mock-payment-provider`. **No new Dockerfile and no edit to the existing one** — `ARG SERVICE` already does this. If you find yourself changing it, stop and report.

- `payment` on host port `8082`, `DATABASE_DSN` pointing at the `payments` database, `PROVIDER_BASE_URL: http://mock-payment-provider:8080`, depending on postgres being healthy.
- `mock-payment-provider` on host port `8083`.
- Add `payments` to `deploy/postgres/init.sql` if it is not already created there; check before editing.

`deploy/prometheus.yml` gains a `payment` job targeting `payment:8080`. The mock provider is a test double and is not scraped.

- [ ] **Step 1: Write `cmd/payment/main.go`**
- [ ] **Step 2: Add both Compose services and the scrape target**
- [ ] **Step 3: Bring the stack up and verify it by hand**

```bash
make docker-up
curl -sS localhost:8082/healthz
curl -sS -i -X POST localhost:8082/payments -H 'Content-Type: application/json' \
  -d '{"order_id":"ord_1","amount_minor":4999,"currency":"GBP","payment_method_id":"pm_ok","idempotency_key":"k1"}'
```

Confirm: `201` with `"status":"succeeded"`; all three Prometheus targets up; `payment` in Jaeger's `/api/services`; logs carrying `"service":"payment"`. Then repeat with `pm_timeout_charged` and confirm `201` with `"status":"unknown"`, followed within a reconcile interval by `GET /payments/{id}` reporting `succeeded`. **That is the epic working end to end, by hand.** Report the actual output.

- [ ] **Step 4: Verify the metrics fix landed on a real service**

```bash
curl -s localhost:8082/metrics | grep http_server_request_duration | head -3
```

Confirm `http_route` appears as a label. This is Task 1 proven in production rather than in a unit test.

- [ ] **Step 5: Commit**

```bash
make lint && make test-race && make integration
git add cmd/payment deploy
git commit -m "feat(payment): service binary, compose services and scrape target"
```

---

## Task 11: the end-to-end proof

**Closes:** PL-58.

**Files:**
- Create: `services/payment/timeout_but_charged_test.go` (`//go:build integration`)

This is the epic's demonstration artifact and it exists because there is no `labctl` scenario. It gets its own task so it gets its own review.

`TestATimeoutThatChargedAndATimeoutThatDidNotEndOppositely` drives the **whole service** — real Postgres, real mock provider over a real `httptest.Server`, the real `Charge` use case and the real `Reconciler` — through both halves of the twin in one test, so the two paths are visibly identical up to the reconcile step:

1. Start the provider with `HangFor = 2s`. Build the store, a provider client with a **100ms** timeout, the charge use case and a reconciler.
2. Charge `pm_timeout_charged` under `key_charged`. Assert `unknown`.
3. Charge `pm_timeout_uncharged` under `key_uncharged`. Assert `unknown`.
4. Assert the two payments are **indistinguishable** at this point: same status, both with an empty `provider_reference`, and one `PaymentUnknown` outbox event each. Say so in the assertion message — this is the observation the post is built on.
5. `ReconcileOnce`.
6. Assert `key_charged` is `succeeded` with a non-empty `provider_reference`, and `key_uncharged` is `failed`.
7. Assert `GET /admin/stats` reports `post_charges = 1` for each key. **The reconciler never charged.**
8. Assert the outbox holds exactly one `PaymentSucceeded` and one `PaymentFailed`.

- [ ] **Step 1: Write it**
- [ ] **Step 2: Run it and confirm it passes**
- [ ] **Step 3: Prove it discriminates, three ways**

Each mutation applied alone, each restored with `git checkout --` before the next:

| Mutation | Expected failure |
|---|---|
| `app/charge.go` maps a provider error to `failed` | step 2 and 3 fail: status `failed`, want `unknown` |
| `app/reconcile.go` maps `ErrChargeNotFound` to `succeeded` | step 6 fails: `key_uncharged` is `succeeded`, want `failed` |
| `services/mockpay/provider.go` sleeps before recording in `pm_timeout_charged` | step 6 fails: `key_charged` is `failed`, want `succeeded` |

Report the exact output of all three. If any mutation leaves the test green, the test does not prove what it claims and you must say so plainly rather than ship it.

**Warm nothing and race nothing.** This test is deterministic: it drives one charge at a time and calls `ReconcileOnce` directly. It has no goroutines, no barrier and no ticker, so it cannot suffer the cold-pool false green that cost Epic B three separate tests. If you find yourself adding concurrency here, stop — the concurrency lesson belongs to Epic B and this test's value is that it is boring.

- [ ] **Step 4: Commit**

```bash
git add services/payment
git commit -m "test(payment): a charged timeout and an uncharged one end oppositely"
```

---

## Task 12: two posts, and the spec correction

**Closes:** PL-59. Closes the epic.

**Files:**
- Create: `docs/content/posts/a-timeout-is-not-a-failure.md`
- Create: `docs/content/posts/reconciliation-finding-out-what-actually-happened.md`
- Modify: `docs/superpowers/specs/2026-09-07-go-resilient-commerce-lab-design.md`
- Modify: `docs/content/architecture/system-topology.md`, `docs/static/diagrams/system-topology.html`

Write both from what actually happened building Tasks 1-11, not from this plan. Where the implementation diverged, say so.

**Post one — "A timeout is not a failure".** The seven fixed headings as literal `##` sections: Problem, Decision, Tradeoff, Failure mode, How I tested it, How I observed it, Run it yourself. Its spine is the rule — `failed` means the provider said so, anything else is `unknown` — and the three layers that enforce it: the absent `unknown -> failed` edge in the transition table, the `WHERE status = ANY(...)` guard that catches hand-written SQL, and the `CHECK` constraint. Quote the mutation output from Task 5 step 5.

**Post two — "Reconciliation: finding out what actually happened".** Same seven headings. Its spine is the twin: two payments identical in every observable respect, resolved to opposite terminal states by asking. Quote the Task 11 mutation table. The strongest single artifact is the compiler error from Task 8 step 5 — the reconciler cannot charge because it holds no value with a charge method, which is a stronger guarantee than a comment saying "do not charge here".

**Claims you must not make:**
- Do not claim a trace shows database or provider timing. `internal/postgres` and the provider client emit no spans of their own; per-query tracing is Epic G.
- There is no saga, no broker, no order service involvement and no inventory in this epic. The order service does not call payment until Epic D.
- Do not claim the reservation survives an unknown payment. Nothing in this epic holds a reservation; that is Epic D's invariant and Epic D's post.
- Do not state counts of tests, reviews or commits.
- Do not describe the retry behaviour as production-grade. There is one attempt and no backoff; Epic F builds that.

**The spec correction.** Section 13's epic table says Epic C demos `timeout-but-charged` and section 6 lists that scenario. Neither is true as of this epic. Update the table's Epic C demo cell to name the integration test instead, and move `timeout-but-charged` to Epic D's row, where the saga makes its full claim — "inventory never released" — demonstrable. Leave every still-true claim alone.

**The topology page.** A third and fourth service ship here. Update the components table, the database list, the publisher count, the scrape targets and the diagram to match, exactly as Epic B's final review required. Do not overstate while correcting: there is still no message broker, and no service calls another.

- [ ] **Step 1: Write both posts**
- [ ] **Step 2: Correct the spec and the topology page**
- [ ] **Step 3: Build the site and confirm both posts render under Posts with all seven headings each**
- [ ] **Step 4: Read both posts end to end as prose, out of the diff**

Check for sentences an edit left malformed, and for claims elsewhere that an edit made false. Epic A shipped a truncated sentence that three reviewers missed because all three read it as a diff, and Epic B shipped a post whose CI claim a later task silently invalidated. Also re-read the Epic B post's closing section: it describes the services that exist, and it may now be stale.

- [ ] **Step 5: Full verification and commit**

```bash
make lint && make test-race && make integration
make docker-up && make scenario NAME=duplicate-order && make scenario NAME=last-playstation && make docker-down
```

Both existing scenarios must still pass — this epic adds services to the same Compose stack and must not disturb them.

---

## Definition of done for Epic C

- `make lint`, `make test-race` and `make integration` pass.
- Both existing scenarios still pass against the live stack.
- Task 11's test has been seen failing against all three mutations in its table.
- The charge use case has been seen recording `unknown` where a mutated version records `failed`.
- The reconciler provably never charges: `post_charges = 1` after reconciliation, and the charge method does not exist on its port.
- All three Prometheus targets are up; `payment` appears in Jaeger.
- `http.route` appears as a label on `http_server_request_duration` on a running service.
- `services/payment/domain` imports only the standard library.
- `deploy/Dockerfile` is unchanged.
- Both posts are live with real captured output, and the spec no longer claims a demo this epic does not ship.
