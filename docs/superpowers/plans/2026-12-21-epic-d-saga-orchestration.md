# Epic D: Saga Orchestration — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The order service drives every order to `confirmed`, `cancelled` or `manual_review` through inventory and payment, and an unknown payment provably never reaches the compensation path.

**Architecture:** A process manager inside the order service. Saga state is a row in `order_sagas` in the orders database, next to the order it drives. The decision logic is one pure function in `services/order/domain` that maps (saga, order status, step result) to the next saga and order status. An app-layer orchestrator executes the current step as synchronous HTTP commands to inventory and payment under derived idempotency keys, turns each response into a step result, and records the transition in one guarded transaction with its outbox event. A timer sweeper claims due sagas with a lease and advances them.

**Tech Stack:** Go 1.27, stdlib `net/http` routing, pgx v5, goose v3, OpenTelemetry v1.46.0 (`otelhttp` transport, metric API observable gauges), testcontainers-go, Postgres 18.

**Spec:** `docs/superpowers/specs/2026-09-07-go-resilient-commerce-lab-design.md` (sections 5.1-5.4, 5.7, 5.9, 6, 7, 8, 10, 13)

**Jira:** Epic PL-10. Stories are written at kickoff, one per task below.

## Global Constraints

- Go 1.27, single module. **No new dependencies.** Everything here is already in `go.mod`, `otelhttp` included. If you reach for `go get`, stop and report.
- Stdlib `net/http` routing with Go 1.22+ method patterns. Register routes with `httpx.Route`.
- Ports are declared consumer-side in `app/`, never in the adapter. Adapters map the other service's vocabulary to the order service's at the boundary.
- `services/<name>/domain` imports only the standard library. Prove it with `go list -deps`.
- Every event accompanying a state change is written in the same transaction as that change.
- Every guarded write follows the existing shape: the legal predecessor statuses come from the domain's transition table via `PredecessorsOf`, never a hand-written list, and appear in the `UPDATE`'s `WHERE`.
- `FOR UPDATE SKIP LOCKED` is liveness only. Correctness comes from a guarded `UPDATE`. Every concurrency guard in this plan is proven by a mutation that makes a test fail; the `SKIP LOCKED` removal is expected to stay green and you report that it did.
- Idempotency keys toward other services are derived, never random: `saga_id + ":" + step`, with `":" + sku` appended for per-item steps.
- Errors wrapped `fmt.Errorf("...: %w", err)`. Short functions.
- Comments describe CURRENT behaviour only. No history, no rationale narratives, no commit references, no test or fixture counts. One short clause where a rationale is load-bearing.
- No emojis anywhere: code, comments, log or print statements, commit messages, posts.
- Tests use the standard library `testing` package only. For each test, be able to name the mutation it catches.
- Mutations are applied in the working tree and restored with `git checkout -- <path>`, never `cp` (`cp` is aliased to `cp -ipdv` here and a scripted overwrite hangs on a prompt).
- Every commit stands alone. Verify the commit, not the working tree:

  ```bash
  T=$(mktemp -d) && git archive HEAD | tar -x -C "$T" && (cd "$T" && go build ./... && go test ./...) ; rm -rf "$T"
  ```

- Never `git reset`. Host ports: order 8080, inventory 8081, payment 8082, mock provider 8083, Grafana 3300.

## Review Focus

Inputs the spec implies that are most likely to bite someone using this, each pinned by a test in the named task:

1. **An order for a sku that has never been stocked.** Inventory's guard matches zero rows and answers `409 insufficient_stock`, so the order must end `cancelled` within one sweep, not loop through retries into `manual_review`. Pinned in Task 11 (`TestAnUnstockedSkuCancelsTheOrder`).
2. **The payment service is down while a charge may be in flight.** A `503` or timeout on `POST /payments` with the order in `payment_pending` must retry and then park in `manual_review`; it must never release inventory. Pinned in Task 9 (`TestAPaymentCallThatNeverAnswersNeverReleases`).
3. **Two sweepers advance the same saga** (a lease expired mid-step). One record wins, the other is discarded without compensating or erroring, and the customer is charged once. Pinned in Task 6 (`TestRecordRefusesAStaleVersion`) and Task 9 (`TestASupersededRecordStopsTheStep`).
4. **A multi-item order whose second item is out of stock.** The first item's reservation is released and the order is cancelled. Pinned in Task 11 (`TestSecondItemOutOfStockReleasesTheFirst`).
5. **The saga crashes between recording `payment_pending` and sending the charge, or re-polls an unknown payment many times.** Every retry and poll carries the same key and the provider records one charge. Pinned in Task 11 (`post_charges = 1` assertions) and Task 13 (the scenario asserts it against the live provider).

---

## Decisions this plan makes that the spec does not fix

**Event-driven advance before a broker exists.** Inventory's and payment's result events are written to their own databases' outboxes, and until Epic E the only `outbox.Sink` logs them. In Epic D the **sweeper is the only driver**. Both commands are synchronous and both endpoints answer with the outcome, so each step converts the HTTP response into a `domain.Result` whose `Outcome` values are named exactly after the upstream event types (`InventoryReserved`, `InventoryReservationFailed`, `PaymentSucceeded`, `PaymentFailed`, `PaymentUnknown`, `PaymentManualReviewRequired`, `InventoryReservationCommitted`, `InventoryReservationReleased`). One pure function, `domain.Advance`, applies a `Result`. Epic E's consumer maps a consumed event to the same `Result` and calls the same apply path behind inbox dedupe; no saga logic changes. No exported event entry point ships in D, because nothing would call it.

Rejected:
- *Kick the saga in-process from the `POST /orders` handler.* It spawns a goroutine owned by no one that outlives the request, adds a second code path that Epic E deletes, and saves at most one sweep interval (250ms in Compose).
- *An in-process `Sink` that routes outbox events to the saga.* The order outbox holds only order events; the result events live in other processes and other databases, so there is nothing to route.
- *Polling other services' outbox tables.* Breaks database-per-service, which is what makes the saga lesson real.

Spec section 13 lists "event-driven advance" in Epic D's row. Task 14 corrects it to say D ships the event application and the timer driver, and E ships the event transport.

**Polling an unknown payment re-sends the same charge command.** `POST /payments` under an already used key returns the existing payment without charging (Epic C's `ByKey` replay). So `await_payment` re-issues `start_payment`'s exact command and key; a lost response and a status poll are the same request. The saga stores no payment id.

**Steps and statuses.** `current_step` is one of `reserve_inventory`, `start_payment`, `await_payment`, `confirm_order`, `release_inventory`. The spec's `await_reservation` is not a stored step: the reservation answer is synchronous, and re-sending the reserve under its key is both the retry and the status read. Saga `status` is `running`, `completed`, `compensated` or `manual_review`. The order's status carries the business meaning; the saga's says whether the sweeper still owns it.

**Intent before the charge.** `start_payment` first records the order as `payment_pending`, then sends the charge. A crash between the two leaves an order that says a charge may be in flight, which is true. From `payment_pending`, only a definitive `PaymentFailed` reaches compensation.

**New order edges.** `pending`, `inventory_reserved` and `payment_pending` gain an edge to `manual_review`, for a step that exhausts its retries or is rejected with a non-retryable `4xx`. Nothing else changes in the table; `awaiting_reconciliation -> cancelled` stays absent.

**Retry classification is minimal and local.** Inventory `409 insufficient_stock` and payment `failed` are definitive failures. Any other `4xx` is `Rejected` and goes straight to `manual_review`. Everything else, `5xx`, timeouts and transport errors, is `Transient`: retried with `base << retry_count` capped backoff with equal jitter (half the delay fixed, half random), then `manual_review` past `SAGA_MAX_RETRIES`. Jitter stops sagas that failed together from retrying together. Polling an unknown payment does not consume retries. `release_inventory` retries without a cap, because a compensation that gives up leaks stock; a stuck one is visible on the age gauge (Task 12). The breaker is Epic F.

**Multi-item orders.** Each item is reserved under `saga_id:reserve_inventory:<sku>`. A pass stops at the first non-success. `InventoryReservationFailed` is only declared when every earlier item in the pass is held, and compensation releases exactly those. A transient error retries the whole pass; held items replay under their keys.

**Order events.** Only the three outcomes a downstream consumer acts on: `OrderConfirmed`, `OrderCancelled`, `OrderManualReviewRequired`, payload `{order_id, saga_id, reason}`. Intermediate order statuses emit nothing, matching payment's `Create`.

**The database layer is a trigger, not a `CHECK`.** A `CHECK` constraint cannot see the old row, so it cannot express a transition. A `BEFORE UPDATE OF status` trigger checks `(OLD.status, NEW.status)` against an `order_status_edges` table seeded by the migration and raises `check_violation` (SQLSTATE `23514`). It catches hand-written SQL, which is the spec's stated purpose. A test keeps the seeded table equal to the domain's edges. Task 14 corrects the spec's wording.

**The property, stated precisely.** The spec says no path exists from `awaiting_reconciliation` to a released reservation. Taken literally that forbids releasing stock after reconciliation proves the charge failed, which is correct behaviour. The tested property is: **every transition into `release_inventory` is caused by `InventoryReservationFailed` or `PaymentFailed`; no other result, from any reachable state, starts compensation.** The state space is finite once retries are capped, so the test enumerates every reachable state exhaustively instead of sampling.

**The compile-time layer has one hole, closed at runtime.** Outside the package, `domain.FailureCause{}` (the zero value) is still constructible. `domain.Compensate` rejects it with `ErrNoCause`. The post says so.

**Inventory changes, at the source.** Commit and Release become idempotent on their own target state (committing a committed reservation returns it unchanged, with no stock change and no event); otherwise a retried `confirm_order` after a partial success would read its own earlier commit as a refusal. Inventory also gains `POST /inventory/reservations/{id}/extend` and `GET /inventory/items/{sku}`.

**Extending the TTL.** On every `await_payment` poll the saga calls extend on each held reservation, which sets `expires_at = GREATEST(expires_at, now() + RESERVATION_TTL)` only while `reserved`. An extend error is logged and changes nothing in the saga: the window is narrowed, not closed (spec 5.9).

**`manual_review` stops the saga and releases nothing.** Held reservations are left to the expiry sweeper. The saga never calls release from `manual_review`.

**Columns added to `order_sagas`.** `version` (optimistic guard for `Record`), `step_started_at` (age of the oldest saga per step), `compensation_cause` (`CHECK`ed to the two causes, non-null exactly when the step is `release_inventory`). Reservation ids live in `order_saga_reservations (saga_id, sku, reservation_id)`.

**Claiming is a lease.** `ClaimDue` pushes `next_attempt_at` forward by `SAGA_LEASE` in the claiming statement and returns the rows, so HTTP calls never run inside a transaction holding a row lock. If a lease expires mid-step, a second sweeper may run the same step; derived keys make the commands safe to repeat and the `version` guard discards the slower record.

**Outbound tracing.** The saga's inventory and payment clients use `otelhttp.NewTransport`, and each saga advance runs in a `saga.advance` span, so one trace shows a step's calls into both services. The payment service's provider client still has no outbound spans; that is Epic G's.

**Demos.** Two scenarios: `order-flow` runs both outcomes (`pm_ok` to `confirmed` with stock committed, `pm_decline` to `cancelled` with stock restored), and `timeout-but-charged`. `labctl` gains `-provider-url` to read the mock provider's charge count, and `GET /orders/{id}` gains `saga_id` so the scenario can name the charge key.

---

## The rule this epic teaches

> Compensate only on a definitive failure. A result that does not say what happened is a reason to wait, never a reason to undo.

`release_inventory` is the compensation you must not run when a charge may have landed. Four layers keep the saga from running it: the type that names why compensation is happening, the function that refuses an illegal result, the trigger that refuses an illegal order edge, and the exhaustive test that walks every reachable state.

---

## File structure

```
services/order/
  domain/order.go                     PredecessorsOf, Edges, manual_review edges   (T1)
  domain/saga.go                      Saga, Step, FailureCause, Result, Advance    (T2)
  domain/saga_property_test.go        exhaustive reachability                      (T3)
  migrations/00003_sagas.sql          order_sagas, reservations, edges, trigger    (T4)
  app/ports.go                        SagaStore, Inventory, Payments               (T5, T6, T9)
  app/create_order.go                 creates the saga with the order              (T5)
  app/orchestrator.go                 executes one step                            (T9)
  app/sweeper.go                      SagaSweeper: SweepOnce, Run                  (T10)
  adapter/postgres/store.go           CreateOrder inserts the saga                 (T5)
  adapter/postgres/saga_store.go      ClaimDue, Record                             (T6)
  adapter/postgres/saga_metrics.go    observable gauges                            (T12)
  adapter/inventory/client.go         app.Inventory over HTTP                      (T8)
  adapter/payment/client.go           app.Payments over HTTP                       (T8)
  saga_e2e_test.go                    all three services, real Postgres            (T11)

services/inventory/
  adapter/postgres/store.go           idempotent Commit/Release, Extend, GetItem   (T7)
  app/ports.go, app/manage.go         Extend, GetItem                              (T7)
  adapter/http/handler.go, routes.go  two routes                                   (T7)

internal/config/config.go             saga fields, parseInt                        (T10)
cmd/order/main.go                     wiring                                       (T10, T12)
deploy/docker-compose.yml             order env, depends_on, payment intervals     (T10)
cmd/labctl/                           order-flow, timeout-but-charged              (T13)
.github/workflows/ci.yml              two scenario lines                           (T13)
docs/content/posts/                   two posts                                    (T14)
```

---

## Task 1: order transitions grow the escalation edges and `PredecessorsOf`

**Files:**
- Modify: `services/order/domain/order.go`, `services/order/domain/order_test.go`

**Interfaces produced:**

```go
func PredecessorsOf(next Status) []Status   // fixed order, derived from transitions
func Edges() [][2]Status                     // every legal (from, to), fixed order
```

Copy the shape of `services/payment/domain/payment.go`: an `allStatuses` slice in declaration order, and `PredecessorsOf` walking `transitions` through it. `Edges` walks the same way. The table becomes:

```go
var transitions = map[Status][]Status{
	StatusPending:                {StatusInventoryReserved, StatusCancelled, StatusExpired, StatusManualReview},
	StatusInventoryReserved:      {StatusPaymentPending, StatusCancelled, StatusManualReview},
	StatusPaymentPending:         {StatusPaymentSucceeded, StatusPaymentFailed, StatusAwaitingReconciliation, StatusManualReview},
	StatusPaymentSucceeded:       {StatusConfirmed, StatusManualReview},
	StatusPaymentFailed:          {StatusCancelled},
	StatusAwaitingReconciliation: {StatusPaymentSucceeded, StatusPaymentFailed, StatusManualReview},
}
```

- [ ] **Step 1: Write the failing tests**

Add the three new edges to `TestLegalTransitions`. Add `{payment_pending, cancelled}` and `{payment_pending, inventory_reserved}` to `TestIllegalTransitions`.

`TestPredecessorsOfManualReview` asserts exactly `[pending, inventory_reserved, payment_pending, payment_succeeded, awaiting_reconciliation]` in that order. `TestPredecessorsOfCancelledExcludesEveryPaymentInDoubtState` asserts the result contains neither `payment_pending` nor `awaiting_reconciliation`. `TestPredecessorsOfPendingIsEmpty`.

`TestEdgesMatchCanTransitionTo` asserts every pair from `Edges()` satisfies `CanTransitionTo`, and that `len(Edges())` equals the sum of the table's slice lengths.

- [ ] **Step 2: Run and watch them fail**

Run: `go test ./services/order/domain/ -run 'Transition|Predecessors|Edges' -v`
Expected: FAIL, `PredecessorsOf` and `Edges` undefined.

- [ ] **Step 3: Implement**

- [ ] **Step 4: Run and watch them pass**, then confirm purity: `go list -deps ./services/order/domain` lists no path containing a dot.

- [ ] **Step 5: Prove it discriminates**

Add `StatusPaymentPending: {..., StatusCancelled}`. `TestIllegalTransitions/payment_pending_to_cancelled` and `TestPredecessorsOfCancelledExcludesEveryPaymentInDoubtState` must fail. Restore.

- [ ] **Step 6: Commit**

```bash
git add services/order/domain
git commit -m "feat(order): escalation edges to manual_review and PredecessorsOf"
```

---

## Task 2: the saga as a pure function

**Files:**
- Create: `services/order/domain/saga.go`
- Modify: `services/order/domain/errors.go`
- Test: `services/order/domain/saga_test.go`

**Interfaces produced:**

```go
type Step string       // StepReserveInventory "reserve_inventory", StepStartPayment "start_payment",
                       // StepAwaitPayment "await_payment", StepConfirmOrder "confirm_order",
                       // StepReleaseInventory "release_inventory"
type SagaStatus string // SagaRunning "running", SagaCompleted "completed",
                       // SagaCompensated "compensated", SagaManualReview "manual_review"

type FailureCause struct{ name string }
var CauseReservationFailed = FailureCause{name: "reservation_failed"}
var CausePaymentDeclined   = FailureCause{name: "payment_declined"}
func (c FailureCause) String() string
func ParseFailureCause(s string) (FailureCause, error) // "" -> zero, nil; unknown -> ErrNoCause

type HeldReservation struct{ SKU, ID string }

type Saga struct {
	ID, OrderID   string
	Step          Step
	Status        SagaStatus
	Cause         FailureCause      // zero unless Step == StepReleaseInventory
	Reservations  []HeldReservation
	RetryCount    int
	LastError     string
	NextAttemptAt time.Time
	StepStartedAt time.Time
	Version       int64
}

type Outcome string
const (
	OutcomeReserved          Outcome = "InventoryReserved"
	OutcomeReservationFailed Outcome = "InventoryReservationFailed"
	OutcomePaymentSucceeded  Outcome = "PaymentSucceeded"
	OutcomePaymentFailed     Outcome = "PaymentFailed"
	OutcomePaymentUnknown    Outcome = "PaymentUnknown"
	OutcomePaymentManual     Outcome = "PaymentManualReviewRequired"
	OutcomeCommitted         Outcome = "InventoryReservationCommitted"
	OutcomeCommitRefused     Outcome = "InventoryCommitRefused"
	OutcomeReleased          Outcome = "InventoryReservationReleased"
	OutcomeTransient         Outcome = "Transient"
	OutcomeRejected          Outcome = "Rejected"
)

type Result struct {
	Outcome      Outcome
	Reservations []HeldReservation // OutcomeReserved: all held; OutcomeReservationFailed: held before the failure
	Detail       string            // error text for Transient, Rejected and CommitRefused
}

type RetryPolicy struct {
	MaxRetries   int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	PollInterval time.Duration
	Jitter       func(time.Duration) time.Duration // applied to the capped backoff; identity in tests
}

type Transition struct {
	Saga       Saga   // the saga after the result; Version is the caller's, the store bumps it
	OrderFrom  Status // meaningful only when OrderTo != ""
	OrderTo    Status // "" when the order is unchanged
	OrderEvent string // "", "OrderConfirmed", "OrderCancelled" or "OrderManualReviewRequired"
}

func NewSaga(id, orderID string, now time.Time) Saga
func StepKey(sagaID string, step Step) string                // sagaID + ":" + step
func ItemKey(sagaID string, step Step, sku string) string    // StepKey + ":" + sku
func Compensate(s Saga, cause FailureCause, now time.Time) (Saga, error)
func BeginPayment(s Saga, order Status) (Transition, bool, error)
func Advance(s Saga, order Status, r Result, p RetryPolicy, now time.Time) (Transition, error)
```

New sentinels in `errors.go`: `ErrNoCause`, `ErrIllegalSagaResult`.

`Compensate` is the only function that produces `StepReleaseInventory`. It returns `ErrNoCause` for the zero cause. `BeginPayment` returns `(transition inventory_reserved -> payment_pending, true, nil)` when the order is `inventory_reserved`, `(zero, false, nil)` when it is already `payment_pending`, and `ErrIllegalSagaResult` otherwise or when the step is not `start_payment`.

**`Advance` is this table and nothing else.** Any (step, outcome) pair not listed returns `ErrIllegalSagaResult`. A step change sets `StepStartedAt = now`, `RetryCount = 0`, `NextAttemptAt = now`, `LastError = ""`. The order edge in every row is checked with `CanTransitionTo` and an illegal one returns `ErrIllegalTransition`.

| Step | Outcome | Order | Saga after |
|---|---|---|---|
| `reserve_inventory` | `Reserved` | `pending -> inventory_reserved` | step `start_payment`, `Reservations = r.Reservations` |
| `reserve_inventory` | `ReservationFailed` | unchanged | `Compensate(CauseReservationFailed)`, `Reservations = r.Reservations` |
| `start_payment`, `await_payment` | `PaymentSucceeded` | `-> payment_succeeded` | step `confirm_order` |
| `start_payment`, `await_payment` | `PaymentFailed` | `-> payment_failed` | `Compensate(CausePaymentDeclined)` |
| `start_payment` | `PaymentUnknown` | `payment_pending -> awaiting_reconciliation` | step `await_payment`, `NextAttemptAt = now + PollInterval` |
| `await_payment` | `PaymentUnknown` | unchanged | same step, `RetryCount` unchanged, `NextAttemptAt = now + PollInterval` |
| `start_payment`, `await_payment` | `PaymentManual` | `-> manual_review`, `OrderManualReviewRequired` | status `manual_review` |
| `confirm_order` | `Committed` | `payment_succeeded -> confirmed`, `OrderConfirmed` | status `completed` |
| `confirm_order` | `CommitRefused` | `-> manual_review`, `OrderManualReviewRequired` | status `manual_review`, `LastError = r.Detail` |
| `release_inventory` | `Released` | `-> cancelled`, `OrderCancelled` | status `compensated` |
| any but `release_inventory` | `Transient` | unchanged, or `-> manual_review` + event once `RetryCount+1 > MaxRetries` | `RetryCount+1`, `NextAttemptAt = now + Jitter(min(Base << RetryCount, Max))`, `LastError = r.Detail` |
| `release_inventory` | `Transient` | unchanged | as above, never escalates |
| any but `release_inventory` | `Rejected` | `-> manual_review`, `OrderManualReviewRequired` | status `manual_review`, `LastError = r.Detail` |

Advancing a saga whose status is not `running` returns `ErrIllegalSagaResult`.

- [ ] **Step 1: Write the failing tests**

`TestAdvance` — table-driven over every row above, asserting `Step`, `Status`, `Cause`, `OrderTo`, `OrderEvent`, `RetryCount` and `NextAttemptAt` (fixed `now`; `PollInterval = 2s`, `Base = 1s`, `Max = 8s`, `MaxRetries = 3`).

`TestAdvanceRejectsResultsOutsideTheTable` — at least: `PaymentUnknown` in `confirm_order`, `Released` in `reserve_inventory`, `Reserved` in `await_payment`, any outcome on a `completed` saga.

`TestBackoffDoublesAndCaps` — with identity `Jitter`, `RetryCount` 0..5 gives 1s, 2s, 4s, 8s, 8s, 8s.

`TestEqualJitterStaysInRange` — `EqualJitter(d)` over 1000 draws stays in `[d/2, d]` and is not constant. `EqualJitter` lives in `domain` and takes its randomness from `math/rand/v2`; `cmd/order` wires it into `RetryPolicy`.

`TestTransientPastTheCapEscalatesExceptInCompensation` — `reserve_inventory` at `RetryCount = 3` escalates; `release_inventory` at `RetryCount = 30` does not.

`TestAnUnknownPaymentNeverCompensates` — from `start_payment` with order `payment_pending` and from `await_payment` with order `awaiting_reconciliation`, apply `PaymentUnknown`, `Transient` (including past the cap) and `Rejected`; assert the step is never `release_inventory`. Failure message: an unknown payment may have charged the customer, so releasing their stock is the bug this lab exists to demonstrate.

`TestCompensateRefusesTheZeroCause`, `TestParseFailureCause` (both names round-trip; `"payment_unknown"` returns `ErrNoCause`), `TestBeginPayment` (three cases), `TestStepKeysAreDerived` (`StepKey("saga_1", StepStartPayment) == "saga_1:start_payment"`; `ItemKey("saga_1", StepReserveInventory, "switch-2") == "saga_1:reserve_inventory:switch-2"`).

- [ ] **Step 2: Run and watch them fail**

Run: `go test ./services/order/domain/ -v`
Expected: FAIL, undefined symbols.

- [ ] **Step 3: Implement `saga.go`**

One small function per outcome group, dispatched from `Advance` by a `switch r.Outcome`. Keep `Advance` itself under 30 lines.

- [ ] **Step 4: Run and watch them pass**

- [ ] **Step 5: Capture the compile-time layer**

Add to `saga_test.go` (package `domain_test`): `_ = domain.FailureCause{name: "payment_unknown"}`. Run `go vet ./services/order/domain/` and copy the compiler's exact error into your report; the post quotes it. Remove the line.

- [ ] **Step 6: Prove the runtime layer discriminates**

In `Advance`, route `start_payment` + `PaymentUnknown` to `Compensate(s, CausePaymentDeclined, now)`. It compiles: the type stops anyone *constructing* an unknown cause, not *misusing* a declined one. `TestAnUnknownPaymentNeverCompensates` and `TestAdvance` must fail. Report the output. Restore.

- [ ] **Step 7: Commit**

```bash
git add services/order/domain
git commit -m "feat(order): saga decisions as one pure function"
```

---

## Task 3: the exhaustive property test

**Files:**
- Create: `services/order/domain/saga_property_test.go`

This is the test layer of the invariant and gets its own review.

`TestNoReachableStateCompensatesWithoutADefinitiveFailure` does a breadth-first walk. A state is `(Step, Status, RetryCount, order Status)`. Start from `NewSaga` with order `pending`. From each `running` state, apply every `Outcome` with `RetryPolicy{MaxRetries: 2, ...}`, and from `start_payment` also apply `BeginPayment`. Skip pairs that return an error. Enqueue unseen successor states. For every successful edge, record `(from state, outcome, to state)`.

Assert over the recorded edges:

1. Every edge whose target step is `release_inventory` and whose source step is not, has outcome `InventoryReservationFailed` or `PaymentFailed`.
2. No edge whose source order status is `payment_pending` or `awaiting_reconciliation` enters `release_inventory` unless its outcome is `PaymentFailed`. This is the spec's sentence, stated precisely.
3. Every order status change on an edge satisfies `CanTransitionTo`.
4. Every reachable `running` state has at least one outgoing edge. A saga with nowhere to go is stuck forever.
5. `confirmed`, `cancelled` and `manual_review` are each reachable. A walk that never reaches them proves nothing.

On failure, print the offending path from the start state, not just the edge.

- [ ] **Step 1: Write it**
- [ ] **Step 2: Run it and watch it pass**

Run: `go test ./services/order/domain/ -run TestNoReachableState -v`

- [ ] **Step 3: Prove it discriminates, two ways**

Each alone, each restored with `git checkout --`:

| Mutation in `saga.go` | Expected failure |
|---|---|
| `start_payment` + `PaymentUnknown` calls `Compensate(CausePaymentDeclined)` | assertions 1 and 2, path printed |
| `Transient` past the cap in `start_payment` calls `Compensate(CausePaymentDeclined)` instead of escalating | assertion 2 |

Report both outputs. If either stays green, the walk is not reaching the states it claims to; stop and report.

- [ ] **Step 4: Commit**

```bash
git add services/order/domain/saga_property_test.go
git commit -m "test(order): no reachable saga state compensates without a definitive failure"
```

---

## Task 4: the saga tables and the transition trigger

**Files:**
- Create: `services/order/migrations/00003_sagas.sql`
- Create: `services/order/migrations/migrations_test.go` (`//go:build integration`)

```sql
-- +goose Up
CREATE TABLE order_sagas (
    id                 text        PRIMARY KEY,
    order_id           text        NOT NULL UNIQUE REFERENCES orders (id),
    current_step       text        NOT NULL,
    status             text        NOT NULL,
    compensation_cause text,
    last_error         text        NOT NULL DEFAULT '',
    retry_count        integer     NOT NULL DEFAULT 0,
    version            bigint      NOT NULL DEFAULT 0,
    next_attempt_at    timestamptz NOT NULL DEFAULT now(),
    step_started_at    timestamptz NOT NULL DEFAULT now(),
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT order_sagas_status_valid
        CHECK (status IN ('running', 'completed', 'compensated', 'manual_review')),
    CONSTRAINT order_sagas_step_valid
        CHECK (current_step IN ('reserve_inventory', 'start_payment', 'await_payment',
                                'confirm_order', 'release_inventory')),
    CONSTRAINT order_sagas_cause_valid
        CHECK (compensation_cause IN ('reservation_failed', 'payment_declined')),
    CONSTRAINT order_sagas_cause_iff_compensating
        CHECK ((compensation_cause IS NOT NULL) = (current_step = 'release_inventory'))
);

CREATE INDEX order_sagas_due ON order_sagas (next_attempt_at) WHERE status = 'running';

CREATE TABLE order_saga_reservations (
    saga_id        text NOT NULL REFERENCES order_sagas (id),
    sku            text NOT NULL,
    reservation_id text NOT NULL,
    PRIMARY KEY (saga_id, sku)
);

CREATE TABLE order_status_edges (
    from_status text NOT NULL,
    to_status   text NOT NULL,
    PRIMARY KEY (from_status, to_status)
);
-- INSERT one row per edge in domain.Edges() (Task 1).
```

Then, between `-- +goose StatementBegin` / `StatementEnd`, a plpgsql function `orders_guard_status_transition()` that, when `NEW.status IS DISTINCT FROM OLD.status` and no `order_status_edges` row matches `(OLD.status, NEW.status)`, raises `'illegal order status transition % -> %'` with `ERRCODE = 'check_violation'`; and `CREATE TRIGGER orders_status_transition BEFORE UPDATE OF status ON orders FOR EACH ROW`. The `Down` drops all of it in reverse.

- [ ] **Step 1: Write the failing tests**

`TestEdgeTableMatchesTheDomain` — migrate a `StartPostgres` pool with `migrations.FS()`, select every edge, assert the set equals `domain.Edges()` both ways.

`TestTheTriggerRefusesHandWrittenSQL` — insert an order row directly with status `awaiting_reconciliation`; `UPDATE orders SET status = 'cancelled'` must fail with SQLSTATE `23514`; status unchanged. Then `UPDATE ... SET status = 'payment_succeeded'` succeeds.

`TestACauseOnlyExistsWhileCompensating` — inserting a saga with step `await_payment` and cause `payment_declined` fails with `23514`; with step `release_inventory` and cause `payment_unknown` fails with `23514`.

- [ ] **Step 2: Run and watch them fail**

Run: `go test -tags=integration ./services/order/migrations/ -v`

- [ ] **Step 3: Write the migration**
- [ ] **Step 4: Run and watch them pass**
- [ ] **Step 5: Prove each discriminates**

Delete the `('payment_pending', 'manual_review')` seed row: `TestEdgeTableMatchesTheDomain` fails. Restore. Drop the `CREATE TRIGGER` statement: `TestTheTriggerRefusesHandWrittenSQL` fails. Restore.

- [ ] **Step 6: Commit**

```bash
git add services/order/migrations
git commit -m "feat(order): saga tables and a trigger that refuses illegal order edges"
```

---

## Task 5: creating an order creates its saga

**Files:**
- Modify: `services/order/app/ports.go`, `services/order/app/create_order.go`, `services/order/app/create_order_test.go`
- Modify: `services/order/adapter/postgres/store.go`, `services/order/adapter/postgres/store_test.go`
- Modify: `services/order/adapter/http/handler_test.go`, `services/order/adapter/http/routes_integration_test.go`, `cmd/order/main.go`

**Interfaces produced:**

```go
// OrderStore
CreateOrder(ctx context.Context, order domain.Order, saga domain.Saga, events []outbox.Event, completion *idempotency.Completion) error

func NewCreateOrder(store OrderStore, pricer Pricer, newID func() string, newSagaID func() string) *CreateOrder
```

The saga is inserted in the same transaction as the order, after the order row. `cmd/order` passes `func() string { return "saga_" + uuid.NewString() }`.

- [ ] **Step 1: Write the failing tests**

`TestCreateOrderStartsASaga` (fake): the store received a saga with step `reserve_inventory`, status `running`, its `OrderID` equal to the order's, and the id from `newSagaID`.

`TestCreateOrderWritesTheSagaAtomically` (integration): after `CreateOrder`, one `order_sagas` row exists for the order, due now. Extend `TestCreateOrderRollsBackEverythingWhenCompletionFails` to assert no saga row survives.

`TestCreateOrderRollsBackTheOrderWhenTheSagaInsertFails` (integration): create order A with saga id `saga_x`, then order B with the same saga id: the second call errors and order B, its items and its outbox row do not exist.

- [ ] **Step 2: Run and watch them fail** (`go build ./...` fails first on the signature; fix the callers listed above as part of step 3)
- [ ] **Step 3: Implement**
- [ ] **Step 4: Run and watch them pass**

Run: `go test ./services/order/... && go test -tags=integration ./services/order/adapter/...`

- [ ] **Step 5: Prove it discriminates**

Move the saga insert into its own `WithTx` after the main one: `TestCreateOrderRollsBackTheOrderWhenTheSagaInsertFails` must fail, because order B now commits without its saga. Restore.

- [ ] **Step 6: Commit**

```bash
git add services/order cmd/order
git commit -m "feat(order): every order is born with a running saga"
```

---

## Task 6: claiming and recording, with the guards proven

**Files:**
- Modify: `services/order/app/ports.go`
- Create: `services/order/adapter/postgres/saga_store.go`, `saga_store_test.go` (`//go:build integration`)

**Interfaces produced:**

```go
// app
var ErrSagaSuperseded = errors.New("saga changed since it was read")

type SagaStore interface {
	// ClaimDue leases up to limit running sagas due now and returns them with
	// their reservations, oldest next_attempt_at first.
	ClaimDue(ctx context.Context, lease time.Duration, limit int) ([]domain.Saga, error)

	// Record writes t.Saga, the order transition and events in one transaction,
	// guarded by before.Version. Returns ErrSagaSuperseded when the version
	// moved, and domain.ErrIllegalTransition when the order is not in a
	// predecessor of t.OrderTo.
	Record(ctx context.Context, before domain.Saga, t domain.Transition, events []outbox.Event) (domain.Saga, error)
}
```

```sql
-- ClaimDue
UPDATE order_sagas
   SET next_attempt_at = now() + $1::interval, updated_at = now()
 WHERE id IN (SELECT id FROM order_sagas
               WHERE status = 'running' AND next_attempt_at <= now()
               ORDER BY next_attempt_at
               FOR UPDATE SKIP LOCKED
               LIMIT $2)
RETURNING ...

-- Record, saga half
UPDATE order_sagas
   SET current_step = $3, status = $4, compensation_cause = $5, last_error = $6,
       retry_count = $7, next_attempt_at = $8, step_started_at = $9,
       version = version + 1, updated_at = now()
 WHERE id = $1 AND version = $2
RETURNING version

-- Record, order half, only when t.OrderTo != ""
UPDATE orders SET status = $2, updated_at = now()
 WHERE id = $1 AND status = ANY($3)          -- statusStrings(domain.PredecessorsOf(t.OrderTo))
```

`Record` also inserts `t.Saga.Reservations` into `order_saga_reservations` with `ON CONFLICT DO NOTHING`. Do not map the trigger's `23514` to `domain.ErrIllegalTransition`: the guard and the trigger are separate layers and each must be separately visible.

- [ ] **Step 1: Write the failing tests**

`TestClaimDueLeasesWhatItReturns` — two due sagas, one not due; claim returns the two, a second immediate claim returns none.

`TestConcurrentClaimsNeverShareASaga` — 20 due sagas, 4 goroutines claiming batches of 5 until empty; the union has 20 ids and no duplicates. Run under `-race`.

`TestRecordRefusesAStaleVersion` — load a saga, record a transition, record a different transition from the same `before`: second returns `ErrSagaSuperseded`, the row reflects only the first, and only the first's outbox event exists.

`TestRecordRefusesAnOrderNotInAPredecessor` — order `awaiting_reconciliation`, transition with `OrderTo = cancelled`: returns `domain.ErrIllegalTransition`; saga version, order status and outbox unchanged.

`TestRecordWritesSagaOrderEventAndReservationsTogether` and `TestRecordRollsBackWhenTheOutboxAppendFails` (duplicate event id).

- [ ] **Step 2: Run and watch them fail**
- [ ] **Step 3: Implement**
- [ ] **Step 4: Run and watch them pass**

Run: `go test -race -tags=integration ./services/order/adapter/postgres/ -v`

- [ ] **Step 5: Prove each guard discriminates**

Each alone, restored with `git checkout --`, output reported:

| Mutation | Expected |
|---|---|
| Drop `AND version = $2` | `TestRecordRefusesAStaleVersion` fails |
| Drop `AND status = ANY($3)` | `TestRecordRefusesAnOrderNotInAPredecessor` fails with a `23514` error instead of `ErrIllegalTransition`: the trigger caught what the guard let through |
| Claim without moving `next_attempt_at` (plain `SELECT ... FOR UPDATE SKIP LOCKED` in its own transaction) | `TestConcurrentClaimsNeverShareASaga` fails |
| Drop `SKIP LOCKED` only | expected to **stay green**: the blocked claim re-evaluates `next_attempt_at <= now()` after the first commits. Report that it did |

- [ ] **Step 6: Commit**

```bash
git add services/order/app/ports.go services/order/adapter/postgres
git commit -m "feat(order): lease-claimed sagas and version-guarded records"
```

---

## Task 7: inventory gains extend, an item read, and idempotent commit and release

**Files:**
- Modify: `services/inventory/app/ports.go`, `app/manage.go`, `adapter/postgres/store.go`, `adapter/http/handler.go`, `adapter/http/routes.go`
- Test: `services/inventory/adapter/postgres/store_test.go`, `app/manage_test.go`, `adapter/http/handler_test.go`
- Modify: `cmd/inventory/main.go` (`NewManage` takes the TTL)

**Interfaces produced:**

```go
// InventoryStore
Extend(ctx context.Context, id string, ttl time.Duration) (domain.Reservation, error)
GetItem(ctx context.Context, sku string) (domain.Item, error)   // domain.ErrItemNotFound

func NewManage(store InventoryStore, ttl time.Duration) *Manage
func (uc *Manage) Extend(ctx context.Context, id string) (domain.Reservation, error)
func (uc *Manage) GetItem(ctx context.Context, sku string) (domain.Item, error)
```

Routes: `POST /inventory/reservations/{id}/extend` (200, 404, 409 `illegal_transition`), `GET /inventory/items/{sku}` (200 with the existing `itemResponse`, 404 `item_not_found`).

```sql
UPDATE inventory_reservations
   SET expires_at = GREATEST(expires_at, now() + $2::interval), updated_at = now()
 WHERE id = $1 AND status = 'reserved'
RETURNING ...
```

Extend changes no status and appends no event. Zero rows goes through the existing `classifyMissingTransition`.

**Idempotent Commit and Release.** In `transitionReservation`'s zero-rows path, when the reservation's current status already equals `next`, return it with an unexported `errAlreadyInState`; `Commit` and `Release` then return it with `nil`, skipping the stock update and the event. Every other status still returns `ErrIllegalTransition`. Update `routes.go`'s comment to say what is now true.

- [ ] **Step 1: Write the failing tests**

`TestExtendMovesExpiryLaterAndNeverEarlier` — reservation expiring in 1h; extend with 1m leaves it at 1h; extend with 2h moves it.

`TestExtendRefusesAnExpiredReservation` — expire via `ExpireDue` after setting `expires_at` in the past; extend returns `ErrIllegalTransition` and `expires_at` is unchanged.

`TestCommittingTwiceDecrementsReservedOnce` — reserve 2, commit, commit: `reserved_quantity` drops by 2 once, one `InventoryReservationCommitted` event.

`TestReleasingTwiceCreditsAvailableOnce` — same shape for release.

`TestReleaseOnACommittedReservationReturnsIllegalTransitionAndChangesNoStock` must still pass unchanged.

Handler tests for both routes, including 404s.

- [ ] **Step 2: Run and watch them fail**
- [ ] **Step 3: Implement**
- [ ] **Step 4: Run and watch them pass**

Run: `go test ./services/inventory/... && go test -race -tags=integration ./services/inventory/...`

- [ ] **Step 5: Prove the guards discriminate**

| Mutation | Expected |
|---|---|
| Drop `AND status = 'reserved'` from extend | `TestExtendRefusesAnExpiredReservation` fails |
| The already-in-state path falls through to the stock update | `TestCommittingTwiceDecrementsReservedOnce` fails, or the `reserved_quantity >= 0` CHECK fires |

- [ ] **Step 6: Commit**

```bash
git add services/inventory cmd/inventory
git commit -m "feat(inventory): extend, item read, and commit and release safe to repeat"
```

---

## Task 8: the order service's clients for inventory and payment

**Files:**
- Modify: `services/order/app/ports.go`
- Create: `services/order/adapter/inventory/client.go`, `client_test.go`
- Create: `services/order/adapter/payment/client.go`, `client_test.go`

**Interfaces produced:**

```go
// app
var (
	ErrOutOfStock     = errors.New("insufficient stock")
	ErrCommitRefused  = errors.New("reservation no longer reserved")
	ErrRejected       = errors.New("command rejected")  // non-retryable 4xx
)

type Inventory interface {
	Reserve(ctx context.Context, orderID, sku string, quantity int, key string) (reservationID string, err error)
	Commit(ctx context.Context, reservationID string) error  // ErrCommitRefused on 409
	Release(ctx context.Context, reservationID string) error // nil on 200 and on 409
	Extend(ctx context.Context, reservationID string) error
}

type ChargeRequest struct {
	OrderID, Currency, PaymentMethodID, Key string
	AmountMinor                             int64
}

type Payments interface {
	// Charge returns one of OutcomePaymentSucceeded, OutcomePaymentFailed,
	// OutcomePaymentUnknown, OutcomePaymentManual.
	Charge(ctx context.Context, req ChargeRequest) (domain.Outcome, error)
}
```

Both clients: `NewClient(baseURL string, timeout time.Duration) *Client`, an `http.Client` with that timeout and `Transport: otelhttp.NewTransport(http.DefaultTransport)`. Read `services/payment/adapter/provider/client.go` and match its request building and error wrapping.

**Mapping, which is the deliverable of this task:**

| Response | Inventory `Reserve` | `Commit` | `Release` | Payment `Charge` |
|---|---|---|---|---|
| 200/201 | id | nil | nil | by body `status`: `succeeded` -> Succeeded; `failed` -> Failed; `unknown`, `reconciling`, `processing` -> Unknown; `manual_review` -> Manual |
| 409 `insufficient_stock` | `ErrOutOfStock` | — | — | — |
| 409 other | `ErrRejected` | `ErrCommitRefused` | nil (no longer held) | `ErrRejected` |
| other 4xx | `ErrRejected` | `ErrRejected` | `ErrRejected` | `ErrRejected` |
| 5xx, timeout, transport, bad body | wrapped error | wrapped error | wrapped error | wrapped error |

An unrecognised payment `status` is a wrapped error (transient), never a guess.

- [ ] **Step 1: Write the failing tests** — `httptest.Server` per row of the table, one test per client, table-driven. Assert the request carries the key in the body and the path for commit, release and extend.
- [ ] **Step 2: Run and watch them fail**
- [ ] **Step 3: Implement**
- [ ] **Step 4: Run and watch them pass**
- [ ] **Step 5: Prove the critical row discriminates** — map payment `unknown` to `OutcomePaymentFailed`; the table test must fail. Restore. (Task 11 shows the same mutation end to end.)
- [ ] **Step 6: Commit**

```bash
git add services/order/app/ports.go services/order/adapter/inventory services/order/adapter/payment
git commit -m "feat(order): inventory and payment clients mapping answers to saga outcomes"
```

---

## Task 9: the orchestrator executes one step

**Files:**
- Create: `services/order/app/orchestrator.go`, `orchestrator_test.go`

**Interfaces produced:**

```go
type Orchestrator struct { /* sagas SagaStore, orders OrderStore, inventory Inventory, payments Payments, policy domain.RetryPolicy, now func() time.Time, logger *slog.Logger */ }

func NewOrchestrator(sagas SagaStore, orders OrderStore, inventory Inventory, payments Payments,
	policy domain.RetryPolicy, now func() time.Time, logger *slog.Logger) *Orchestrator

// Step runs the saga's current step and records the result. A record
// refused with ErrSagaSuperseded is logged and returns nil.
func (o *Orchestrator) Step(ctx context.Context, s domain.Saga) error
```

One unexported function per step, each returning a `domain.Result`:

- `reserveAll` — for each item in order, `Reserve` under `ItemKey(s.ID, StepReserveInventory, sku)`; stop at the first error. `ErrOutOfStock` -> `ReservationFailed` with the items held so far; `ErrRejected` -> `Rejected`; other error -> `Transient`; all held -> `Reserved`.
- `startPayment` — `BeginPayment`; if it returns `true`, `Record` it first and continue from the returned saga; then `charge`.
- `awaitPayment` — `Extend` every held reservation (log errors, ignore them), then `charge`.
- `charge` — `Payments.Charge` under `StepKey(s.ID, StepStartPayment)`, from the order's total, currency and payment method. `start_payment` and `await_payment` use **the same key**.
- `commitAll` — `Commit` each held reservation; `ErrCommitRefused` -> `CommitRefused`; `ErrRejected` -> `Rejected`; other -> `Transient`.
- `releaseAll` — `Release` each held reservation; any error -> `Transient`.

Then `domain.Advance`, build the `OrderEvent` outbox event (payload `{order_id, saga_id, reason}`, reason = `LastError`) when set, and `Record`. Log every terminal transition with `saga_id`, `order_id`, `step` and `status`.

- [ ] **Step 1: Write the failing tests** (hand-written fakes; the fake store holds the order and applies records to it)

`TestAHappyOrderReachesConfirmed` — drive `Step` until the saga is not running: order `confirmed`, every reservation committed, one `OrderConfirmed` event.

`TestKeysAreDerivedAndStableAcrossRetries` — the fake payments fails once with a transient error then answers `unknown` twice then `succeeded`; every charge carried `saga_1:start_payment`; reserve carried `saga_1:reserve_inventory:<sku>`.

`TestPaymentPendingIsRecordedBeforeTheCharge` — the fake payments reads the fake store's order status at call time; it must be `payment_pending`.

`TestAPaymentCallThatNeverAnswersNeverReleases` — payments always returns a transient error; after `MaxRetries + 1` steps the order is `manual_review`, the saga is `manual_review`, and the fake inventory recorded zero `Release` calls.

`TestAwaitingPaymentExtendsEveryHeldReservation` — two items, payment `unknown` then `unknown`: two extend calls per reservation, zero releases.

`TestADeclinedPaymentReleasesThenCancels` — release called once per held reservation, order `cancelled`, one `OrderCancelled` event.

`TestASupersededRecordStopsTheStep` — the fake store returns `ErrSagaSuperseded` on the first record of `start_payment`; `Step` returns nil and payments was never called.

- [ ] **Step 2: Run and watch them fail**
- [ ] **Step 3: Implement**
- [ ] **Step 4: Run and watch them pass**

Run: `go test -race ./services/order/app/ -v`

- [ ] **Step 5: Prove it discriminates**

| Mutation | Expected |
|---|---|
| `awaitPayment` skips the extend loop | `TestAwaitingPaymentExtendsEveryHeldReservation` fails |
| `charge` uses `StepKey(s.ID, s.Step)` | `TestKeysAreDerivedAndStableAcrossRetries` fails: `await_payment` sends a new key, which would charge twice |
| `startPayment` charges before recording `payment_pending` | `TestPaymentPendingIsRecordedBeforeTheCharge` fails |

- [ ] **Step 6: Commit**

```bash
git add services/order/app
git commit -m "feat(order): orchestrator executes saga steps under derived keys"
```

---

## Task 10: the sweeper, config, and the running service

**Files:**
- Create: `services/order/app/sweeper.go`, `sweeper_test.go`
- Modify: `internal/config/config.go`, `internal/config/config_test.go`
- Modify: `cmd/order/main.go`, `deploy/docker-compose.yml`

**Interfaces produced:**

```go
type SagaSweeperOptions struct {
	Interval  time.Duration
	Lease     time.Duration
	BatchSize int
}

func NewSagaSweeper(store SagaStore, orch *Orchestrator, logger *slog.Logger, opts SagaSweeperOptions) *SagaSweeper
// SweepOnce claims one batch and steps each saga in a "saga.advance" span
// carrying saga.id, order.id and saga.step. A failing saga is logged and the
// batch continues. Returns how many sagas were stepped.
func (s *SagaSweeper) SweepOnce(ctx context.Context) (int, error)
func (s *SagaSweeper) Run(ctx context.Context) error
```

`Run` matches `inventory/app/sweeper.go`'s loop. Spans use `otel.Tracer("github.com/tunedev/go-resilient-commerce-lab/services/order")`.

**Config fields** (`parseInt` is new, shaped like `parseDuration`):

| Env | Field | Default |
|---|---|---|
| `INVENTORY_BASE_URL` | `InventoryBaseURL` | `""` (required by `cmd/order`) |
| `PAYMENT_BASE_URL` | `PaymentBaseURL` | `""` (required by `cmd/order`) |
| `SAGA_SWEEP_INTERVAL` | `SagaSweepInterval` | `1s` |
| `SAGA_LEASE` | `SagaLease` | `30s` |
| `SAGA_COMMAND_TIMEOUT` | `SagaCommandTimeout` | `10s` |
| `SAGA_MAX_RETRIES` | `SagaMaxRetries` | `5` |
| `SAGA_RETRY_BACKOFF` | `SagaRetryBackoff` | `1s` |
| `SAGA_MAX_BACKOFF` | `SagaMaxBackoff` | `30s` |
| `SAGA_POLL_INTERVAL` | `SagaPollInterval` | `2s` |

`SAGA_COMMAND_TIMEOUT` should exceed payment's `PROVIDER_TIMEOUT`; when it does not, the saga's re-send reads back a `processing` payment as `PaymentUnknown`, which is still correct.

**Compose:** `order` gets `INVENTORY_BASE_URL: http://inventory:8080`, `PAYMENT_BASE_URL: http://payment:8080`, `SAGA_SWEEP_INTERVAL: 250ms`, `SAGA_POLL_INTERVAL: 1s`, and `depends_on` `inventory` and `payment`. `payment` gets `RECONCILE_INTERVAL: 2s`.

- [ ] **Step 1: Write the failing tests** — `TestSweepOnceStepsEveryClaimedSaga` and `TestSweepOnceContinuesPastAFailingSaga` (fakes); config tests for every new field's default, override and malformed value.
- [ ] **Step 2: Run and watch them fail**
- [ ] **Step 3: Implement, then wire `cmd/order`** — fail at boot when either base URL is empty, as `cmd/payment` does for `PROVIDER_BASE_URL`; add the sweeper to the errgroup.
- [ ] **Step 4: Run and watch them pass**, then bring the stack up:

```bash
make docker-up
curl -s -XPUT localhost:8081/inventory/items/switch-2 -d '{"available_quantity":3}'
curl -s -XPOST localhost:8080/orders -H 'Idempotency-Key: smoke-1' \
  -d '{"customer_id":"c1","payment_method_id":"pm_ok","items":[{"sku":"switch-2","quantity":1}]}'
sleep 3 && curl -s localhost:8080/orders/<order_id>
```

Expected: `"status":"confirmed"`. Paste the output.

- [ ] **Step 5: Confirm the existing scenarios still pass** — `make scenario NAME=duplicate-order && make scenario NAME=last-playstation`, then `make docker-down`.
- [ ] **Step 6: Commit**

```bash
git add services/order/app internal/config cmd/order deploy/docker-compose.yml
git commit -m "feat(order): a timer sweeper drives every saga"
```

---

## Task 11: the end-to-end proof

**Files:**
- Create: `services/order/saga_e2e_test.go` (`//go:build integration`, package `order_test`)

The epic's deterministic proof: real Postgres, all three services' real use cases and HTTP handlers on `httptest.Server`s, the real mock provider, the real reconciler. No goroutines, no tickers: the test calls `SweepOnce` and `ReconcileOnce` itself, with `PollInterval = 0` and a 1ms backoff so every saga is due on the next call.

**Setup.** One `StartPostgres` container. Create `inventory` and `payments` databases with `CREATE DATABASE`, connect to each by copying the pool's `ConnConfig` with `Database` changed, and migrate each with its own `migrations.FS()`. Mock provider with `HangFor = 2s`; payment's provider client timeout `100ms`. Read `services/payment/timeout_but_charged_test.go` and reuse its helper shapes (`postCharges`, `outboxEventCount`).

A helper `sweepUntil(t, orderID, want domain.Status, maxSweeps int)` calls `SweepOnce` until the order reaches `want`, failing with the status history if it does not.

Tests:

1. `TestAPaidOrderConfirmsAndCommits` — `pm_ok`, stock 5, quantity 2: `confirmed`; `available = 3`, `reserved = 0`; reservation `committed`.
2. `TestADeclinedOrderReleasesAndCancels` — `pm_decline`: `cancelled`; `available = 5`, `reserved = 0`.
3. `TestATimeoutThatChargedConfirmsAndNeverReleases` — `pm_timeout_charged`. Sweep to `awaiting_reconciliation`. Record `expires_at`. Sweep three more times: still `awaiting_reconciliation`, reservation `reserved`, `available = 4`, `expires_at` later than recorded. `ReconcileOnce`. Sweep to `confirmed`. Assert no `InventoryReservationReleased` event ever existed in the inventory outbox and `post_charges = 1`.
4. `TestATimeoutThatDidNotChargeCancelsAfterReconciliation` — `pm_timeout_uncharged`: `awaiting_reconciliation`, reconcile, `cancelled`, `available` restored, `post_charges = 1`.
5. `TestAReservationThatExpiredWhileUnknownEndsInManualReview` — spec 5.9. `pm_timeout_charged` to `awaiting_reconciliation`; set the reservation's `expires_at` into the past by SQL and run inventory's `ExpireDue`; reconcile; sweep: order `manual_review`, payment `succeeded`, one `OrderManualReviewRequired` event. The stock came back through expiry, never through the saga.
6. `TestSecondItemOutOfStockReleasesTheFirst` — `switch-2` stock 1, `xbox-series-x` stock 0, both quantity 1: `cancelled`; `switch-2` available back to 1; the `switch-2` reservation `released`.
7. `TestAnUnstockedSkuCancelsTheOrder` — `playstation-5` with no inventory row: `cancelled` within two sweeps.

- [ ] **Step 1: Write them**
- [ ] **Step 2: Run them and confirm they pass**

Run: `go test -race -tags=integration ./services/order/ -run 'Test.*' -v`

- [ ] **Step 3: Prove they discriminate, three ways**

| Mutation | Expected |
|---|---|
| `domain.Advance` routes `start_payment` + `PaymentUnknown` to `Compensate(CausePaymentDeclined)` | test 3 fails: order `cancelled`, reservation released, customer charged |
| `adapter/payment` maps `unknown` to `OutcomePaymentFailed` | test 3 fails the same way, through the boundary instead of the core |
| `awaitPayment` skips the extend loop | test 3 fails on `expires_at` |

Report all three outputs. If any stays green, say so plainly; the test does not prove what it claims.

- [ ] **Step 4: Commit**

```bash
git add services/order/saga_e2e_test.go
git commit -m "test(order): a charged timeout confirms and its stock is never released"
```

---

## Task 12: a stuck saga is visible

**Files:**
- Create: `services/order/adapter/postgres/saga_metrics.go`, `saga_metrics_test.go` (`//go:build integration`)
- Modify: `cmd/order/main.go`

**Interfaces produced:**

```go
// RegisterSagaMetrics registers two observable gauges read from order_sagas
// on every collection.
func RegisterSagaMetrics(meter metric.Meter, pool *pgxpool.Pool) error
```

| Instrument | Kind, unit | Attributes | Value |
|---|---|---|---|
| `saga.active` | `Int64ObservableGauge`, `{saga}` | `saga.status`, `saga.step` | count of `running` and `manual_review` sagas |
| `saga.oldest_step_age` | `Float64ObservableGauge`, `s` | `saga.status`, `saga.step` | `now() - min(step_started_at)` |

One callback via `meter.RegisterCallback(fn, active, oldest)` runs one query with a 2s timeout:

```sql
SELECT status, current_step, count(*),
       extract(epoch FROM now() - min(step_started_at))
  FROM order_sagas
 WHERE status IN ('running', 'manual_review')
 GROUP BY status, current_step
```

A saga parked in `awaiting_reconciliation` shows as `saga.step = "await_payment"`; the age gauge says how long the oldest has waited. `cmd/order` calls it with `otel.Meter("github.com/tunedev/go-resilient-commerce-lab/services/order")`.

- [ ] **Step 1: Write the failing test** — `TestSagaGaugesReportParkedSagasAndTheOldestAge`: seed two `await_payment` sagas with `step_started_at` 10 minutes and 1 minute ago, one `completed`; collect through `sdkmetric.NewManualReader`; assert `saga.active{running, await_payment} = 2`, no data point for `completed`, and `saga.oldest_step_age{running, await_payment}` between 599 and 601.
- [ ] **Step 2: Run and watch it fail**
- [ ] **Step 3: Implement and wire**
- [ ] **Step 4: Run and watch it pass**
- [ ] **Step 5: Prove it discriminates** — change `min` to `max`; the age assertion fails. Restore.
- [ ] **Step 6: See it live**

```bash
make docker-up
curl -s -XPUT localhost:8081/inventory/items/switch-2 -d '{"available_quantity":3}'
curl -s -XPOST localhost:8080/orders -H 'Idempotency-Key: stuck-1' \
  -d '{"customer_id":"c1","payment_method_id":"pm_timeout_charged","items":[{"sku":"switch-2","quantity":1}]}'
sleep 6 && curl -s localhost:8080/metrics | grep '^saga_'
```

Record the **exact** exported names (the Prometheus exporter adds unit suffixes); Task 14's post quotes them, not this plan's guesses. Query the same names in Prometheus on `:9090`. `make docker-down`.

- [ ] **Step 7: Commit**

```bash
git add services/order/adapter/postgres cmd/order
git commit -m "feat(order): gauges for parked sagas and the age of the oldest"
```

---

## Task 13: the scenarios

**Files:**
- Create: `cmd/labctl/order_flow.go`, `cmd/labctl/timeout_but_charged.go`
- Modify: `cmd/labctl/main.go`, `cmd/labctl/scenario.go`, `cmd/labctl/client.go`
- Modify: `.github/workflows/ci.yml`, `Makefile` only if a target needs it

**Interfaces produced:**

```go
// environment gains providerBaseURL, flag -provider-url, env LABCTL_PROVIDER_URL,
// default http://localhost:8083.
func (c *inventoryClient) getItem(ctx context.Context, sku string) (response, error)
func (c *providerClient) postCharges(ctx context.Context, key string) (int, error)

// waitForOrderStatus polls GET /orders/{id} every 100ms until status is want
// or timeout passes, returning every distinct status it saw, in order.
func waitForOrderStatus(ctx context.Context, c *orderClient, id, want string, timeout time.Duration) ([]string, error)
```

**`order-flow`** (service `order`): set `switch-2` stock to 2. Order one with `pm_ok`: wait for `confirmed` within 15s; `available = 1`, `reserved = 0`. Order one with `pm_decline`: wait for `cancelled`; `available` still 1 and `reserved = 0`. Print both status histories.

**`timeout-but-charged`** (service `order`): set `switch-2` stock to 1. Order one with `pm_timeout_charged`. Wait for `awaiting_reconciliation` within 15s and, while there, assert `available = 0` and `reserved = 1`. Wait for `confirmed` within 30s. Assert `available = 0`, `reserved = 0`, and the provider's `post_charges` for key `<saga_id>:start_payment` is 1. Print the status history, which must include `awaiting_reconciliation`.

The provider's stats endpoint takes the charge key, so the scenario needs the saga id: `GET /orders/{id}` gains `saga_id`. `domain.Order` gains `SagaID string`, filled by `GetOrder` through a `LEFT JOIN order_sagas`; `orderResponse` gains `saga_id`.

- [ ] **Step 1: Add `saga_id` to `GET /orders/{id}`**, with an integration test on `GetOrder` and a handler test asserting the field.
- [ ] **Step 2: Write both scenarios**
- [ ] **Step 3: Run them against the stack**

```bash
make docker-up
make scenario NAME=order-flow && make scenario NAME=timeout-but-charged
make scenario NAME=duplicate-order && make scenario NAME=last-playstation
make docker-down
```

Paste all four outputs, including the trace URLs, and open one `timeout-but-charged` trace in Jaeger: a `saga.advance` span should have client spans into `inventory` and `payment` under it. Screenshot it for the post.

- [ ] **Step 4: Prove the scenario discriminates** — rebuild with `awaitPayment` releasing instead of extending (`docker compose ... up -d --build order`); `timeout-but-charged` must FAIL. Report the output. Restore and rebuild.
- [ ] **Step 5: Add both scenarios to CI** after the two existing lines.
- [ ] **Step 6: Commit**

```bash
git add cmd/labctl services/order .github/workflows/ci.yml
git commit -m "feat(labctl): order-flow and timeout-but-charged scenarios"
```

---

## Task 14: two posts, and the spec corrections

**Files:**
- Create: `docs/content/posts/sagas-without-a-framework.md`
- Create: `docs/content/posts/the-compensation-you-must-not-run.md`
- Modify: `docs/superpowers/specs/2026-09-07-go-resilient-commerce-lab-design.md`
- Modify: `docs/content/architecture/system-topology.md`, `docs/static/diagrams/system-topology.html`

Write both from what happened building Tasks 1-13, not from this plan. Where the implementation diverged, say so. Front matter matches `a-timeout-is-not-a-failure.md`.

**Post one — "Sagas without a framework".** The seven headings as literal `##` sections: Problem, Decision, Tradeoff, Failure mode, How I tested it, How I observed it, Run it yourself. Spine: a saga is a table, a pure function and a timer. Show the `Advance` table, the lease claim, the `version` guard and its mutation output from Task 6, and the derived key that makes a poll and a retry the same request. Tradeoff: name what Temporal-style durable execution would delete (spec section 14) and what it would cost. Use spec 14's vocabulary: this is a process manager. Observed: the Jaeger trace from Task 13 and the two gauges with their real names from Task 12. Run it yourself: `labctl scenario order-flow`.

**Post two — "The compensation you must not run".** Same seven headings. Spine: the four layers, each with its artifact — the compiler error from Task 2 step 5, the runtime mutation from Task 2 step 6, the trigger refusing hand-written SQL from Task 4, and the exhaustive walk's printed path from Task 3. Say plainly that the type stops constructing an unknown cause but not misusing a declined one, and that the property test is what catches the second. Failure mode: spec 5.9 as Task 11 test 5 reproduced it, with the window narrowed by extension and not closed. Run it yourself: `labctl scenario timeout-but-charged`.

**Claims you must not make:**
- No broker exists. Events still go to a sink that logs. Do not describe the saga as consuming events; it reads synchronous answers shaped like them. Epic E adds the transport.
- No breaker, no retry classification beyond the table in this plan. Epic F.
- No per-query database spans. Epic G.
- No counts of tests, reviews or commits.
- Do not say the reservation can never lapse while payment is unknown. It can; 5.9 is kept on purpose.

**Spec corrections**, leaving every still-true claim alone:
- 5.2: the three new `manual_review` edges; multi-item reservation failure releases what was held.
- 5.7 database row: a trigger raising `check_violation`, not a `CHECK` constraint. Test row: the property as Task 3 states it.
- 6: add `order-flow` to the scenario list.
- 13: Epic D ships the event application and the timer driver; Epic E's row gains "saga event consumer". Epic D's demo cell names `order-flow` and `timeout-but-charged`.

**Topology page.** The order service now calls inventory and payment. Update the components table (the "nothing calls it" sentences are now false), the `orders` database's table list, the publisher and worker counts, and the diagram. There is still no broker.

- [ ] **Step 1: Write both posts**
- [ ] **Step 2: Correct the spec and the topology page**
- [ ] **Step 3: Build the site** — `cd docs && hugo --gc --minify` — and confirm both posts render under Posts with all seven headings
- [ ] **Step 4: Read both posts end to end as prose, out of the diff**, and re-read the closing sections of the Epic C posts, which describe what does not exist yet and may now be stale.
- [ ] **Step 5: Full verification and commit**

```bash
make lint && make test-race && make integration
make docker-up
for s in duplicate-order last-playstation order-flow timeout-but-charged; do make scenario NAME=$s || break; done
make docker-down
git add docs
git commit -m "docs: sagas without a framework, and the compensation you must not run"
```

---

## Definition of done for Epic D

- `make lint`, `make test-race` and `make integration` pass.
- All four scenarios pass against the live stack, and CI runs them.
- Every mutation in Tasks 2, 3, 4, 6, 7, 9, 11 and 13 has been seen failing its test, and the `SKIP LOCKED` removal has been seen staying green; outputs are in the task reports.
- `services/order/domain` imports only the standard library.
- An unknown payment has been shown, end to end, to confirm without its stock ever being released, with one provider charge.
- `saga_*` gauges are visible on `:8080/metrics` and in Prometheus while a saga is parked.
- Both posts are live with real captured output, and the spec no longer claims what Epic D does not ship.
