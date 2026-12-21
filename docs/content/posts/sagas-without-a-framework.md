---
title: "Sagas without a framework"
date: 2026-12-21T09:00:00+01:00
description: "One order across three services and three databases, held together by a table, a pure function and a timer -- plus the lease, the version guard and the derived key that make a second sweeper, a crash and a status poll all harmless."
---

The [last post]({{< ref "reconciliation-finding-out-what-actually-happened" >}})
ended with three services that each did one thing correctly and knew nothing
about each other. The order service wrote an order and stopped. The inventory
service held stock for whoever asked. The payment service charged a card and,
when it could not tell whether the charge had landed, said so. Nothing turned
those three into one purchase.

This post is about the thing that does. It is written from what happened while
building it, which differs from the plan in several places, and each one is
named where it comes up.

A note on scope first. There is still no message broker. Every service still
writes its events to an outbox, and the only sink still logs them. The saga does
not consume events. It sends synchronous HTTP commands to inventory and payment
and reads their answers, and the answers are classified under names that match
the upstream event types -- `InventoryReserved`, `PaymentUnknown` and so on --
so that when Epic E adds the event transport it can hand the same values to the
same function. Nothing in this post reacts to a published event.

## Problem

An order now has to do four things, in three processes, against three databases:

1. reserve every item in inventory;
2. charge the customer through payment;
3. commit the reservations if the charge succeeded;
4. release them if anything failed definitively.

There is no transaction that spans them, and there cannot be: `orders`,
`inventory` and `payments` are separate databases, which is the point of the
lab's topology. So the process has to survive every gap between two steps. The
order service can crash after reserving and before charging. It can crash after
sending the charge and before reading the answer. A second replica can pick up
the same order while the first is still working on it. A dependency can answer
`503` for a minute and then recover.

Whatever drives the order forward has to be able to stop at any of those
points, lose all its memory, and carry on from the database alone.

## Decision

**A saga here is three things: a table, a pure function, and a timer.**

Spec section 14 has the right word for it. A saga in the original sense is a
sequence of local transactions with compensations. A component that tracks the
flow and decides the next step is a *process manager*, and that is what this
is. I keep calling it the saga because the code does.

### The table

Every order is born with a running saga, in the same transaction as the order
row itself. The row in `order_sagas` is the whole of the process's memory:

```sql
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
    ...
```

The steps are `reserve_inventory`, `start_payment`, `await_payment`,
`confirm_order` and `release_inventory`. The spec drew an `await_reservation`
step as well, waiting for an `InventoryReserved` event. It is not here: the
reservation answer is synchronous, and re-sending the reserve under its key is
both the retry and the status read, so there is nothing to wait for.

The saga's `status` -- `running`, `completed`, `compensated`, `manual_review` --
says only whether the sweeper still owns it. The business meaning lives on the
order's status, which the saga moves along the edges the order's domain already
declares. The reservation ids it holds are in a second table,
`order_saga_reservations`, one row per sku.

### The pure function

Every decision the saga makes is one function in `services/order/domain`, a
package that imports only the standard library:

```go
// Advance decides the saga's next state from the result of its current step.
func Advance(s Saga, order Status, r Result, p RetryPolicy, now time.Time) (Transition, error) {
	if s.Status != SagaRunning {
		return Transition{}, illegal(s, r)
	}
	switch r.Outcome {
	case OutcomeReserved, OutcomeReservationFailed:
		return onReservation(s, order, r, now)
	case OutcomePaymentSucceeded, OutcomePaymentFailed, OutcomePaymentUnknown, OutcomePaymentManual:
		return onPayment(s, order, r, p, now)
	case OutcomeCommitted, OutcomeCommitRefused:
		return onCommit(s, order, r)
	case OutcomeReleased:
		return onRelease(s, order, r)
	case OutcomeTransient:
		return onTransient(s, order, r, p, now)
	case OutcomeRejected:
		return onRejected(s, order, r)
	}
	return Transition{}, illegal(s, r)
}
```

It takes the saga, the order's current status, what the step's call produced,
the retry policy and the time. It returns the saga after the result and the
order edge to apply with it. It does no I/O, so it can be tested as a table and
walked exhaustively, which the [next post]({{< ref "the-compensation-you-must-not-run" >}})
is about. This is the table it implements:

| Step | Outcome | Order | Saga after |
|---|---|---|---|
| `reserve_inventory` | `Reserved` | `pending -> inventory_reserved` | step `start_payment`, holds the reservations |
| `reserve_inventory` | `ReservationFailed` | unchanged | compensate, cause `reservation_failed`, holds what was reserved before the failure |
| `start_payment`, `await_payment` | `PaymentSucceeded` | `-> payment_succeeded` | step `confirm_order` |
| `start_payment`, `await_payment` | `PaymentFailed` | `-> payment_failed` | compensate, cause `payment_declined` |
| `start_payment` | `PaymentUnknown` | `payment_pending -> awaiting_reconciliation` | step `await_payment`, due after the poll interval |
| `await_payment` | `PaymentUnknown` | unchanged | same step, retry count reset to 0, due after the poll interval |
| `start_payment`, `await_payment` | `PaymentManual` | `-> manual_review` | status `manual_review` |
| `confirm_order` | `Committed` | `payment_succeeded -> confirmed` | status `completed` |
| `confirm_order` | `CommitRefused` | `-> manual_review` | status `manual_review` |
| `release_inventory` | `Released` | `-> cancelled` | status `compensated` |
| any but `release_inventory` | `Transient` | `-> manual_review` once past the cap | retry with capped, jittered backoff |
| `release_inventory` | `Transient` | unchanged | retry, never escalates |
| any but `release_inventory` | `Rejected` | `-> manual_review` | status `manual_review` |

Anything not in the table returns `ErrIllegalSagaResult`. A `Rejected` answer
during compensation, for example, is not a row; the orchestrator maps every
release error to `Transient` before it reaches `Advance`, because a compensation
that gives up leaks stock.

Two rows changed between the plan and the code. The plan had an unknown poll at
`await_payment` leave the retry count alone. Read with the rest of the table,
that meant an occasional `503` during a long reconciliation would accumulate,
poll by poll, until a perfectly healthy wait escalated to `manual_review`. A poll
that gets an answer proves the dependency is up, so it now resets the count.

The second was found before any code existed. The backoff was written as
`Base << RetryCount`, capped at `Max`. Compensation retries without a cap, and
somewhere past thirty-odd retries that shift overflows `int64`. The delay goes
negative, `next_attempt_at` lands in the past, and a saga stuck on a failing
inventory service would hot-loop against it. The shift is now capped the same
way the outbox publisher's is:

```go
func (p RetryPolicy) backoff(retries int) time.Duration {
	return min(p.BaseBackoff<<min(retries, 16), p.MaxBackoff)
}
```

Removing the inner `min` fails the backoff test at retry count 40 with exactly
the bug it describes:

```
RetryCount 40: backoff -2025837h57m26.57309696s, want 8s
```

Jitter is applied after the cap. It is equal jitter -- half the delay fixed,
half random. Adding it in this epic was decided when the plan was reviewed:
without it, sagas that failed together on one outage would retry in lockstep.

### The timer

Something has to call `Advance`. In this epic that is a sweeper: one loop in the
order-service process that ticks, claims the sagas that are due, and steps each
one. The claim is a lease, taken in one statement:

```sql
UPDATE order_sagas
   SET next_attempt_at = now() + $1::interval, updated_at = now()
 WHERE id IN (SELECT id FROM order_sagas
               WHERE status = 'running' AND next_attempt_at <= now()
               ORDER BY next_attempt_at
               FOR UPDATE SKIP LOCKED
               LIMIT $2)
RETURNING ...
```

Claiming moves `next_attempt_at` thirty seconds into the future and commits.
Nothing holds a row lock while the saga calls inventory or payment, so a slow
HTTP call never pins a database connection. Another sweeper looking for due
sagas no longer matches this one, because it is no longer due. If the process
dies mid-step, the lease runs out and the saga becomes due again by itself.

The lease has an obvious hole: it can run out while the first sweeper is still
working. Then two sweepers run the same step. That is allowed to happen, and
two other things make it harmless. The first is the `version` guard on the
write:

```sql
UPDATE order_sagas
   SET current_step = $3, status = $4, compensation_cause = NULLIF($5, ''), last_error = $6,
       retry_count = $7, next_attempt_at = $8, step_started_at = $9,
       version = version + 1, updated_at = now()
 WHERE id = $1 AND version = $2
RETURNING version
```

`Record` writes the saga, the order transition, the reservations and any event
in one transaction, and the saga row goes first. Whoever records second finds
the version moved and gets `ErrSagaSuperseded`, which the orchestrator logs and
treats as success: someone else has already done this step.

The order matters. A slower sweeper whose saga is stale will usually also find
the order already moved, so if the order update ran first it would get
`ErrIllegalTransition` and log a fault where nothing is wrong. Checking the
version first means a superseded worker learns that it was superseded, which is
the true answer.

The second thing is the key.

### The derived key

Every command the saga sends carries an idempotency key built from the saga,
never generated:

```go
// StepKey is the idempotency key of a saga step.
func StepKey(sagaID string, step Step) string { return sagaID + ":" + string(step) }

// ItemKey is the idempotency key of a per-item saga step.
func ItemKey(sagaID string, step Step, sku string) string { return StepKey(sagaID, step) + ":" + sku }
```

Each item is reserved under `saga_id:reserve_inventory:<sku>`, and inventory
replays an earlier reservation for a key it has seen. So a retried reserve, a
reserve repeated by a second sweeper, and a reserve re-sent after a crash all
return the same reservation id.

The payment key does more. The charge is always sent under
`saga_id:start_payment`, from both payment steps:

```go
// charge sends the payment under the start_payment key from every payment
// step, so a retry or a poll never charges twice.
func (o *Orchestrator) charge(ctx context.Context, s domain.Saga, order domain.Order) (domain.Saga, domain.Result, error) {
	outcome, err := o.payments.Charge(ctx, ChargeRequest{
		OrderID: order.ID, Currency: order.Currency, PaymentMethodID: order.PaymentMethodID,
		AmountMinor: order.TotalAmount, Key: domain.StepKey(s.ID, domain.StepStartPayment),
	})
```

`POST /payments` under a key it has already seen returns the existing payment
without charging. So when the saga is parked at `await_payment` and wants to
know whether the payment has been reconciled yet, it sends the original charge
again. A lost response, a retry after a `503`, a second sweeper and a status
poll are the same request, and the saga stores no payment id at all.

Before it sends the charge, `start_payment` records the order as
`payment_pending`. A crash between the record and the charge leaves an order
that says a charge may be in flight, which is true. From `payment_pending` only a
definitive `PaymentFailed` reaches compensation.

## Tradeoff

**Durable execution would delete most of this.** Spec section 14 keeps Temporal,
Restate and DBOS in the icebox and says what they would remove: the saga table,
the sweeper, the retry bookkeeping and the state machine. In that model the
saga is ordinary sequential Go -- reserve, charge, commit -- and the engine
records each step's result and replays them after a crash. The lease, the
version guard and the timer are the engine's problem.

What it costs is a different set of things. There is another stateful system to
run, and its state is not in my Postgres, so "why is this order stuck" is
answered in the engine's UI and not by a `SELECT`. The workflow code has to be
deterministic, because it is replayed against recorded history. Changing it while
executions are in flight needs explicit versioning: Temporal's Go SDK, for
example, has a workflow fail with a nondeterminism error if the code it resumes
on no longer issues the same commands, and the fix is `workflow.GetVersion`
branches kept for as long as old executions live. None of that is a reason not
to use one. It is the reason this lab builds the thing by hand first: the
engine's guarantees are easier to judge once you have had to provide them.

**The sweeper is the only driver, and it polls.** The spec says the saga is
driven two ways, by events and by a timer. This epic ships the timer only,
because there is no event transport to drive anything. That puts a floor on
latency: in Compose the sweep interval is 250ms, so a step waits up to a quarter
of a second before anyone looks at it. On the live stack an order went from
`pending` to `confirmed` within 0.6 seconds, which is three steps and some
sweeps. When Epic E adds the event consumer, it will reuse the same `Advance`
path; the timer stays, because it covers the case where an event never arrives.

**Every outbound call is synchronous, inside the sweep.** A multi-item order
calls inventory once per item, each under a ten second command timeout, inside a
thirty second lease. A large enough order, or a large enough batch, can outlive
its lease: `ClaimDue` leases up to `SAGA_BATCH_SIZE` sagas under one lease and
steps them in turn. The derived
keys make that safe rather than impossible, and I have left it there.

**`manual_review` stops the saga and releases nothing.** A saga that escalates
leaves its reservations held, and inventory's expiry sweeper returns the stock
when they lapse. The alternative was for the saga to release on escalation,
which is wrong in exactly the case where escalation happens because nobody knows
what the payment did.

**What is not here.** There is no circuit breaker; a dependency that is down
gets retried by every saga that needs it, paced only by backoff and jitter.
Retry classification is the small table above -- `409 insufficient_stock` and a
declined payment are definitive, other `4xx` are rejected, everything else is
transient -- and nothing more. Both are Epic F's.

## Failure mode

**Two sweepers on one saga.** This is the case the lease cannot prevent, and the
test for it records the same saga twice from the same stale `before`. The
version guard is what makes the second one fail. Replacing `AND version = $2`
with `AND $2::bigint IS NOT NULL` -- a plain deletion leaves `$2` untyped and
fails with a different error, which would prove nothing -- turns both version
tests red:

```
TestRecordRefusesAStaleVersion:
  second Record err = <nil>, want ErrSagaSuperseded
TestRecordReportsSupersededBeforeAnIllegalOrderEdge:
  illegal order status transition: inventory_reserved -> inventory_reserved, want ErrSagaSuperseded
```

The second line is the ordering argument in one message. Without the version
check, the stale record got as far as the order update and failed there, with
an error that describes a transition nobody asked for. Swapping the two updates
inside `Record`, with the version check intact, produces the same line.

**A poll with its own key.** The tempting version of `charge` uses the step it
is running in: `StepKey(s.ID, s.Step)`. It reads naturally and compiles. The
first poll from `await_payment` then carries a key the payment service has never
seen, which is a new charge. The orchestrator test catches it by name:

```
charge key = "saga_1:await_payment"
```

**The claim that is not a lease.** Claiming with a plain `SELECT ... FOR UPDATE
SKIP LOCKED` in its own transaction, without moving `next_attempt_at`, looks
like the outbox publisher's claim and is wrong here, because the lock is gone
before the saga's HTTP calls start. Twenty sagas, four concurrent claimers:

```
claimed 200 ids, 12 unique, want 20 and 20
```

## How I tested it

The method has not changed since the first post: break the code on purpose and
watch the test that is supposed to notice. What this epic added is a guard that
was expected to survive its own removal, and did.

The concurrency test for the claim runs twenty sagas against four goroutines
claiming batches of five, with the pool warmed and a start barrier so the claims
really overlap. Then the guards come out one at a time:

| Mutation | Result |
|---|---|
| Drop `AND version = $2` | the two version tests fail, output above |
| Replace `AND status = ANY($3)` in the order update with `AND $3::text[] IS NOT NULL`, since deleting it leaves `$3` untyped | the trigger catches it instead: `ERROR: illegal order status transition awaiting_reconciliation -> cancelled (SQLSTATE 23514), want ErrIllegalTransition` |
| Claim with a plain `SELECT ... FOR UPDATE SKIP LOCKED`, no lease | `claimed 200 ids, 12 unique, want 20 and 20` |
| Keep the lease `UPDATE`, drop the row lock entirely | failed 3 runs of 3: `claimed 30 ids, 20 unique`, `30, 20`, `35, 20` |
| Drop `status = 'running' AND` from the claim | `claimed [saga_1], want none` |
| Drop `SKIP LOCKED` only | stayed green, 3 runs of 3 |

The last two rows are the interesting pair. `SKIP LOCKED` on its own is a
liveness device, the same correction the outbox publisher needed in the first
epic: without it, a second claimer blocks on the locked rows, and when the first
commits, Postgres re-checks the locked rows against the subquery's
`next_attempt_at <= now()` and finds them no longer due. Slower, never wrong.

The row lock is a different matter. Remove `FOR UPDATE` and the lease `UPDATE`
alone hands the same saga to more than one claimer, three runs out of three. My
reading of why is that the due-time predicate lives in the subquery, and an
`UPDATE` that waited on a row re-checks its own `WHERE` against the new row
version but not the subquery that produced the id list. I have not traced that
through the executor; the test result is the evidence, the explanation is mine.

The orchestrator is tested over fake ports, driving `Step` until the saga stops
running rather than counting calls. A superseded record has its own test, and a
`Step` that stops swallowing `ErrSagaSuperseded` fails it with the message a
real superseded worker would otherwise log as an error:

```
record payment pending: saga changed since it was read
```

Then the whole thing runs end to end in one integration test file: one Postgres
container with three databases, the real order, inventory, payment and mock
provider handlers on `httptest` servers, and the test calling the saga sweeper
and the payment reconciler itself, so nothing depends on a ticker. The rows that
are this post's business:

| Test | Order ends | Stock after |
|---|---|---|
| `TestAPaidOrderConfirmsAndCommits` | `confirmed`, saga `completed` | reservation committed |
| `TestADeclinedOrderReleasesAndCancels` | `cancelled`, saga `compensated` | reservation released, stock restored |
| `TestSecondItemOutOfStockReleasesTheFirst` | `cancelled` | the first item's reservation released |
| `TestAnUnstockedSkuCancelsTheOrder` | `cancelled` within two sweeps | nothing was held |

The third is the multi-item case. A reserve pass stops at the first item that is
out of stock and declares failure only with every earlier item held, so
compensation releases exactly those. The fourth exists because an order for a
sku that was never stocked gets the same `409 insufficient_stock` as one that
sold out, and it must cancel at once rather than retry its way into
`manual_review`.

## How I observed it

The first time the saga ran on the live stack, the order went from `pending` to
`confirmed` within 0.6 seconds, and the stock for `switch-2` went from three
available to two, with nothing left reserved.

The `order-flow` scenario does that on purpose, twice, and prints the order
statuses it saw on the way:

```console
$ go run ./cmd/labctl scenario order-flow
running scenario order-flow: a good card confirms the order and a declined card cancels it, each leaving stock consistent
pm_ok: [pending inventory_reserved payment_succeeded confirmed]
pm_decline: [pending inventory_reserved payment_failed cancelled]
PASS
trace: http://localhost:16686/search?service=order&start=1797888485783200&end=1797888727370189&limit=20
```

`payment_pending` is missing from both histories. The saga does record it, but
a charge that answers at once leaves the order there only for the length of one
HTTP call inside one step, and that is usually shorter than labctl's 100ms
polling interval.

**One step is one trace.** Each sweep steps a saga inside a `saga.advance` span
carrying `saga.id`, `order.id` and `saga.step`, and the order service's two
clients now wrap their transport with `otelhttp`, so trace context crosses into
the other services. Here is an `await_payment` advance from a
`timeout-but-charged` run, fetched from Jaeger's API:

```
order: saga.advance
  order: HTTP POST
    inventory: POST /inventory/reservations/{id}/extend
  order: HTTP POST
    payment: POST /payments
```

One poll: extend the hold, re-send the charge under the same key. The client
spans are named `HTTP POST` with no route, which is the default and not very
useful; fixing that is in Epic G's list, along with per-query database spans,
which still do not exist. The payment service's own call to the provider is
still uninstrumented, so the provider's spans land in traces of their own.

**A parked saga is visible without a trace.** The order service exports two
gauges, read from `order_sagas` on every scrape, for sagas that are `running` or
in `manual_review`. Scraped while a saga sat in `await_payment` (other labels
elided):

```
saga_active{...,saga_status="running",saga_step="await_payment"} 1
saga_oldest_step_age_seconds{...,saga_status="running",saga_step="await_payment"} 0.884126
```

The Prometheus exporter appends the unit to the age gauge only. Two things about
these are worth knowing before you alert on them. A parked saga shows as
`running`, because parked is a step, not a status. And a series vanishes when
its count drops to zero rather than reporting zero, so an alert on
`saga_active > 0` for a step goes quiet in exactly the way a recovery does. The
signal to alert on is the age: `saga_oldest_step_age_seconds` above some bound
for any step means something is not moving.

## Run it yourself

```bash
make docker-up
make scenario NAME=order-flow
```

or, with the stack up, `go run ./cmd/labctl scenario order-flow`. It stocks two
units of one sku, places a `pm_ok` order and a `pm_decline` order, waits for each
to reach `confirmed` and `cancelled`, checks after each that one unit is
available and none reserved, and exits non-zero if anything differs. It prints the Jaeger search URL for the window it ran in.

To watch the saga's row move, query it while the scenario runs:

```bash
docker compose -f deploy/docker-compose.yml exec postgres \
  psql -U lab -d orders \
  -c "SELECT order_id, current_step, status, retry_count, version FROM order_sagas;"
```

and the gauges:

```bash
curl -s localhost:8080/metrics | grep '^saga_'
```

Tear it down with `make docker-down`.

To see the version guard earn its place, change `AND version = $2` in
`services/order/adapter/postgres/saga_store.go` to `AND $2::bigint IS NOT NULL`
and run `go test -tags=integration -run TestRecord
./services/order/adapter/postgres/`. Restore it with `git checkout --
services/order/adapter/postgres/saga_store.go`.

The [next post]({{< ref "the-compensation-you-must-not-run" >}}) is about the
one row of the table this whole epic is built around: what the saga does when
the payment service says it does not know.
