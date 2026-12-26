---
title: "The compensation you must not run"
date: 2026-12-21T18:00:00+01:00
description: "Releasing stock while a charge may have landed, the four layers that refuse it -- a type, a function, a trigger and an exhaustive walk -- what each one actually catches, and the failure mode that is still there on purpose."
---

The [previous post]({{< ref "sagas-without-a-framework" >}}) built the saga: a
table, a pure function and a timer. This one is about a single row of that
function's table, and the four separate things that stop anyone from changing it.

The rule fits on one line:

> Compensate only on a definitive failure. A result that does not say what
> happened is a reason to wait, never a reason to undo.

Same scope note as before. There is no broker; the saga sends synchronous
commands and classifies the answers. Everything below happens in the order
service, deciding what to do with an answer the payment service gave it.

## Problem

The saga has reserved a console and sent the charge. The payment service answers
`201` with `"status":"unknown"`: the provider stopped responding, and nobody
knows whether the card was charged. The [Epic C posts]({{< ref "a-timeout-is-not-a-failure" >}})
were about making the payment service say that honestly instead of guessing.
Now something has to act on it.

The saga has exactly one undo: `release_inventory`, which gives the reserved
stock back. Run it here and there are two worlds. In one, the charge never
landed, and releasing was harmless. In the other, the customer has paid, the
console has gone back on the shelf, and the next buyer gets it. The order is
cancelled. The money is not.

Releasing on an unknown payment is the bug this lab exists to demonstrate, and it
is a very easy bug to write. Every one of these reads as reasonable in review:

- a timeout is an error, and an error in the payment step compensates;
- a payment step that has run out of retries compensates, because what else is
  there;
- the adapter maps a status it does not want to deal with to `failed`.

Each of them releases stock for a customer who may have paid.

## Decision

**Four layers, each catching a kind of mistake the others cannot see.** The plan
put it this way, and the code held to it: the type that names why compensation
is happening, the function that refuses an illegal result, the trigger that
refuses an illegal order edge, and the exhaustive test that walks every
reachable state. Each one comes with the output that proved it does something.

### One: the type

Compensation needs a reason, and the reason is a type with an unexported field:

```go
// FailureCause is why a saga compensates. Only the declared causes exist:
// an unknown payment has no cause, so it cannot be compensated.
type FailureCause struct{ name string }

// The compensation causes.
var (
	CauseReservationFailed = FailureCause{name: "reservation_failed"}
	CausePaymentDeclined   = FailureCause{name: "payment_declined"}
)
```

`Compensate(s, cause, now)` is the only way into `release_inventory`, and it
takes one of these. Outside the package nobody can make a third. Writing one in
the test package:

```go
var _ = domain.FailureCause{name: "payment_unknown"}
```

is a compile error:

```
saga_test.go:360:29: cannot refer to unexported field name in struct literal of type domain.FailureCause
FAIL	github.com/tunedev/go-resilient-commerce-lab/services/order/domain [build failed]
```

Go has no sum types, so this is an approximation, and it has a hole.
`domain.FailureCause{}` -- the zero value, no fields named -- compiles anywhere.
The type cannot close that, so `Compensate` does, at runtime:

```go
func Compensate(s Saga, cause FailureCause, now time.Time) (Saga, error) {
	if cause == (FailureCause{}) {
		return s, ErrNoCause
	}
```

and a test fails if that check goes. The database closes it a third time: the
column is `CHECK`ed to the two names and must be non-null exactly when the step
is `release_inventory`.

Here is the limit, plainly. **The type stops anyone constructing an unknown
cause. It does nothing to stop someone passing a declined one for a payment that
was not declined.** `Compensate(s, CausePaymentDeclined, now)` on an unknown
payment compiles, type-checks and reads like it might be right. That mistake is
the one the next three layers exist for.

### Two: the function

`Advance` decides every transition, and an unknown payment has its own branch
that never calls `Compensate`:

```go
func onUnknownPayment(s Saga, order Status, p RetryPolicy, now time.Time) (Transition, error) {
	if s.Step == StepAwaitPayment {
		s.RetryCount = 0 // a poll that answers proves the dependency is up
		s.NextAttemptAt = now.Add(p.PollInterval)
		return Transition{Saga: s}, nil
	}
	next := moveTo(s, StepAwaitPayment, now)
	next.NextAttemptAt = now.Add(p.PollInterval)
	return withOrder(next, order, StatusAwaitingReconciliation, "")
}
```

The order parks in `awaiting_reconciliation`, and the saga polls. Any result not
in the table -- a `Rejected` during compensation, a payment outcome at
`confirm_order` -- returns `ErrIllegalSagaResult`, and an order edge the domain
does not declare returns `ErrIllegalTransition`.

The test that pins this is a table of the things that must not compensate, from
both payment steps: unknown, transient, transient past the cap, and rejected.
Route `start_payment` plus `PaymentUnknown` to `Compensate(s,
CausePaymentDeclined, now)` -- the exact mistake the type cannot see -- and it
compiles, and both the transition table test and the unknown-payment walk fail:

```
--- FAIL: TestAdvance
  got  {step:release_inventory ... cause:{name:payment_declined} orderTo: ... due:0 ...}
  want {step:await_payment ... orderTo:awaiting_reconciliation ... due:2000000000 ...}
--- FAIL: TestAnUnknownPaymentNeverCompensates
  saga_test.go:300: saga compensated after unknown: an unknown payment may have charged the customer, so releasing their stock is the bug this lab exists to demonstrate
FAIL
```

### Three: the trigger

The function protects code that calls the function. Hand-written SQL does not
call it, and hand-written SQL is what gets typed during an incident. The spec
said this layer would be a `CHECK` constraint on order status transitions. It
cannot be: a `CHECK` sees only the new row, and a transition is a pair. So it is
a trigger, reading the legal edges from a table:

```sql
CREATE FUNCTION orders_guard_status_transition() RETURNS trigger AS $$
BEGIN
    IF NEW.status IS DISTINCT FROM OLD.status AND NOT EXISTS (
        SELECT 1 FROM order_status_edges
        WHERE from_status = OLD.status AND to_status = NEW.status
    ) THEN
        RAISE EXCEPTION 'illegal order status transition % -> %', OLD.status, NEW.status
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER orders_status_transition
    BEFORE UPDATE OF status ON orders
    FOR EACH ROW EXECUTE FUNCTION orders_guard_status_transition();
```

`order_status_edges` is seeded by the migration, and a test fails if it ever
differs from the domain's own edge list in either direction. There is no edge
from `awaiting_reconciliation` to `cancelled`, so an order whose payment is
unknown cannot be cancelled by anyone at a prompt. The trigger test does exactly
that -- `UPDATE orders SET status = 'cancelled'` on an
`awaiting_reconciliation` order -- and expects SQLSTATE `23514`. Drop the
`CREATE TRIGGER` and it fails:

```
illegal edge: SQLSTATE = '' (err <nil>), want 23514
```

The trigger is a real second line, not a theoretical one. The saga's own order
update carries a `status = ANY(...)` guard built from the domain's predecessor
list, and its test asks for `ErrIllegalTransition`. With that guard neutralised,
the illegal edge still did not land. What came back was the trigger:

```
err = order: transition ord_1 to cancelled: ERROR: illegal order status transition awaiting_reconciliation -> cancelled (SQLSTATE 23514), want ErrIllegalTransition
```

### Four: the walk

The three layers above each check one call. The last checks every path. `Advance`
is pure, so its whole state space can be enumerated: a breadth-first walk from
a new saga with order `pending`, applying every outcome, plus `BeginPayment` at
`start_payment`, from every running state it reaches.

The spec stated the property as "no path from `awaiting_reconciliation` to a
released reservation". Taken literally that forbids releasing stock after
reconciliation proves the charge failed, which is the correct thing to do. The
test states it precisely instead:

1. every transition into `release_inventory` is caused by
   `InventoryReservationFailed` or `PaymentFailed`;
2. no transition out of an order in `payment_pending` or
   `awaiting_reconciliation` enters `release_inventory` unless it is
   `PaymentFailed`.

It also checks that every order edge is legal, that every reachable running
state has somewhere to go, and that `confirmed`, `cancelled` and `manual_review`
are all reached, because a walk that never reaches them proves nothing.

The plan said the state space was finite once retries were capped. It is not:
compensation retries without a cap, so the retry count in `release_inventory`
grows forever and the walk would never end. The state key clamps the count at one
past the cap, which is enough to reach every decision the count can change. On
the real code:

```
saga_property_test.go:151: walk visited 46 states and 88 edges
--- PASS: TestNoReachableStateCompensatesWithoutADefinitiveFailure (0.00s)
```

Make the same mutation as before -- `start_payment` plus `PaymentUnknown`
compensates as declined -- and the walk does not just fail, it prints how to get
there from the start state:

```
saga_property_test.go:139: compensation entered from an in-flight payment without PaymentFailed
      edge: start_payment/running/retry=0/order=payment_pending --PaymentUnknown--> release_inventory/running/retry=0/order=payment_pending
      path to source:
      reserve_inventory/running/retry=0/order=pending --InventoryReserved--> start_payment/running/retry=0/order=inventory_reserved
      start_payment/running/retry=0/order=inventory_reserved --BeginPayment--> start_payment/running/retry=0/order=payment_pending
```

It goes on to list the same edge from every retry count it can be reached at,
each with its own path. The second mutation the plan specified -- a payment
step past its retry cap compensates instead of escalating -- fails too, through
two `Transient` edges to `retry=2`. The plan predicted one of the two
assertions would fire for it; both did, because the same edge is reachable with
the order still `inventory_reserved`.

## Tradeoff

**An unknown payment holds stock for as long as it stays unknown.** That is the
whole cost of the rule, and it is real: a console reserved for a payment that
never landed is a console nobody else can buy until reconciliation says so. The
reconciliation that takes a long time is not escalated for taking a long time:
polling at `await_payment` does not consume retries, because each answered poll
resets the count. Only a run of transient failures past the cap, or the payment
service itself handing the payment to manual review, moves the order to
`manual_review`.

**Only the domain is walked.** The exhaustive test covers `Advance` and
nothing else. A payment client that maps `unknown` to `failed` hands `Advance` a
definitive failure, and the walk is right to accept it. The boundary is covered
by the end-to-end test below, not by the walk.

**`manual_review` releases nothing.** When the saga escalates, held stock stays
held until inventory's expiry sweeper takes it back. A saga that released on
escalation would be running this post's forbidden compensation in every case
where it escalated because it could not find out what the payment did.

**The layers overlap, and that is the point.** The trigger and the domain both
know the edge list, and a test keeps them equal. The `CHECK` on the cause and
`Compensate`'s runtime check both refuse the zero cause. Each duplicate is there
because the other copy guards a different door: code that calls the domain, and
SQL that does not.

## Failure mode

**The reservation can still lapse while the payment is unknown.** This is
spec 5.9, and it is kept on purpose.

While the saga is parked at `await_payment`, every poll extends each held
reservation: inventory sets `expires_at` to the later of its current value and
now plus the reservation TTL, and only while the reservation is still `reserved`.
That narrows the window. It does not close it. An extend that fails is logged
and changes nothing, so if the polls stop, or the extends keep failing, for
longer than the TTL, the hold lapses with the payment still unknown.

The end-to-end test reproduces it directly. It places a `pm_timeout_charged`
order, sweeps until the order is `awaiting_reconciliation`, backdates the
reservation's `expires_at` by a minute, runs inventory's expiry, then lets the
payment reconciler and the saga carry on:

```go
s.sweepUntil(t, orderID, domain.StatusAwaitingReconciliation, 10)
held := s.reservation(t, orderID, "playstation-5")
if _, err := s.inventory.Exec(s.ctx,
	`UPDATE inventory_reservations SET expires_at = now() - interval '1 minute' WHERE id = $1`, held.ID); err != nil {
	t.Fatalf("backdate reservation: %v", err)
}
expired, err := s.stock.ExpireDue(s.ctx, 10, expiredEvent)
```

Reconciliation finds the charge. The payment is `succeeded`. The saga reaches
`confirm_order`, inventory refuses to commit an expired reservation, and the
order goes to `manual_review`:

| | After |
|---|---|
| Order | `manual_review` |
| Saga | `confirm_order`, status `manual_review` |
| Payment | `succeeded` |
| Reservation | `expired` |
| Stock | 5 available, 0 reserved |
| Events | `OrderManualReviewRequired` 1, `InventoryReservationExpired` 1, `InventoryReservationReleased` 0 |

The customer has paid and the console is back in stock. The system cannot fulfil
the order and must not quietly refund it, so it says so and stops. What it did
not do is the thing this post is about: the saga never released anything.

## How I tested it

The end-to-end file runs the real order, inventory, payment and mock provider
handlers on `httptest` servers over one Postgres container with three databases,
and the test drives the saga sweeper and the payment reconciler by hand. These
tests are about this rule:

- **`TestATimeoutThatChargedConfirmsAndNeverReleases`.** `pm_timeout_charged`:
  the order sits in `awaiting_reconciliation` for three extra sweeps with the
  stock held -- 4 available, 1 reserved -- and the reservation's `expires_at`
  moved later. Then reconciliation finds the charge and the order ends
  `confirmed` with the stock committed. Zero `InventoryReservationReleased`
  events, zero `OrderCancelled`, and the provider recorded exactly one charge.
- **`TestATimeoutThatDidNotChargeCancelsAfterReconciliation`.**
  `pm_timeout_uncharged`: identical until reconciliation, which finds no charge.
  The payment becomes `failed`, the saga compensates, the order ends `cancelled`
  with the stock back. This is the release the rule allows.
- **`TestAReservationThatExpiredWhileUnknownEndsInManualReview`.** The 5.9 case
  above.

The first two are the same observation with opposite correct endings, and that
pair is the test. Then the mutations, each applied alone. In `domain.Advance`,
`start_payment` plus `PaymentUnknown` compensates as declined:

```
saga_e2e_test.go:406: order ... did not reach awaiting_reconciliation in 10 sweeps; history [inventory_reserved payment_failed cancelled cancelled ...]
```

In the payment client, `unknown` maps to `OutcomePaymentFailed`:

```
saga_e2e_test.go:406: order ... did not reach awaiting_reconciliation in 10 sweeps; history [inventory_reserved payment_failed cancelled cancelled ...]
```

In `awaitPayment`, the extend loop is skipped:

```
saga_e2e_test.go:422: reservation expires_at = 22:27:35.071042, want later than 22:27:35.071042: polling must extend the hold
```

The first two failures are identical, and that is what makes the second one
valuable. One mistake is in the core, the other is in the adapter at the
boundary, and the walk can see only the first. A treat-unknown-as-failed bug
cancels the order either way; the end-to-end test is what catches it wherever it
is written.

**One mutation survived until the table grew a row.** The retry cap check is
`s.RetryCount <= p.MaxRetries`. Changing it to `<` -- escalate one retry early --
passed the whole domain suite the first time. There was no row with a saga at
exactly the cap. Adding one (`start_payment`, retry count 2 going to 3, still
running) made it fail:

```
got status:manual_review ... want status:running
```

An off-by-one in a retry cap is not this post's bug directly, but it is the
shape of every bug here: a test that looks complete and does not discriminate
until someone breaks the code and watches.

## How I observed it

`timeout-but-charged` is the scenario for this post, run against the live
stack:

```console
$ go run ./cmd/labctl scenario timeout-but-charged
running scenario timeout-but-charged: a charge that times out but succeeded keeps its stock held and ends confirmed, charged once
pm_timeout_charged: [pending inventory_reserved payment_pending awaiting_reconciliation payment_succeeded confirmed]
provider charges for saga_e45338a7-9694-4583-9252-6d23e4353ef7:start_payment: 1
PASS
trace: http://localhost:16686/search?service=order&start=1797888487480363&end=1797888735616808&limit=20
```

Every status on the way, including the one that matters: `payment_pending`
followed by `awaiting_reconciliation`, not `payment_failed`. While the order is
parked the scenario checks that the unit is still reserved and that the order
service's `/metrics` shows a saga in `await_payment`. At the end it asks the mock
provider how many charges it saw under the saga's `start_payment` key, and the
answer is one, after a timed-out charge and every poll that re-sent it.

While a saga was parked the gauges read:

```
saga_active{...,saga_status="running",saga_step="await_payment"} 1
saga_oldest_step_age_seconds{...,saga_status="running",saga_step="await_payment"} 0.884126
```

and one `await_payment` advance in Jaeger is the rule in five spans:

```
order: saga.advance
  order: HTTP POST
    inventory: POST /inventory/reservations/{id}/extend
  order: HTTP POST
    payment: POST /payments
```

Extend the hold, ask again under the same key. No release.

**What the forbidden compensation looks like live.** To see the scenario
discriminate, the extend call in `awaitPayment` was swapped for a release and the
order service rebuilt. The scenario failed:

```
pm_timeout_charged: [... awaiting_reconciliation payment_succeeded manual_review]
FAIL: order ... did not reach confirmed within 30s
```

The payment succeeded. The stock had already gone back. Commit was refused, and
the order ended in `manual_review` -- which is the honest ending for a system
that released stock for a customer who paid, and the one the rule exists so that
nobody has to explain.

## Run it yourself

```bash
make docker-up
make scenario NAME=timeout-but-charged
```

or `go run ./cmd/labctl scenario timeout-but-charged` with the stack up. The
payment service times out on the provider after five seconds, so the order sits
in `awaiting_reconciliation` for a few seconds before the reconciler finds the
charge. The scenario exits non-zero if the order ends anywhere but `confirmed`,
if the stock is not held while it waits, or if the provider saw any number of
charges but one.

Watch the parked saga from outside while it runs:

```bash
curl -s localhost:8080/metrics | grep '^saga_'
```

Tear it down with `make docker-down`.

To watch the walk catch the mistake the type cannot, replace the last three
lines of `onUnknownPayment` in `services/order/domain/saga.go` with:

```go
next, _ := Compensate(s, CausePaymentDeclined, now)
return Transition{Saga: next}, nil
```

and run `go test -run TestNoReachableState -v ./services/order/domain/`. It
compiles, and the walk prints the path. Restore it with `git checkout --
services/order/domain/saga.go`.

Next is the transport: an event consumer that drives the same `Advance` path,
and the inbox that makes a redelivered event change nothing.
