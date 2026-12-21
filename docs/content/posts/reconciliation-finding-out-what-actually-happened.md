---
title: "Reconciliation: finding out what actually happened"
date: 2026-09-13T18:00:00+01:00
description: "Two payments identical in every observable respect, resolved to opposite terminal states by asking -- plus a compiler error that is a better guarantee than a comment, and one bug that came back three times in three disguises with the suite green each time."
---

The [previous post]({{< ref "a-timeout-is-not-a-failure" >}}) ended with a
payment sitting in `unknown`. That is an honest state and a useless one: the
system has correctly recorded that it does not know whether a customer was
charged, and nobody can do anything with that. Something has to go and find out.

Same scope note as before. This epic ships the `payment` service and a stateless
`mock-payment-provider`, and nothing else. There is no saga, no message broker,
no inventory and no order service involvement anywhere in this post. Nothing
here holds a reservation.

## Problem

Charge two payment methods. One of them takes the money and then stops
answering. The other stops answering without taking anything. From the payment
service's side, here is everything that can be observed about the two payments
afterwards:

```go
if charged.Status != uncharged.Status {
	t.Fatalf("charged and uncharged payments differ in status before reconciliation: %q vs %q, want identical - they must be indistinguishable", charged.Status, uncharged.Status)
}
if charged.ProviderReference != "" || uncharged.ProviderReference != "" {
	t.Fatalf("charged and uncharged payments differ in provider_reference before reconciliation: %q vs %q, want both empty - they must be indistinguishable", charged.ProviderReference, uncharged.ProviderReference)
}
```

Same status, `unknown`. Both provider references empty. One `PaymentUnknown`
event each. That is not an accident of this test's construction; it is the whole
problem, written down as an assertion so that a future change which makes the
two payments accidentally distinguishable will fail loudly rather than quietly
make the demonstration meaningless.

One of those two customers has been charged. The system cannot work out which
one by thinking harder about what it already has, because the information was
never on this side of the wire. There is exactly one party that knows, and the
only way to find out is to ask it.

## Decision

**The reconciler asks. It never charges.**

A background loop wakes on a ticker, claims a batch of payments that need
resolving, and for each one queries the provider for what it has recorded under
that payment's idempotency key. The answer maps to a terminal state:

```go
func classify(result ChargeResult, err error) (next domain.Status, eventType string, resolved bool) {
	switch {
	case err == nil && result.Definitive && result.Succeeded:
		return domain.StatusSucceeded, eventPaymentSucceeded, true
	case err == nil && result.Definitive && !result.Succeeded:
		return domain.StatusFailed, eventPaymentFailed, true
	case errors.Is(err, ErrChargeNotFound):
		return domain.StatusFailed, eventPaymentFailed, true
	default:
		return domain.StatusUnknown, "", false
	}
}
```

Three ways to learn something and one way to learn nothing. A definitive answer
settles the payment. A `404` -- the provider has no charge under this key -- is
also definitive, and it is the case the twin turns on: the money never moved, so
`failed` is now a fact rather than a guess. Anything else is the previous post's
rule applied a second time: the payment goes back to `unknown` to be asked
again, because an unreachable provider is still not a verdict.

A payment older than the age cap is escalated to `manual_review` without being
asked at all. A row nobody can resolve should become a human's problem rather
than a row polled forever.

### The reconciler cannot charge, and this is enforced by the compiler

The provider client implements two interfaces. One of them can take money:

```go
type Charger interface {
	Charge(ctx context.Context, in ChargeInput) (ChargeResult, error)
}
```

The other can only ask:

```go
// ChargeQuerier asks what happened. It cannot take money: a value typed as
// ChargeQuerier carries no Charge method to call.
type ChargeQuerier interface {
	ChargeByKey(ctx context.Context, key string) (ChargeResult, error)
}
```

The `Reconciler` struct holds a `ChargeQuerier`. Not a `Client`, not an
interface with both methods, and not a `Charger` it promises not to use. So the
statement that would cause the worst bug in this system -- a reconciler that
reacts to an unknown payment by charging it again, double-charging a customer
who already paid -- does not compile:

```
services/payment/app/reconcile.go:93:19: r.querier.Charge undefined (type ChargeQuerier has no field or method Charge)
```

That is a stronger guarantee than any comment saying "do not charge here", and
it is worth being honest about why: a comment relies on every future reader
noticing it, agreeing with it, and not being in a hurry. The type does not rely
on anyone. Go's type system is doing, once and permanently, the work that a code
review would otherwise have to do forever -- on every change to this file, by
every reviewer, for as long as the file exists.

It is also the cheapest guarantee in the epic. It cost one extra interface with
one method on it.

### The claim is a lease

`ClaimReconcilable` moves a batch of payments to `reconciling` and returns them,
oldest-touched first. Two kinds of row are candidates:

```sql
WHERE status = 'unknown'
   OR (status = 'reconciling' AND updated_at <= $2)
ORDER BY updated_at
LIMIT $1
FOR UPDATE SKIP LOCKED
```

An `unknown` payment is always a candidate. A payment already in `reconciling`
is a candidate too, once it has sat there longer than a provider round trip
could plausibly take -- because some earlier pass claimed it and never settled
it. Re-claiming such a row is a lease renewal rather than a transition: it
stamps the bookkeeping columns and leaves the status where it is. The only
status change the claim ever makes is `unknown -> reconciling`, which is one of
the two edges the domain allows out of `unknown`.

Why that second disjunct exists, and why it is keyed on `updated_at`
specifically, is most of the "Failure mode" section below.

## Tradeoff

**It is a poll, on a timer, and that is a latency floor.** The default reconcile
interval is ten seconds, so a payment that lands in `unknown` stays there for up
to that long even though the answer was available immediately. A push from the
provider -- a webhook -- would resolve it in milliseconds and would introduce a
second, differently-unreliable channel to secure, deduplicate and reconcile
against anyway. The poll is slower and it is the thing you need regardless,
because the webhook is also allowed to not arrive.

**One attempt per tick, and no backoff.** An unreachable provider means every
unresolved payment is asked again on the next tick, at the same rate, forever
until the age cap escalates it. There is no jitter, no circuit breaker and no
retry classification; that machinery is a later epic. What exists here is a
fixed interval and a cap.

**`manual_review` is an admission, not a resolution.** Escalation moves the
payment out of the polling loop and emits an event, and that is all it does.
There is no queue, no tooling and no human on the other end of it in this lab.
It is the state that says the automated system has stopped having ideas.

**The lease makes an assumption about clocks.** "Longer than a charge could
still be running" is derived from the provider timeout rather than being an
independent knob, which keeps it from drifting into a second thing to tune, but
it is still a duration standing in for a fact nobody has. The cost of getting it
wrong is bounded in a way worth saying out loud: a row reclaimed too early is
simply asked again. The reconciler reads; it does not charge. That property is
what makes the rest of the design allowed to be approximate.

## Failure mode

Most of the failures in this project so far have been bugs a test could have
caught and did not. This one is a bug that got fixed, came back, got fixed
again, came back again, and was green the whole time.

**The shape had already appeared once.** During the design review of the charge
use case, before the reconciler existed, a hole turned up: `Execute` can attempt
a charge and then fail to record the outcome -- a crash, a database blip, a
cancelled context -- leaving the row in `processing` with the money possibly
gone. The claim only took `unknown` rows, so such a payment would never be
reconciled and never escalated. The fix was `PromoteStaleProcessing`, which
moves long-stale `processing` rows to `unknown` so the existing claim can handle
them uniformly. Correct fix, wrong altitude: it addressed the instance and not
the shape. Which is why, one state along, the same thing was waiting.

### One: `reconciling` was write-only

A grep over the non-test code for `reconciling` found three things: the domain
constant, the `CHECK` constraint, and the `SET` in the claim. Nothing read one
back. A payment moved into `reconciling` and not settled in that same pass was
invisible to every query in the system, permanently:

```
after claim, status = "reconciling"; after 20 passes, still "reconciling"
```

Three routine paths reach that state. A worker killed between the claim and the
settle. A graceful shutdown where the loop's context is cancelled after the
claim has already committed. And any `Settle` failure at all, which
`ReconcileOnce` logs and skips by design so that one bad row does not abort the
batch. The second is not exotic -- it is what happens on an ordinary deploy:

```
ReconcileOnce after cancel: postgres: begin: context canceled
status after 5 healthy passes = "reconciling"
```

The age cap could not save it, and the reason is the sharpest part of this
whole bug. Escalation to `manual_review` happens inside `resolveOne`, which only
ever sees rows the claim handed it. **The safety net was only reachable through
the query that skipped the row.** A backstop behind a filter that already
excludes the case is not a backstop.

The fix was to widen the claim rather than to add a second recovery mechanism.
Two near-identical promotion paths to keep consistent is precisely the shape
that produced this bug in the first place; the claim is the natural owner of
"hand me a row that needs work". The general rule I should have had already: it
is not enough for a state to be writable and legal. **Every non-terminal state
must be reachable by a claim.**

### Two: fixing a cosmetic nit put it straight back

The same review round that raised the Critical also raised a Minor, and it was
genuinely cosmetic. When a claim picks up a payment already past the age cap,
the row is about to be escalated without ever being polled -- so stamping
`last_polled_at` and bumping `attempt_count` records a poll that did not happen.
Tidy bookkeeping. The fix made those two columns conditional, skipping them on
exactly the escalation path.

`last_polled_at` is nullable. The widened claim predicate was
`status = 'reconciling' AND last_polled_at <= cutoff`. And in SQL, `NULL <=
cutoff` is not false, it is `NULL`, which does not match.

So a row that reached `reconciling` with `last_polled_at` still unset became
permanently unselectable by the query that had just been written to rescue it.
The hole was reopened one column over, by the fix for a bookkeeping nit, on
precisely the escalation path -- the path taken by the payments that had been
stuck the longest. Seeded directly, with `last_polled_at` NULL and `updated_at`
two hours old, which is exactly the artifact the conditional stamping produces:

```
PROBE-C pass 1: status="reconciling" attempts=0 last_polled_at=<nil>
PROBE-C pass 2: status="reconciling" attempts=0 last_polled_at=<nil>
PROBE-C pass 3: status="reconciling" attempts=0 last_polled_at=<nil>
PROBE-C pass 4: status="reconciling" attempts=0 last_polled_at=<nil>
PROBE-C pass 5: status="reconciling" attempts=0 last_polled_at=<nil>
```

Against the same seed, with the predicate keyed on `updated_at` instead:

```
PROBE-C pass 1: status="failed" attempts=1 last_polled_at=2026-09-14 06:15:23.923432 +0100 WAT
```

Resolved on the first pass it is reclaimed. (`failed` rather than `succeeded`
because the probe's key was never actually charged on the provider, so the query
returns a `404` -- the twin's uncharged half, arriving deterministically.)

The conditional stamping came back out. Unconditional stamping was restored, the
escalation rule now lives in exactly one place -- `resolveOne`, which is also
where the escalation decision is actually made -- and an escalated row carries
one attempt count it did not strictly earn, on a row heading for a terminal
state that nothing reads those columns from afterwards. That is the trade, taken
deliberately: a cosmetically wrong integer in exchange for deleting the coupling
that caused the hole.

### The rule, arrived at one instance too late

> Every non-terminal state must be reachable by a claim, and the claim must key
> on a column that is `NOT NULL` and stamped by every writer.

`updated_at` qualifies and `last_polled_at` does not. Only four writing
statements touch the payments table, and the three `UPDATE`s among them all
carry `updated_at = now()` unconditionally, so the lease cannot silently stop
renewing. The second clause of that rule is the one I did not have, and it is
the one that would have prevented the reintroduction.

The property is worth checking exhaustively rather than arguing about, so it was:
one row seeded per non-terminal state, with worst-case column skew, five passes
each.

```
processing,  last_polled_at NULL                      -> manual_review   CLAIMED
unknown,     last_polled_at NULL, fresh               -> failed          CLAIMED
unknown,     stale last_polled_at                     -> failed          CLAIMED
reconciling, last_polled_at NULL                      -> failed          CLAIMED
reconciling, fresh last_polled_at / stale updated_at  -> failed          CLAIMED
reconciling, stale last_polled_at / fresh updated_at  -> reconciling     NOT CLAIMED
reconciling, aged past the cap                        -> manual_review   CLAIMED
unknown,     aged past the cap                        -> manual_review   CLAIMED
```

The one `NOT CLAIMED` row is the correct answer: that lease is live, and some
other pass is holding it. The loop closes because an unresolvable query settles
`reconciling -> unknown`, and `unknown` is claimed unconditionally with no
column dependency at all.

### Three: reachable in principle, starved in practice

The claim's `ORDER BY` was `last_polled_at NULLS FIRST`. `PromoteStaleProcessing`
never touches `last_polled_at`, so every row it promotes to `unknown` carries a
NULL there -- and `NULLS FIRST` sorts every one of those ahead of a stranded
`reconciling` row's real, ancient timestamp, no matter how ancient it is. Under
sustained load, with more freshly promoted rows per tick than the batch size,
the stranded row is a candidate on every pass and selected on none of them.

This one became a committed test rather than a probe: one `reconciling` row
abandoned two hours ago, five fresh `unknown` rows, batch size three. With the
old ordering:

```
reconcile_test.go:333: status = "reconciling", want failed: the abandoned
    reconciling row must be claimed even under a flood of fresher unknown rows
```

Ordering on `updated_at` fixes it, for the same reason it fixed the predicate:
it is the lease column, it is `NOT NULL`, and it is stamped by every writer, so
oldest-touched-first puts a long-abandoned row first and a just-claimed or
just-arrived row last. The partial index moved to `(updated_at)` with it, since
it had stopped covering the predicate and was serving it as a heap filter.

### What that sequence is actually about

The lesson is not that bugs were found. It is the shape of the sequence: one
defect, fixed once in `processing`, then back three times around `reconciling`
-- as a missing read, as a NULL comparison, and as a sort order -- and the test
suite was green every single time. Each fix was correct about the instance in
front of it. The rule that finally generalised only arrived after the second
recurrence -- and the third then showed that the rule was not sufficient on its
own, because a predicate that admits a row says nothing about whether the
ordering will ever reach it.

The one mechanism that never wobbled through any of it is the guarded `UPDATE`
from the previous post. Neutralising the lease entirely and firing six
concurrent passes at an aged row still produced exactly one claim and one
`PaymentManualReviewRequired` event, across three runs: `Settle`'s predecessor
guard refuses the second transition because the row is no longer in a status
with an edge to `manual_review`. The claim also uses `FOR UPDATE SKIP LOCKED`,
which -- as the [first post]({{< ref "why-the-boring-parts-come-first" >}})
established and the [second epic]({{< ref "the-last-playstation-problem" >}})
had to establish again -- is there so a second worker takes different rows
instead of queueing. It is a liveness device. The correctness is in the `WHERE`
clause.

## How I tested it

The demonstration is one integration test, and it is deliberately boring: real
Postgres in testcontainers, the real mock provider behind a real
`httptest.Server`, the real charge use case, the real reconciler, one charge at
a time, no goroutines, no barrier and no ticker. Everything interesting about it
is in the assertions, not the machinery.

It charges both halves of the twin with a 100ms client timeout against a 2s
hang, asserts both land `unknown` and are indistinguishable, calls
`ReconcileOnce` exactly once, and then asserts they have separated:

```go
if gotCharged.Status != domain.StatusSucceeded {
	t.Errorf("charged.Status after reconcile = %q, want succeeded", gotCharged.Status)
}
if gotUncharged.Status != domain.StatusFailed {
	t.Errorf("uncharged.Status after reconcile = %q, want failed", gotUncharged.Status)
}
```

Three mutations were applied to it, one at a time, and each one killed it.

**Mapping a provider error to `failed`** -- the previous post's bug, seen from
the end of the pipeline:

```
timeout_but_charged_test.go:122: charged.Status = "failed", want unknown
```

**Remapping `ErrChargeNotFound` to `succeeded`** -- the provider says it has no
charge under this key and the reconciler decides that means the money moved:

```
timeout_but_charged_test.go:178: uncharged.Status after reconcile = "succeeded", want failed
timeout_but_charged_test.go:198: uncharged payment has 0 PaymentFailed events, want 1
```

**Making the mock provider hang before recording instead of after** -- so the
charged half never actually lands its charge:

```
timeout_but_charged_test.go:167: charged.Status after reconcile = "failed", want succeeded
timeout_but_charged_test.go:170: charged.ProviderReference after reconcile is empty, want non-empty
timeout_but_charged_test.go:195: charged payment has 0 PaymentSucceeded events, want 1
```

That third one is the twin's own mechanism under test. The two halves differ in
exactly one respect -- whether the provider recorded the charge before it hung
-- and the mutation flips it.

**The outcome is structural, not a race.** The mock provider records before it
sleeps, and `record` takes no context, so cancelling the request cannot undo it.
Shrinking the client timeout from 100ms to 5ms -- a twentyfold margin -- still
passed. And the failure direction is safe: if the charge somehow did not land,
the charged half comes back `failed` and the test goes red. The uncharged half
is timing-independent entirely, because even a client patient enough to wait out
the whole hang gets a `503`, which is still not definitive, which is still
`unknown`.

**The never-charges claim is measured, not asserted about the code.** The mock
provider counts `POST /charges` requests per key, and it counts them at the top
of its charge path, before the already-recorded short-circuit, so the count is
POSTs received rather than charges created. The test requires `post_charges == 1`
for both keys after reconciliation. Making `ChargeByKey` fire a POST under the
same key:

```
post_charges for key_charged = 2, want 1: the reconciler must never POST /charges
```

So the guarantee is pinned twice, at two different altitudes: the compiler
refuses the method call, and a counter on the other side of the wire proves no
second charge request arrived.

**And the reconciler is load-bearing in the test.** Removing the
`ReconcileOnce` call fails 5 of the 7 post-reconcile assertions, so the negative
assertions -- the empty reference, the absent events -- are never carrying the
test on their own.

Nine of nine runs green, including `-count=3 -race`. No flake, no race output.

## How I observed it

Against the live compose stack. First the twin, by hand. Two `POST /payments`
requests that differ in one field, `payment_method_id`:

```console
$ curl -sS -i -X POST localhost:8082/payments -H 'Content-Type: application/json' \
    -d '{"order_id":"ord_2","amount_minor":2500,"currency":"GBP",
         "payment_method_id":"pm_timeout_charged","idempotency_key":"demo-charged-1"}'
HTTP/1.1 201 Created

{"payment_id":"pay_37e4fb20-50b8-40e6-a2a8-99e9eed2c142","order_id":"ord_2",
 "status":"unknown","amount_minor":2500,"currency":"GBP","provider_reference":""}

$ curl -sS -i -X POST localhost:8082/payments -H 'Content-Type: application/json' \
    -d '{"order_id":"ord_3","amount_minor":2500,"currency":"GBP",
         "payment_method_id":"pm_timeout_uncharged","idempotency_key":"demo-uncharged-1"}'
HTTP/1.1 201 Created

{"payment_id":"pay_06ccf7a5-dc8f-4000-893c-0af0370b8c6c","order_id":"ord_3",
 "status":"unknown","amount_minor":2500,"currency":"GBP","provider_reference":""}
```

Two `201`s, two `unknown`s, two empty provider references. One of those
customers has been charged £25 and the other has not, and nothing in either
response distinguishes them.

Then wait, and read them back:

```console
$ curl -sS localhost:8082/payments/pay_37e4fb20-50b8-40e6-a2a8-99e9eed2c142
{"payment_id":"pay_37e4fb20-50b8-40e6-a2a8-99e9eed2c142","order_id":"ord_2",
 "status":"succeeded","amount_minor":2500,"currency":"GBP",
 "provider_reference":"ch_bad07a31-da4b-4623-a24c-e401ebd56f57"}

$ curl -sS localhost:8082/payments/pay_06ccf7a5-dc8f-4000-893c-0af0370b8c6c
{"payment_id":"pay_06ccf7a5-dc8f-4000-893c-0af0370b8c6c","order_id":"ord_3",
 "status":"failed","amount_minor":2500,"currency":"GBP","provider_reference":""}
```

Opposite terminal states, and the succeeded one now carries the provider's own
charge id. The service's log says when each of them resolved:

```console
$ docker compose -f deploy/docker-compose.yml logs payment --no-log-prefix \
    | grep -F 'reconciled payments'
{"time":"2026-09-14T06:14:51.239060885Z","level":"INFO","msg":"reconciled payments","service":"payment","count":1}
{"time":"2026-09-14T06:15:21.240792622Z","level":"INFO","msg":"reconciled payments","service":"payment","count":1}
```

### The provider's side of the same story

This is where the two payments stop being identical, and it is the only place
they ever do. Ask the provider what it holds under each key:

```console
$ curl -sS -i localhost:8083/charges/demo-charged-1
HTTP/1.1 200 OK
{"charge_id":"ch_bad07a31-da4b-4623-a24c-e401ebd56f57","status":"succeeded"}

$ curl -sS -i localhost:8083/charges/demo-uncharged-1
HTTP/1.1 404 Not Found
{"error":{"code":"charge_not_found","message":"no charge recorded for this idempotency key"}}
```

`200` versus `404`. That single difference is the entire input to the
reconciler's decision, and it existed the whole time -- the payment service just
had no way to see it from where it was standing.

And the proof that asking is all that happened:

```console
$ curl -sS localhost:8083/admin/stats/demo-charged-1
{"post_charges":1}
$ curl -sS localhost:8083/admin/stats/demo-uncharged-1
{"post_charges":1}
```

One `POST /charges` per key, after a reconciliation that resolved both. The
reconciler read and did not write.

### The rows and the events

```console
$ psql -c "SELECT id, status, provider_reference, attempt_count FROM payments
             ORDER BY created_at;"
                    id                    |  status   |           provider_reference            | attempt_count
------------------------------------------+-----------+-----------------------------------------+---------------
 pay_bff4fe3a-0268-4720-9bb1-f35b9e3d05ee | succeeded | ch_8563071d-7028-4409-bde2-2ea5e4cb51c8 |             0
 pay_37e4fb20-50b8-40e6-a2a8-99e9eed2c142 | succeeded | ch_bad07a31-da4b-4623-a24c-e401ebd56f57 |             1
 pay_06ccf7a5-dc8f-4000-893c-0af0370b8c6c | failed    |                                         |             1
```

The first row is the `pm_ok` charge from the previous post: settled on the
request itself, never claimed, `attempt_count` still zero. The other two were
each claimed exactly once.

The outbox records the whole history rather than just the ending:

```console
$ psql -c "SELECT aggregate_id, event_type FROM outbox_events ORDER BY created_at;"
               aggregate_id               |    event_type
------------------------------------------+------------------
 pay_bff4fe3a-0268-4720-9bb1-f35b9e3d05ee | PaymentSucceeded
 pay_37e4fb20-50b8-40e6-a2a8-99e9eed2c142 | PaymentUnknown
 pay_37e4fb20-50b8-40e6-a2a8-99e9eed2c142 | PaymentSucceeded
 pay_06ccf7a5-dc8f-4000-893c-0af0370b8c6c | PaymentUnknown
 pay_06ccf7a5-dc8f-4000-893c-0af0370b8c6c | PaymentFailed
```

Five events for three payments. The two reconciled ones each emitted a
`PaymentUnknown` first and then their real outcome, which is the correct record:
the system did not know, and then it found out, and a consumer that saw only the
final event would be missing the fact that there was a window where nothing was
decided.

There is no scenario for this in `labctl`. The demonstration is the integration
test, which drives the whole thing in-process and asserts every step of it --
including the one thing no `curl` can check after the fact: that the two payments
were indistinguishable in the window before reconciliation ran.

## Run it yourself

```bash
make docker-up
```

Then fire both halves of the twin and watch them separate:

```bash
curl -sS localhost:8082/payments -H 'Content-Type: application/json' \
  -d '{"order_id":"ord_a","amount_minor":2500,"currency":"GBP",
       "payment_method_id":"pm_timeout_charged","idempotency_key":"twin-charged"}'

curl -sS localhost:8082/payments -H 'Content-Type: application/json' \
  -d '{"order_id":"ord_b","amount_minor":2500,"currency":"GBP",
       "payment_method_id":"pm_timeout_uncharged","idempotency_key":"twin-uncharged"}'
```

Both take five seconds and both answer `"status":"unknown"`. Wait ten seconds,
then fetch each `payment_id` from `GET /payments/{id}` and they will read
`succeeded` and `failed`. Ask the provider directly to see why:

```bash
curl -sS localhost:8083/charges/twin-charged
curl -sS localhost:8083/charges/twin-uncharged
curl -sS localhost:8083/admin/stats/twin-charged
```

Tear it down with `make docker-down`.

The full demonstration is one test:

```bash
go test -tags=integration -v \
  -run TestATimeoutThatChargedAndATimeoutThatDidNotEndOppositely \
  ./services/payment/
```

It needs Docker, because it starts its own Postgres. And to see the compiler
guarantee for yourself, add this line inside `resolveOne` in
`services/payment/app/reconcile.go`:

```go
_, _ = r.querier.Charge(ctx, ChargeInput{})
```

then run `go build ./services/payment/...`. Restore it with `git checkout --
services/payment/app/reconcile.go`. Of every guarantee in this epic, that is the
one it takes the most deliberate effort to remove.

Next is the saga: the order service, the inventory service and the payment
service becoming one flow with one outcome, and the invariant this post's
`unknown` state exists to serve -- that inventory is never released for a
payment whose outcome nobody knows. That is where `timeout-but-charged` becomes
a full end-to-end demonstration rather than a test. It narrows the hole the
[inventory post]({{< ref "the-last-playstation-problem" >}}) named, a
reservation quietly expiring while a payment is still unresolved, but does not
close it; [the compensation you must not run]({{< ref "the-compensation-you-must-not-run" >}})
shows the case that is left.
