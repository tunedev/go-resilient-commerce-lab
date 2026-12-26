---
title: "A timeout is not a failure"
date: 2026-09-13T09:00:00+01:00
description: "The rule that `failed` means the provider said so, the three layers that enforce it, and the one-line mutation that turns a charged customer into an unpaid one."
---

The [previous post]({{< ref "the-last-playstation-problem" >}}) was about a race
the database could settle, because everything that mattered was inside one
transaction against one row. This one is about a question the database cannot
answer, because the thing that knows is on the other end of a socket that just
went quiet.

A note on scope first, because "payments" invites a bigger picture than what is
here. This epic ships two new services: `payment`, with its own database, and
`mock-payment-provider`, a stateless test double. There is no saga, no message
broker, and no inventory anywhere in this post. The order service does not call
the payment service. Nothing here holds a reservation, so the hole the previous
post named -- a reservation expiring while a payment outcome is still unknown --
is still open. Every failure described below happens inside one service talking
to one provider.

## Problem

`POST /charges` goes out. Five seconds later the client's timeout fires.

The retry problem from the [first feature post]({{< ref "idempotency-keys-making-a-retried-post-safe" >}})
looked like this from the outside, and it had a clean answer: the server knew
what happened, so move the decision to the server and let the client name the
attempt with a key. That answer does not work here, because this time *the
server does not know either*. The payment service sent a request and received
nothing. Whether the provider took the money before it stopped answering is not
a fact the payment service has access to.

Two genuinely different worlds produce the identical observation:

- the provider charged the card and then hung, so money moved;
- the provider hung and never charged anything, so no money moved.

From inside the payment service these are the same event: a write went out, a
deadline passed, no answer came back. There is no field to inspect, no header to
read, no error kind to branch on. A transport error says the transport failed.
It says nothing about what the other side did before it failed.

The reflexive move is to treat the timeout as a failure. It is one line, it
compiles, and it makes the type signatures tidy: a charge either worked or it
did not. It is also a lie in exactly the case that costs money. Record `failed`
for a charge that actually went through, and the system now believes a customer
who has been charged has not been charged. Every downstream decision -- retrying
the charge, refunding nothing, cancelling the order, emailing an apology -- is
made against a fact that is wrong.

## Decision

**`failed` means the provider told us it failed. Everything else is `unknown`.**

`unknown` is a first-class state in the payment lifecycle, not an error code and
not a variant of failure. It means: a charge was attempted and the outcome was
never learned.

The entire mapping is one function, and the thing to notice is what is not in
it:

```go
// outcome maps a provider answer to the payment's next status and the event
// type that records it. failed requires a definitive decline; every other
// shape, error included, is unknown.
func outcome(res ChargeResult, err error) (domain.Status, string) {
	if err == nil && res.Definitive && res.Succeeded {
		return domain.StatusSucceeded, eventPaymentSucceeded
	}
	if err == nil && res.Definitive && !res.Succeeded {
		return domain.StatusFailed, eventPaymentFailed
	}
	return domain.StatusUnknown, eventPaymentUnknown
}
```

There is no branch that inspects the error. `err != nil` is never tested
directly; the two definitive cases simply require `err == nil` in order to be
reachable, and everything that is not one of those two cases falls through to
`unknown`. A timeout, a `503`, an unparseable body, a status string nobody
recognises, a connection reset -- they all take the same path, because they all
say the same thing, which is nothing.

`Definitive` is the other half. It is set by the provider client and it is not a
synonym for "no error":

```go
// ChargeResult is the provider's answer. Definitive is false for every
// outcome that does not say what happened to the money.
type ChargeResult struct {
	Reference  string
	Definitive bool
	Succeeded  bool
}
```

Only a `200` carrying `succeeded` or `declined` is definitive. Everything else
returns the zero `ChargeResult` alongside a non-nil error, and the doc comment
on the port says so, so a caller knows not to read `Reference` off an error
return.

`Execute` returns no error for an unknown outcome. That is deliberate: unknown
is a recorded result, not a failed call. `POST /payments` answers `201` with
`"status":"unknown"` in the body. The status code says only whether this call
created the payment; what happened to the money is in the body.

### Three layers hold the rule

The rule is worth exactly as much as the number of ways there are to get around
it, so it is written down three times, at three different altitudes, each one
enforcing it against a different kind of mistake.

**One: the edge does not exist in the state machine.** The domain package is one
map, a handful of total functions over it, and no I/O at all; it imports only
the standard library, which `go list -deps` confirms:

```go
// transitions is the complete set of legal edges. A status absent as a key is
// terminal. There is no edge from unknown to succeeded or to failed: a
// payment whose outcome is unknown must be reconciled against the provider,
// or handed to a human, before it can be called settled either way.
var transitions = map[Status][]Status{
	StatusProcessing:  {StatusSucceeded, StatusFailed, StatusUnknown},
	StatusUnknown:     {StatusReconciling, StatusManualReview},
	StatusReconciling: {StatusSucceeded, StatusFailed, StatusUnknown, StatusManualReview},
}
```

`unknown` has two exits and neither is a verdict. You may go and ask
(`reconciling`), or you may hand it to a human (`manual_review`). You may not
decide. `succeeded`, `failed` and `manual_review` are absent as keys, which is
how they are terminal: not by a check, but by having no row.

**Two: the guard is in the `WHERE` clause.** The domain map protects code that
consults the domain map. Hand-written SQL does not, and hand-written SQL is the
thing most likely to be written in a hurry during an incident. So every
settlement carries its own precondition:

```go
const update = `
UPDATE payments
   SET status = $2, provider_reference = $3, updated_at = now()
 WHERE id = $1 AND status = ANY($4)
RETURNING id, order_id, provider_reference, idempotency_key, amount_minor,
          currency, status, attempt_count, last_polled_at, created_at, updated_at`
```

`$4` is `domain.PredecessorsOf(next)`. Zero rows affected then means one of two
things -- the payment does not exist, or it is in a status with no edge to
`next` -- and a second query inside the same transaction distinguishes them so
the caller gets `ErrPaymentNotFound` or `ErrIllegalTransition` rather than a
silent no-op.

`PredecessorsOf` is the part that took a correction. The adapter originally held
its own `legalPredecessors` map, hand-copied from the domain's. That is the
usual duplication complaint with a sharper point on it: the database guard
exists precisely to catch what the Go layer misses, and a guard hand-copied from
the thing it backstops stops being an independent check the moment someone edits
one and not the other. Two sources of truth for one rule is the defect; the
hand-copy is only how it showed up. `PredecessorsOf` now inverts the domain's
map at call time, so `Settle`'s edge is written in exactly one place. The claim
and the promotion out of `processing` carry their own edges hard-coded in SQL
and never consult `PredecessorsOf` -- both are legal today, but that is a
separate claim from the one `Settle` makes.

**Three: the column cannot hold a status nobody declared.**

```sql
CONSTRAINT payments_status_valid
    CHECK (status IN ('processing', 'succeeded', 'failed', 'unknown',
                      'reconciling', 'manual_review'))
```

The six values match `domain.Status` exactly, in both directions. This layer
catches the mistake the other two cannot see: a status invented by a migration,
a fixture, or somebody at a `psql` prompt.

## Tradeoff

**`unknown` is a state nobody can act on, and this design is willing to produce
it.** The previous epic's `409 insufficient_stock` was unhelpful but decided;
a client could give up and move on. `201 {"status":"unknown"}` is not decided.
It is the system telling a caller, truthfully, that it does not yet know whether
the customer has been charged. The caller's only move is to come back later,
which means the state has to be resolved by something else -- and that machinery
is the whole of the [next post]({{< ref "reconciliation-finding-out-what-actually-happened" >}}).
Choosing `failed` would have made every response actionable, immediately, and
some fraction of those actions would have been wrong in the most expensive
direction available.

**The status code stops carrying the outcome.** `POST /payments` returns `201`
for a fresh charge and `200` for a repeat of an idempotency key that already
produced a payment, and that is *all* it reports. A declined card is a `201`. A
timeout is a `201`. Anyone reading the status code as "did the payment work"
will be wrong roughly whenever it matters, so the body's `status` field is the
only answer to that question.

**Two interfaces over one HTTP client.** `Charger` can take money and
`ChargeQuerier` can only ask. They are implemented by the same `Client` struct
and the split exists solely so that some callers can be handed the half that
cannot charge. That is a real cost -- one more port, one more name, one more
thing to wire -- paid for a guarantee that the next post is mostly about.

**There is one attempt and no backoff.** The provider client takes a timeout and
makes a single request. It does not retry, it does not jitter, and it does not
break a circuit. That machinery is a later epic; what exists here is a deadline
and a rule about what a missed deadline means.

## Failure mode

**The mutation is one line, and it passes review.** Add a branch to `outcome`
ahead of the fallthrough:

```go
if err != nil {
	return domain.StatusFailed, eventPaymentFailed
}
```

It compiles. It reads as defensive tidiness -- an error is a failure, surely. It
is the exact bug this epic exists to prevent, and it turns a charged customer
into an unpaid one. What catches it is a single test, and the output is the
whole point of writing that test:

```
charge_test.go:195: Settle next = "failed", want "unknown"
charge_test.go:201: EventType = "PaymentFailed", want PaymentUnknown
```

The other ten tests in the package pass. The only other thing in the repository
that catches it is the end-to-end test the
[next post]({{< ref "reconciliation-finding-out-what-actually-happened" >}}) is
about, and that did not exist yet when this mutation was run.

**The fakes were accepting arguments Postgres would reject.** The charge use
case is unit-tested against a fake store and a fake charger, and between them
the fakes and the assertions around them left four things unpinned. Each one is
a contract the fake satisfies unconditionally and the real system does not. All
four mutations survived the entire suite, 11 of 11 passing:

```
blanking the idempotency key in BOTH the Payment and ChargeInput literals
dropping res.Definitive from the success branch
passing payment.OrderID to Settle instead of the payment id, or a constant id
returning created=true from every error path
```

The first is the worst one on this branch. The key sent at charge time is the
key the reconciler queries by, and a query that misses settles the payment to
`failed`. A wrong idempotency key therefore records a charged customer as not
charged -- the same damage as the `outcome` mutation, arriving by a completely
different route, through code that had eleven green tests over it. The fix was
35 lines of assertions and no change to any logic.

**A decoded charge id could have leaked onto an unknown payment.** The provider
client's result builder has a default case for a status string it does not
recognise, and that case must return the zero `ChargeResult`. If it returned the
partially decoded body instead, the charge use case -- which reads
`result.Reference` unconditionally when it builds the `Settle` call -- would
attach a real `provider_reference` to a payment recorded as `unknown`. A payment
whose outcome we do not know, carrying evidence that we do. The branch was
correct and untested; making it leak now fails:

```
res = {Reference:ch_should_not_leak Definitive:false Succeeded:false}, want the zero value
res.Reference = "ch_should_not_leak", want empty - the decoded charge_id must not leak
```

**The mock provider was specified to lie, and the test could not tell.** The
plan for the mock provider had both timeout modes sleep and then answer `200
succeeded`. For `pm_timeout_charged` that is right: it charged, then hung, and a
client patient enough to wait would see the truth. For `pm_timeout_uncharged` it
makes the provider contradict itself -- a `200` for money it never took, while
its own `GET /charges` reports no charge under that key. In an epic whose entire
claim is that the provider is the only source of truth, a provider that
disagrees with itself undermines the lesson it exists to teach. That mode now
sleeps and then returns `503`.

The instructive part is that the mode's only test could not see the difference.
It used a 100ms client timeout against a 2s hang, so the client always
disconnected before the server replied, and then it checked that no charge had
been recorded. Changing the branch to answer `200 succeeded` while still
recording nothing would have failed nothing: the `GET` returns 404 either way.
A second test, with a short hang and a generous client timeout, now observes the
actual response. Against the mutated provider it fails with `status = 200, want
503`, while the original test still passes -- which is the proof that the
original test was blind to it rather than a claim that it was.

**Two configuration fixes, both of them about where a requirement belongs.**
The plan said `PROVIDER_BASE_URL` should be required by the shared config
loader, "same path as `DATABASE_DSN`". That instruction was wrong, and running
any service proved it immediately:

```
config: PROVIDER_BASE_URL is required
```

Order and inventory both refused to start, over a variable neither of them has
any use for. `Config` is shared by every binary, so `Load` may hard-require only
what every service needs. The requirement moved to `cmd/payment`, the one place
that knows the variable is needed, and fails there instead:

```
payment: PROVIDER_BASE_URL is required
```

The blind spot was worse than the bug. The test that should have caught this set
`PROVIDER_BASE_URL` itself, so no test ever loaded configuration the way a
service actually does. It now sets `DATABASE_DSN` alone.

Then the mock provider arrived, and it has no database -- which made
`DATABASE_DSN` fail the same rule that had just been written. Rejected: a dummy
DSN for the provider in the compose file, which is the same "teach the consumer
to tolerate the breakage" shape and would have put a meaningless value in a file
people read to understand the system. Rejected: a check in each `main`, three
copies of one line and a fourth service free to forget it. The requirement moved
into `postgres.NewPool`, which is the only consumer of the value and a startup
call in every stateful service.

That guard is load-bearing rather than ceremonial, which is worth proving
because it is easy to assume an empty DSN fails on its own. It does not:
`pgxpool.ParseConfig("")` *succeeds*, yielding `host="/tmp"`, the OS user, and
an empty database name -- a local socket connection. On a machine with Postgres
running, that can reach a real but wrong database and appear to work. The old
behaviour was not a missing guard; it was a silent wrong connection.

## How I tested it

The method is the same one the first two posts landed on: break the code on
purpose and watch, because a test you have never seen fail is an assumption.
What is new here is that the same mutation had to break things at more than one
layer.

**The state machine and the database guard move together, or the guard is
worthless.** The property to prove about `PredecessorsOf` is that it is a real
inversion of the domain's map and not a second literal that happens to agree.
One edit to one map -- adding `StatusSucceeded` to `transitions[StatusUnknown]`,
making the illegal settlement legal -- has to be visible in both packages with
no adapter-side change at all. It is:

```
domain:  TestIllegalTransitions
         TestAnUnknownPaymentCannotSettleWithoutReconciling
         TestPredecessorsOfSucceededAndFailedExcludeUnknown
adapter: TestSettleRefusesToSettleAnUnknownPaymentDirectly
         err = <nil>, want ErrIllegalTransition
```

Four tests in two packages, from editing one map. Before `PredecessorsOf`, that
same edit would have failed the domain tests and left the adapter cheerfully
enforcing the old rule.

**The `CHECK` constraint has its own mutation.** Dropping
`payments_status_valid` from the migration and running the schema test:

```
insert with status = 'refunded' succeeded, want a payments_status_valid violation
```

**`Settle` is atomic with its outbox append, and that is also mutation-proven.**
Splitting the status `UPDATE` and the `outbox.Append` into two transactions
fails the rollback test, with the status commit surviving a failed append:

```
status = "succeeded", want processing (unchanged)
```

**Metrics learned the route, and that corrects a claim in an earlier post.** The
first post recorded that the request-duration histogram's labels covered method,
status code, scheme and server address but not the route. That was true when it
was written and it is not any more: `httpx.Route` now adds an `http.route`
attribute through
`otelhttp`'s labeler at the same place it renames the span, so both close over
the same `pattern` variable and cannot drift apart. Removing the labeler block
fails with the full attribute set printed out and the missing one named:

```
http.server.request.duration attributes = [{http.request.method GET}
{http.response.status_code 200} {network.protocol.name http}
{network.protocol.version 1.1} {server.address example.com} {url.scheme http}],
want http.route present
```

The `ok` guard on `LabelerFromContext` is not defensive padding either:
`/metrics` is registered with `mux.Handle` and never reaches `Route`, so there
are real paths where the labeler is absent and the `Add` is correctly skipped.

## How I observed it

Everything below ran against the compose stack on this machine. The payment
service is on host port 8082 and the mock provider on 8083.

A charge that works, for contrast -- `pm_ok` is one of six magic
`payment_method_id` values the mock provider dispatches on:

```console
$ curl -sS -i -X POST localhost:8082/payments -H 'Content-Type: application/json' \
    -d '{"order_id":"ord_1","amount_minor":4999,"currency":"GBP",
         "payment_method_id":"pm_ok","idempotency_key":"demo-ok-1"}'
HTTP/1.1 201 Created
Content-Type: application/json
X-Request-Id: f8a2d961-5da8-4042-ae44-343ac227de69

{"payment_id":"pay_bff4fe3a-0268-4720-9bb1-f35b9e3d05ee","order_id":"ord_1",
 "status":"succeeded","amount_minor":4999,"currency":"GBP",
 "provider_reference":"ch_8563071d-7028-4409-bde2-2ea5e4cb51c8"}
```

Now the one this post is about. `pm_timeout_charged` records the charge and then
hangs; the payment service's provider timeout is five seconds:

```console
$ date -u +%T
06:14:40
$ curl -sS -i -X POST localhost:8082/payments -H 'Content-Type: application/json' \
    -d '{"order_id":"ord_2","amount_minor":2500,"currency":"GBP",
         "payment_method_id":"pm_timeout_charged","idempotency_key":"demo-charged-1"}'
HTTP/1.1 201 Created
Content-Type: application/json
X-Request-Id: a08b8ba4-a9f8-44c3-9123-5465e4937b20

{"payment_id":"pay_37e4fb20-50b8-40e6-a2a8-99e9eed2c142","order_id":"ord_2",
 "status":"unknown","amount_minor":2500,"currency":"GBP","provider_reference":""}
$ date -u +%T
06:14:45
```

Five seconds, a `201`, and a payment whose status is an admission. The
`provider_reference` is empty because there is nothing honest to put in it.

### The guard, from a psql prompt

The `CHECK` first. There is no `refunded` status in this system, and the column
will not hold one:

```console
$ psql -c "INSERT INTO payments (id, order_id, idempotency_key, amount_minor,
             currency, status)
           VALUES ('pay_demo','ord_demo','demo-check-1',100,'GBP','refunded');"
ERROR:  new row for relation "payments" violates check constraint "payments_status_valid"
DETAIL:  Failing row contains (pay_demo, ord_demo, , demo-check-1, 100, GBP,
         refunded, 0, null, 2026-09-14 06:16:39.693344+00, 2026-09-14 06:16:39.693344+00).
```

Then the transition guard, which is the layer that catches hand-written SQL.
This is `Settle`'s own `UPDATE`, typed out by hand against an `unknown` payment,
inside a transaction that is rolled back afterwards. The first statement is the
settlement the rule forbids; the second is the one it allows:

```console
$ psql <<'SQL'
BEGIN;
INSERT INTO payments (id, order_id, idempotency_key, amount_minor, currency, status)
VALUES ('pay_demo', 'ord_demo', 'demo-guard-1', 100, 'GBP', 'unknown');
UPDATE payments SET status = 'succeeded'
 WHERE id = 'pay_demo' AND status = ANY(ARRAY['processing','reconciling']);
UPDATE payments SET status = 'reconciling'
 WHERE id = 'pay_demo' AND status = ANY(ARRAY['unknown']);
ROLLBACK;
SQL
BEGIN
INSERT 0 1
UPDATE 0
UPDATE 1
ROLLBACK
```

`UPDATE 0` is the whole guarantee. An `unknown` payment cannot be declared
succeeded, by this code or by anyone at a prompt, because `unknown` is not in
the predecessor list the statement was given. It can be moved to `reconciling`,
which is not a verdict -- it is a commitment to go and ask.

### What the traces say, and what they do not

Three `POST /payments` requests, fetched from Jaeger's API. The columns are the
trace id, the number of spans in the trace, the status code, the duration in
microseconds, and the number of parent references:

```console
$ curl -s "http://localhost:16686/api/traces?service=payment\
&operation=POST%20/payments&lookback=1h&limit=20" \
  | jq -r '.data[] | [.traceID, (.spans|length|tostring),
           (.spans[0].tags[]|select(.key=="http.response.status_code").value|tostring),
           (.spans[0].duration|tostring), (.spans[0].references|length|tostring)] | @tsv'
facc9345cb56bfece9b492ad35dfb62b	1	201	5006501	0
354fb1d4a2f2c1811ae73d43e3035d9f	1	201	5006638	0
fa53be2dd7017364987e933fe598384f	1	201	5768	0
```

Two requests took 5.0065 seconds and one took 5.8 milliseconds, and all three
answered `201`. The useful reading is narrow: three requests arrived, all matched
the same route pattern, and all three returned the same status code, while two of
them took a thousand times longer than the third. *Why* those two took five
seconds is not in the trace -- the span brackets the whole handler and contains
nothing below it. Nor is the thing that actually distinguishes them: that the two
long ones came back `unknown` and the short one `succeeded` is in the response
bodies above, not here.

**The trace does not show the provider call, and it does not show the
database.** Second column: one span per trace, and a zero parent-reference count
on every row. There is no child span for the outgoing HTTP request and none for
the `INSERT` or the `UPDATE`. `internal/postgres` emits no spans, the provider
client emits none, and per-query tracing is a later epic.

The provider is instrumented as a server, so it does produce spans of its own --
but they land in their own traces, not as children of the payment request that
caused them:

```console
$ curl -s "http://localhost:16686/api/traces?service=mock-payment-provider\
&operation=POST%20/charges&lookback=1h&limit=10" \
  | jq -r '.data[] | [.traceID, (.spans|length|tostring),
           ([.processes[].serviceName]|join(","))] | @tsv'
5a78e324a8f5fe94a9c6c32e35cbcb5f	1	mock-payment-provider
2bfa6843b1f3704611e5a5b93d0982b1	1	mock-payment-provider
955e3f7f33894e571b10d7974827612a	1	mock-payment-provider
```

Six traces for three logical operations, in two disconnected halves. The reason
is one line that is not written anywhere in this repository: the provider client
is a plain `http.Client`, with no `otelhttp` transport wrapping it, so no trace
context is injected into the outgoing request. Joining the two halves is a later
epic's work, and until it happens a screenshot of the Jaeger timeline would be
showing you less than it appears to.

What is new and does work is the route label on the metrics:

```console
$ curl -s localhost:8082/metrics | grep http_server_request_duration_seconds_bucket \
    | grep -o 'http_route="[^"]*"' | sort -u
http_route="GET /payments/{id}"
http_route="POST /payments"
```

Two route patterns, not one series per payment id -- the same low-cardinality
property the span names have had since the scaffolding, now on the histogram
too. It arrived in `httpx.Route`, which every service registers its routes
through, so it landed on the two services that already existed and the payment
service inherited it rather than needing a retrofit.

## Run it yourself

```bash
make docker-up
```

That starts the whole stack: Postgres, the order, inventory, payment and
mock-payment-provider services, the OpenTelemetry collector, Jaeger, Prometheus
and Grafana. The payment service is on <http://localhost:8082> and the mock
provider on <http://localhost:8083>.

A charge that succeeds, and a charge that times out with the money already
taken:

```bash
curl -sS -i -X POST localhost:8082/payments -H 'Content-Type: application/json' \
  -d '{"order_id":"ord_1","amount_minor":4999,"currency":"GBP",
       "payment_method_id":"pm_ok","idempotency_key":"my-key-1"}'

curl -sS -i -X POST localhost:8082/payments -H 'Content-Type: application/json' \
  -d '{"order_id":"ord_2","amount_minor":2500,"currency":"GBP",
       "payment_method_id":"pm_timeout_charged","idempotency_key":"my-key-2"}'
```

The second one takes five seconds and answers `201` with `"status":"unknown"`.
If you leave it alone for ten seconds and fetch it again, it will have changed
-- that is the next post.

The `psql` output above came from inside the Postgres container, against the
payments database:

```bash
docker compose -f deploy/docker-compose.yml exec postgres \
  psql -U lab -d payments -c "SELECT id, status, provider_reference FROM payments;"
```

Tear it down with `make docker-down`.

To watch the rule's own test discriminate, add this to `outcome` in
`services/payment/app/charge.go`, ahead of the final `return`:

```go
if err != nil {
	return domain.StatusFailed, eventPaymentFailed
}
```

and run `go test -run TestChargeIsUnknownWhenTheProviderErrors
./services/payment/app/`. Restore it with `git checkout --
services/payment/app/charge.go`. That one line is the whole bug this post is
about, and watching a test refuse it is more convincing than any amount of prose
saying it would.

The [next post]({{< ref "reconciliation-finding-out-what-actually-happened" >}})
is about the other half: two payments that are identical in every observable
respect, and the only thing that can tell them apart.
