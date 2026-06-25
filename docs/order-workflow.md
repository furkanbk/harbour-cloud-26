# Order-Ahead Fulfillment Workflow (hw2)

Durable orchestration of a StarHarbour order-ahead order, from **placed** until
**collected / cancelled / abandoned**, built on **Temporal** (Java SDK).

> Scope note: this is the *workflow design* deliverable. The activities are
> stubs (`OrderActivitiesImpl`) that mark where real I/O — the hw1 Payments API,
> loyalty service, push gateway — would go. The graded artefact is the state
> machine, not a full service.

Code lives in `src/main/java/space/harbour/cloud/orders/`:

| File | Role |
|---|---|
| `OrderWorkflow` / `OrderWorkflowImpl` | the durable state machine (workflow method, signals, queries) |
| `OrderActivities` / `OrderActivitiesImpl` | the side-effecting steps (I/O), retried independently |
| `OrderStatus` | the order lifecycle states |
| `OrderDtos` | immutable, serialisable inputs/outputs |
| `OrderWorker` | hosts workflow + activities on the `order-ahead` task queue |
| `OrderClient` | CLI to place an order and drive demo signals |

---

## State diagram

```mermaid
stateDiagram-v2
    [*] --> PLACED
    PLACED --> VALIDATING
    VALIDATING --> FAILED: ValidationFailed (non-retryable)
    VALIDATING --> RESERVING_INVENTORY

    RESERVING_INVENTORY --> PAYMENT_PENDING: fully reserved
    RESERVING_INVENTORY --> AWAITING_SUBSTITUTION: out of stock

    AWAITING_SUBSTITUTION --> PAYMENT_PENDING: accepted + re-reserved
    AWAITING_SUBSTITUTION --> CANCELLED: declined / deadline (2m) / cancel

    PAYMENT_PENDING --> PAID: charge captured (retried w/ backoff)
    PAYMENT_PENDING --> FAILED: PaymentDeclined → release inventory
    PAYMENT_PENDING --> CANCELLED: cancel before charge

    PAID --> IN_PREPARATION
    IN_PREPARATION --> IN_PREPARATION: brew SLA (10m) → escalate once
    IN_PREPARATION --> READY_FOR_PICKUP: orderReady signal
    IN_PREPARATION --> CANCELLED: cancel → refund + release

    READY_FOR_PICKUP --> COLLECTED: customerCollected signal
    READY_FOR_PICKUP --> ABANDONED: pickup expiry (30m), no refund
    READY_FOR_PICKUP --> CANCELLED: cancel after made, no refund

    COLLECTED --> ACCRUING_LOYALTY
    ACCRUING_LOYALTY --> COMPLETED

    COMPLETED --> [*]
    CANCELLED --> [*]
    FAILED --> [*]
    ABANDONED --> [*]
```

### What is an activity vs. a signal vs. a timer

- **Activities** (I/O, retried by the engine): validate & price, reserve / release
  inventory, take / refund payment, enqueue barista ticket, notify customer,
  escalate, accrue loyalty, apply waste policy.
- **Signals** (external events, arrive minutes later): `orderReady`,
  `customerCollected`, `cancelOrder`, `submitSubstitutionDecision`,
  `baristaStarted`.
- **Timers** (durable `Workflow.await(duration, …)`): substitution deadline (2m),
  brew SLA (10m), pickup expiry (30m).
- **Queries** (read-only): `getOrder`, `getStatus`.

---

## Failure scenarios → where they are handled

| # | Scenario | Handling in `OrderWorkflowImpl` |
|---|---|---|
| **F1** | Payment times out, then succeeds | `takePayment` uses `RetryOptions` (1s initial, ×2 backoff, unlimited attempts). Idempotency key = **workflow id**, so retries/replays collapse to one charge. |
| **F2** | Payment permanently declined | Activity throws non-retryable `ApplicationFailure("PaymentDeclined")` → workflow runs the saga (release inventory), notifies, → `FAILED`, no loyalty. |
| **F3** | Item out of stock | `reserveWithSubstitution` → `AWAITING_SUBSTITUTION`, offer pushed, `Workflow.await(2m, …)`. Decline/timeout → `CANCELLED` + refund/release. |
| **F4** | Cancel before drinks made | `cancelOrder` sets a flag; checked at every await. `awaitBrewWithSla` returns false → saga compensates (refund + release) → `CANCELLED`. |
| **F5** | Never collected | `Workflow.await(30m, collected)` returns false → `ABANDONED`, `applyWastePolicy`, charge retained. |
| **F6** | Worker crashes mid-order | Temporal event-sourced replay reconstructs all state from history on restart; no double charge, no lost state. Nothing special in the code — it is a property of writing deterministic workflow code. |

---

## Report

### Engine choice & justification — Temporal

This codebase is **Java 25 / Spring Boot**. Temporal (the actively-developed
successor to Cadence, same programming model) lets the long-running order logic —
nested waits, a substitution sub-loop, an escalate-and-keep-waiting SLA, three
overlapping timers — be expressed as **ordinary Java control flow** rather than a
sprawling JSON state machine. Step Functions would push all real logic into
Lambdas and is AWS-bound; Cadence works but Temporal has the live Java SDK and
tooling. The `Saga` helper gives first-class compensation, which maps directly
onto our refund/release policy.

### Determinism explanation

Temporal achieves durability by **replaying** the workflow code against its event
history after any crash. For replay to reach the same decisions, the workflow
function must be deterministic. We keep it so by:

- doing **no I/O** in the workflow — every external effect is an `@ActivityMethod`;
- using **`Workflow.*` primitives** instead of raw Java for anything
  non-deterministic: `Workflow.await`/`newTimer` for time, `Workflow.getLogger`,
  `Workflow.getInfo().getWorkflowId()` for the idempotency key, activity stubs
  for randomness/clock;
- passing only **immutable, serialisable records** (`OrderDtos`) across the
  workflow/activity and signal boundaries.

Activities, by contrast, are free to do anything — they are not replayed; their
*results* are recorded in history.

### Compensation / cancellation policy

A `Saga` accumulates undo actions as forward steps succeed:

1. inventory reserved → compensation: **release inventory**;
2. payment captured → compensation: **refund payment** (same idempotency key).

Rules:

- **Before payment** (validation / reservation / substitution): cancel just ends
  the order — there is nothing to refund.
- **After payment, before drinks made** (F4): full **refund + release** — the
  whole saga runs in reverse.
- **After drinks made** (cancel or no-show, F5): drinks are waste, so the charge
  is **retained** — the refund compensation is deliberately *not* run; we apply
  the waste policy instead.
- All compensations and the payment itself are **idempotent**, so re-running them
  during a replay or retry is safe.

---

## README — running the demo

Prerequisites: a local Temporal dev server (`brew install temporal` /
[CLI install](https://docs.temporal.io/cli)).

```bash
# 1. Start the engine + Web UI (http://localhost:8233)
temporal server start-dev

# 2. Start the worker (hosts workflow + activities)
./gradlew -q run -PmainClass=space.harbour.cloud.orders.OrderWorker
#   (or run OrderWorker.main from your IDE)

# 3. Drive scenarios with the CLI (OrderClient)
#    place / ready / collect / cancel / sub / status
java -cp <classpath> space.harbour.cloud.orders.OrderClient place   order-1
java -cp <classpath> space.harbour.cloud.orders.OrderClient status  order-1
```

Per-scenario:

| Scenario | Commands |
|---|---|
| Happy path | `place order-1` → `ready order-1` → `collect order-1` |
| F3 substitution | `place order-2` (with an out-of-stock line) → `sub order-2 yes\|no` |
| F4 cancel early | `place order-3` → `cancel order-3` (before `ready`) |
| F5 abandoned | `place order-4` → `ready order-4`, then wait out the 30m pickup timer |
| F6 crash | `place order-5`, kill the worker process, restart it — workflow resumes |

> Tip: for fast demos, shrink the timers in `OrderWorkflowImpl`
> (`SUBSTITUTION_DEADLINE`, `BREW_SLA`, `PICKUP_EXPIRY`).
