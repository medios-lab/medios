# FAC3-0026 — Medios Manages Offered, Accepted, Consumed; Not Actuals

**Status**: Draft (filed 2026-05-28). Pending review.

> **One-line statement.** Medios is in the *offered → accepted → consumed* business. It is not in the *actuals* business. The instant a framework accepts an offer carrying a resource, that resource is "consumed" from the scheduler's books. What actually happened downstream — under-utilization, API spend drift, a crashed executor, a refunded API call — is observability and devops, not scheduler input.

---

## §1. Statement

A resource has three states in the medios scheduler:

1. **Offered.** The controller has advertised availability of some quantity of the resource to a framework in an offer.
2. **Accepted.** The framework has accepted the offer. The scheduler decrements its pool by the offered amount.
3. **Consumed.** Permanent record. The decrement is final. The scheduler does not reconcile this number against any external truth.

There is no fourth state called *actual*. There is no `UPDATE_USAGE` call that closes a loop between what was offered and what was used. There is no refund. There is no overrun. The scheduler keeps one set of books, and those books reflect what was *offered and accepted*, not what reality observed elsewhere.

This applies uniformly to every resource kind medios brokers:

- **Reusable resources** (CPU, memory, disk, ports, GPU). When a task ends, the offered quantity returns to the pool. The scheduler does not check whether the task actually used 2 CPUs or 1.5 — that is between the kernel, the cgroup isolator, and the operator's metrics pipeline.
- **Consumable resources** (tokens, API spend, request quota). When a task is launched, the offered quantity is decremented from the pool and does not return. The scheduler does not check whether the API call actually cost $0.18 instead of the $0.25 declared — that is between the worker, the provider's billing system, and the operator's spend dashboard.

The asymmetry between reusable and consumable resources is in their *return-to-pool* lifecycle, not in their offered/accepted/consumed lifecycle. Both are brokered identically by the offer loop.

---

## §2. Why

### §2.1. One set of books

A scheduler that maintains two views of resource state — "what I offered" and "what was actually used" — is a scheduler that has to reconcile them. Reconciliation is open-ended work: when does a discrepancy matter, when is it noise, who fixes it, what is the controller authoritative about when they diverge. Each answer creates a configuration surface, a policy hook, a debugging burden.

A scheduler that maintains one view — "what I offered and what was accepted" — is bounded. The math is closed. Discrepancies between books and reality are someone else's problem; the controller never sees them.

This is what classical Mesos already does for CPU. A task asks for 2 CPUs, the scheduler decrements 2 from the pool, the task may use 0.3 or burst to 4 (modulo isolation policy) — Mesos does not care. The kernel and the isolator care. The operator's metrics pipeline cares. The scheduler does not.

FAC3-0026 generalizes the same posture so it covers tokens, API spend, and any other resource a Resource Provider may advertise.

### §2.2. Closes the door on a class of features

The principle explicitly forecloses:

- Usage-based billing inside the scheduler.
- Automatic refunds of declared-but-unused budget.
- Drift alerting between declared and actual usage.
- Cost-per-task accounting on the controller.
- Anything that requires the controller to learn what "really" happened.

All of these are legitimate concerns. None of them are scheduler concerns. They live in observability tools (Prometheus, provider billing dashboards, cost-allocation pipelines) that read from logs, traces, and provider APIs — not from the controller's books.

Refusing these features in the controller is what keeps the controller small, fast, and operable. The same posture that motivated the strip manifest (DR-005 through DR-022, FAC3-0022 dependency parsimony) applies here: every concern not stripped from the controller becomes a maintenance liability.

### §2.3. NOP — not our problem

The internal vocabulary is *NOP — not our problem*. When a feature proposal arrives that requires the controller to know something about what happened downstream of a task launch, the first response is "NOP." The proposer's options are: (a) build the feature outside the controller against the data sources that already exist, or (b) make a positive case that the feature genuinely cannot work outside the controller. Most proposals dissolve at (a).

---

## §3. Mechanism for consumables

This principle would be empty if there were no way to model consumable resources in the offered/accepted/consumed loop. There is: the **External Resource Provider (ERP) API**, built on `include/medios/resource_provider/resource_provider.proto` and `include/medios/v1/resource_provider/resource_provider.proto`, preserved in medios through the strip (STRIP-007, STRIP-008, STRIP-014) and mounted on the controller at `/api/v1/resource_provider` (`docs/design/ERP-GATE0-PROTOCOL-SPEC.md`).

An External Resource Provider is an out-of-process authority that subscribes to the controller and sends `Call::UPDATE_STATE` carrying `available_for_new_reservations`, point-in-time. The controller advertises those cluster-scoped resources to opted-in frameworks as node-less offers (`Offer` without `node_id`), validates joint acceptance alongside a compute node offer, gates consumable task dispatch on an idempotent `Event::APPLY_OPERATION` (`RESERVE_CONSUMABLE`), and never restores consumable capacity on task exit. Whatever happens inside the provider — partial-spend settlement, window rollover, billing top-up, calendar reset, manual operator adjustment — remains invisible to the controller. When the provider's available balance changes, it sends the next `UPDATE_STATE`; the controller updates its view; the loop continues.

This is the *"new machine joining the cluster"* analogy stated precisely: a Resource Provider advertises what is available for new reservations right now, and the controller takes that advertisement at face value, no questions asked about how that balance came to be.

Wire-level seams (`docs/design/ERP-GATE0-PROTOCOL-SPEC.md`):

- `ResourceProviderInfo::ExternalInfo` (`medios.proto`): declares cluster-scoped `REUSABLE` vs `CONSUMABLE` lifecycle, `requires_node_publish`, and optional `accounting_epoch`.
- `Resource.provider_id` + node-less `Offer` (`medios.proto`): a resource with `provider_id` offered without `node_id` is cluster-scoped by construction, usable with any eligible node via joint `ACCEPT`.
- `Call::UPDATE_STATE` (`resource_provider.proto`): provider-to-controller advertisement of `available_for_new_reservations`, correlated with applied `operations` and `resource_version_uuid`.
- `Event::APPLY_OPERATION` (`resource_provider.proto`): controller-to-provider reservation (`RESERVE_CONSUMABLE`) fenced by `controller_id`.

### §3.1. Worked example — CPU (existing model)

```
Node N1 advertises: cpu=4, mem=8GB                  (existing per-node mechanism)
Controller offers: {framework=F, node=N1, resources=[cpu=2, mem=4GB]}
Framework accepts.
Controller decrements: N1 now has cpu=2, mem=4GB available.
Task runs. Task uses 0.3 cpu sustained, 1.2 cpu peak (irrelevant to controller).
Task ends. Controller increments back: N1 has cpu=4, mem=8GB available.
```

Reconciliation between declared (2) and actual (0.3-1.2) is the isolator's view, not the scheduler's.

### §3.2. Worked example — API budget credits (cluster-scoped consumable ERP)

```
Provider P1 advertises: api_usd=25.00               (cluster-scoped external RP)
Controller offers:
  - external offer O_ext: {framework=F, resources=[api_usd=25.00]}
  - compute offer  O_node: {framework=F, node=N1, resources=[cpu=1, mem=512MB]}
Framework jointly accepts [O_ext, O_node] for task T requesting api_usd=0.25.
Controller reserves api_usd=0.25 with P1 (RESERVE_CONSUMABLE) and dispatches T.
P1 updates available_for_new_reservations: api_usd=24.75.
Task runs. Actual downstream API spend or partial settlement is handled by P1
and observability tooling (controller never computes declared-minus-actual drift).
Task ends. Controller recovers N1's cpu/mem and does NOT increment api_usd.
Later: P1 sends UPDATE_STATE with api_usd=29.82 (reflecting its own internal
       settlement or refill policy — controller doesn't know or care why).
Controller updates its view: P1 has api_usd=29.82 available.
```

Any difference between reserved maximum and actual downstream spend is strictly between the workload, the external provider's ledger, and operator billing telemetry. The controller never computes actual usage or drift; it sees only `available_for_new_reservations` via `UPDATE_STATE`. (Note: if a target node disconnects or the controller fails over *before* `RunTaskMessage` is ever dispatched to a node, zero execution occurred; releasing that unlaunched reservation via controller-originated `RELEASE_CONSUMABLE` is pre-dispatch admission rollback, not a post-launch usage refund.)

---

## §4. What this principle does NOT do

- It does not preclude observability tools or external providers from tracking declared-vs-actual spend internally. Provider internals are out of scope for medios.
- It does not preclude rate-limiting tasks based on consumption (a framework can choose to delay task launches if it observes high overrun). That is a framework concern, not a scheduler concern.
- It does not preclude a Resource Provider from internally implementing arbitrary refill policy, rolling windows, accounting epochs, or partial-reservation release upon settlement, so long as it reports only resulting `available_for_new_reservations` via `UPDATE_STATE`.
- It does not force draining consumable balances into instantaneous remaining-balance DRF denominators (which distort dominant shares as a finite window drains toward zero). Consumable pools are excluded from instantaneous remaining-balance DRF shares by default while preserving clean policy boundaries for allocation research.

---

## §5. Lineage

- **FAC3-0017** (Offer Loop): defines the offered/accepted/consumed primitive for node resources. FAC3-0026 generalizes the ownership boundary to external provider-scoped resources.
- **DR-021** (#42): kept the OCI image execution path through the strip; explicit precedent for keeping abstractions whose impls are stubbed.
- **STRIP-007** (#28, closed): stripped CSI + Storage Resource Provider impls. Kept the Resource Provider API.
- **STRIP-008** (#29, closed): kept the Resource Provider framework as an abstract surface even though no Local Resource Providers ship in medios.
- **STRIP-014** (#62, closed): originally proposed to stub concrete Resource Provider impls. Closed 2026-05-24 as **deferred, not executed** — ~2.8K lines of RP framework code remain in tree (`src/resource_provider/`), including `ResourceProviderManager`, `ControllerRegistrar`, and `v1::resource_provider::Driver`. Completing cluster-scoped ERPs requires targeted controller/node/proto seams (`docs/design/ERP-GATE0-PROTOCOL-SPEC.md` — mounting `ResourceProviderManager` on the controller, optional `Offer.node_id`/`hostname`, joint `ACCEPT`, and fail-closed reservation gating) rather than zero core code changes, while reusing the preserved `src/resource_provider/` machinery intact.
- **DR-007** (lineage preservation): when stripping, keep interfaces and call sites; stub the impls; don't excise concepts. This document is what FAC3-0026 cashes in.

---

## §6. Acceptance for the principle itself

This FAC3 is *accepted* when:

- The Gate 0 protocol specification (`docs/design/ERP-GATE0-PROTOCOL-SPEC.md`) is in tree and consistent with this principle.
- Both `REUSABLE` and `CONSUMABLE` External Resource Providers are validated in Medios's deterministic simulation harness (`Sim A` and `Sim B`, epic `#53`, sub-issues `#54`–`#57`) under the offered/accepted/reserved loop without overspend or post-exit consumable restoration.
- No code in the controller, allocator, or scheduler API computes downstream "actual usage" or reconciles declared vs. actual spend inside the controller's books.

Last item is the load-bearing one. The principle holds when the controller refuses to learn what really happened downstream.
