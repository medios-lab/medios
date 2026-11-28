# Gate 0 Decision Record — External Resource Provider Wire Correlation, Fencing, and Opt-In Specification

**Status:** Accepted for Phase 2A / 2B implementation (`medios-lab/medios#54`, parent epic `medios-lab/medios#53`)
**Date:** 2026-11-28
**Related principles:** `docs/design/principles/FAC3-0026-offered-accepted-consumed.md`, `FAC3-0017`, `FAC3-0021`, `FAC3-0022`

---

## 1. Scope and Purpose

This record resolves the four Gate 0 protocol and ownership questions required before implementing cluster-scoped External Resource Providers (ERPs) in `medios`:

1. **Inventory contract and revision correlation** (`Call::UPDATE_STATE`, `Event::APPLY_OPERATION`, and `Call::UPDATE_OPERATION_STATUS`).
2. **Durable acceptance/reservation record and single-writer Controller fencing** across disconnects and restarts.
3. **Workload-to-reservation binding** without introducing a storage-style node publisher for scalar budgets or licences.
4. **Explicit framework opt-in, offer shape, and initial selection rule** keeping pure-compute frameworks unaffected and keeping draining consumable balances out of instantaneous remaining-balance DRF denominators.

All wire additions preserve upstream `libmedios` conventions: identical field numbers and types across `include/medios/` (internal v0) and `include/medios/v1/` (public HTTP v1) so `evolve()` and `devolve()` serialize cleanly without bespoke translation tables, and `optional` enum fields with `UNKNOWN = 0` per `MESOS-4997`.

---

## 2. Wire Protocol Changes

### 2.1. Node-less External Offers (`medios.proto` and `v1/medios.proto`)

Cluster-scoped offers represent resources owned by an external provider rather than a single compute node. Both `node_id` and `hostname` on `Offer` become `optional`:

```protobuf
message Offer {
  required OfferID id = 1;
  required FrameworkID framework_id = 2;
  optional NodeID node_id = 3;
  optional string hostname = 4;
  // Existing fields 5..11 unchanged.
}
```

**Invariants:**
- Every node-scoped `Offer` sets both `node_id` and `hostname`.
- Every cluster-scoped external `Offer` omits `node_id`, `hostname`, `url`, `domain`, and `executor_ids`, copies `ExternalInfo.required_node_attributes` (if any) onto `Offer.attributes` so frameworks can pre-filter compatible compute nodes before joint acceptance, and carries `resources` with `provider_id` set and `allocation_info.role` populated.
- Frameworks without `FrameworkInfo::Capability::EXTERNAL_RESOURCES` never receive an `Offer` lacking `node_id` or `hostname`.
- `EXTERNAL_RESOURCES` is supported exclusively for HTTP v1 schedulers (`framework->http().isSome()`); legacy PID-driver registrations advertising `EXTERNAL_RESOURCES` are rejected at subscription validation.

### 2.2. External Provider Metadata (`ResourceProviderInfo` and `registry.proto`)

`ResourceProviderInfo` gains `ExternalInfo` to declare scope, accounting lifecycle, publication requirement, initial accounting epoch, and optional node-attribute eligibility:

```protobuf
message ResourceProviderInfo {
  // Existing fields 1..6 unchanged.

  message ExternalInfo {
    enum Lifecycle {
      UNKNOWN = 0;
      REUSABLE = 1;
      CONSUMABLE = 2;
    }

    optional Lifecycle lifecycle = 1;
    optional bool requires_node_publish = 2 [default = false];
    optional string accounting_epoch = 3;
    repeated Attribute required_node_attributes = 4;
  }

  optional ExternalInfo external = 7;
}
```

`operator==(const ResourceProviderInfo&, const ResourceProviderInfo&)` in both `src/common/type_utils.cpp` and `src/v1/medios.cpp` compares `external` alongside existing fields.

In `src/resource_provider/registry.proto`, `medios.resource_provider.registry.ResourceProvider` persists the immutable subset of external metadata so resubscription rejects scope, lifecycle, or publication-mode drift (including local-to-external or external-to-local flips) while permitting `accounting_epoch` and `required_node_attributes` to advance across restarts:

```protobuf
message ResourceProvider {
  required ResourceProviderID id = 1;
  optional string type = 2;
  optional string name = 3;
  optional ResourceProviderInfo.ExternalInfo.Lifecycle external_lifecycle = 4;
  optional bool requires_node_publish = 5;
}
```

**Endpoint routing invariants:**
- The Controller mounts `ResourceProviderManager` (backed by `resource_provider::ControllerRegistrar`) at `/api/v1/resource_provider` (guarded by `elected()` and `recovered->isReady()`, using `READWRITE_HTTP_AUTHENTICATION_REALM`) and accepts only `Call::SUBSCRIBE` requests with `resource_provider_info.has_external() == true`, `external.has_lifecycle()`, and `external.lifecycle() != UNKNOWN`.
- Each Node's `/api/v1/resource_provider` endpoint rejects `Call::SUBSCRIBE` requests with `resource_provider_info.has_external() == true` (`400 Bad Request`).
- `ResourceProviderManagerProcess::_subscribe` guards its `http.closed()` callback with the connection's `streamId` so closing a superseded stream on resubscribe never erases the newly subscribed connection.

### 2.3. Framework Opt-In and Subscription Filter (`FrameworkInfo`)

```protobuf
message FrameworkInfo {
  message Capability {
    enum Type {
      // Existing values 0..8 unchanged.
      EXTERNAL_RESOURCES = 9;
    }
    optional Type type = 1;
  }

  // Existing fields 1..13 unchanged.

  // Optional subscription filter for cluster-scoped external resource names.
  // Evaluated only when EXTERNAL_RESOURCES is enabled:
  // - Empty: framework is eligible for offers from any external provider.
  // - Non-empty: framework receives external offers only for resource names
  //   listed here.
  repeated string external_resource_names = 14;
}
```

`typeutils::internal::createFrameworkInfoDifferencer` (`src/common/type_utils_differencers.hpp`) treats `external_resource_names` as a set and updates the field-count guard from `13` to `14`. `Controller::updateFramework` rescinds incompatible outstanding external offers if a framework drops `EXTERNAL_RESOURCES` or narrows `external_resource_names`.

### 2.4. Consumable Reservation Operations (`Offer::Operation`)

`Offer::Operation` is validated by `UnionValidator` (`src/common/protobuf_utils.hpp`), which requires every `Offer::Operation::Type` enum member to have a matching lowercase optional field on `Offer::Operation`. Field tags `15` and `16` on `Offer::Operation` are occupied by `create_disk` and `destroy_disk`, so the new fields take tags `17` and `18`:

```protobuf
message Offer {
  message Operation {
    enum Type {
      // Existing values 0..6, 11..14 unchanged.
      RESERVE_CONSUMABLE = 15;
      RELEASE_CONSUMABLE = 16;
    }

    message ReserveConsumable {
      required Resource resource = 1;
      required string claim_id = 2;
      optional string accounting_epoch = 3;
    }

    message ReleaseConsumable {
      required Resource resource = 1;
      required string claim_id = 2;
      optional string accounting_epoch = 3;
    }

    // Existing fields 1..7, 12..16 unchanged.
    optional ReserveConsumable reserve_consumable = 17;
    optional ReleaseConsumable release_consumable = 18;
  }
}
```

**Operation semantics:**
- Both `RESERVE_CONSUMABLE` and `RELEASE_CONSUMABLE` are **non-speculative** (`isSpeculativeOperation() == false`), resolve `getResourceProviderId()` via `resource.provider_id()`, and participate in `injectAllocationInfo()` / `stripAllocationInfo()` and `validateAndUpgradeResources()`.
- `getConsumedResources(RESERVE_CONSUMABLE)` returns `reserve_consumable.resource()`; `getConsumedResources(RELEASE_CONSUMABLE)` returns empty `Resources()` because releasing an unused pre-dispatch reservation frees capacity rather than consuming offer balance.
- **Joint `ACCEPT` (`LAUNCH`):** Frameworks submit standard `Offer::Operation::LAUNCH` combining one external offer and one node offer (`0` or `1` distinct `NodeID`s across `accept.offer_ids()`). For `CONSUMABLE` external resources, Gate 0 enforces **at most one `TaskInfo` per `ACCEPT`**, rejects `LAUNCH_GROUP`, and rejects `CONSUMABLE` resources inside `ExecutorInfo.resources()` (`REASON_TASK_INVALID` / `REASON_TASK_GROUP_INVALID`). The Controller synthesizes `ApplyOperation(RESERVE_CONSUMABLE)` (`claim_id = task.task_id().value()`) and gates `RunTaskMessage` on `OPERATION_FINISHED`.
- **Pre-dispatch rollback (`RELEASE_CONSUMABLE`):** `RELEASE_CONSUMABLE` is a **Controller-originated** compensation operation (rejected if submitted directly by a scheduler in `scheduler::Call::ACCEPT`, preserving `FAC3-0026`'s "no scheduler refund verb" invariant). The Controller emits `RELEASE_CONSUMABLE` strictly when zero task execution occurred: (a) target node disconnected/disappeared or task/framework was killed/torn down *before* `RunTaskMessage` was sent, or (b) post-failover node recovery proves `claim_id` never reached any node.
- **External-only `ACCEPT` (`RESERVE_CONSUMABLE`):** An opted-in HTTP framework may accept a node-less external offer (`0` `NodeID`s) with `RESERVE_CONSUMABLE` when acquiring a standalone external claim without launching a compute task.

### 2.5. Single-Writer Controller Fencing and Epoch Updates (`resource_provider.proto`)

`medios.resource_provider` and `medios.v1.resource_provider` gain explicit Controller identity fencing and per-state-update epoch correlation:

```protobuf
message Event {
  message Subscribed {
    required ResourceProviderID provider_id = 1;
    optional string controller_id = 2;
  }

  message ApplyOperation {
    optional FrameworkID framework_id = 1;
    required Offer.Operation info = 2;
    required UUID operation_uuid = 3;
    required UUID resource_version_uuid = 4;
    optional string controller_id = 5;
  }
}

message Call {
  message UpdateState {
    repeated Operation operations = 1;
    repeated Resource resources = 2;
    required UUID resource_version_uuid = 3;
    optional string accounting_epoch = 4;
  }
}
```

### 2.6. Explicit Node Publication Bypass (`messages.proto`)

To prevent `Node::__run` (`src/node/node.cpp:2919`) and `Node::publishResources` (`src/node/node.cpp:9333`, including `registerExecutor`, `subscribe`, and cross-task `complementaryResources`) from rejecting tasks carrying Controller-managed external `provider_id`s while still failing closed on unknown local providers, internal `RunTaskMessage` and `RunTaskGroupMessage` carry the Controller-verified set of no-publish external provider IDs:

```protobuf
message RunTaskMessage {
  // Existing fields 1..6 unchanged.
  repeated ResourceProviderID external_no_prep_provider_ids = 7;
}

message RunTaskGroupMessage {
  // Existing fields 1..5 unchanged.
  repeated ResourceProviderID external_no_prep_provider_ids = 6;
}
```

`Controller` populates `external_no_prep_provider_ids` **only** for subscribed external providers whose `ExternalInfo.requires_node_publish() == false`. Each `Node` records those Controller-verified `ResourceProviderID`s in `externalNoPrepProviderIds` (and checkpoints them under its meta directory when checkpointing is active) so subsequent task launches, executor registrations, and node restarts bypass local RP lookup strictly for verified no-prep external providers while failing closed on any unknown `provider_id`.

---

## 3. Inventory, Correlation, and Fencing Contract

### 3.1. Authoritative Ledger Split and Node/Allocator Isolation

- **Allocator & node accounting isolation:** `HierarchicalDRFAllocator` and `Node::usedResources` track **only** node-scoped resources (`!resource.has_provider_id()` or node-local `provider_id`). All Controller paths (`_accept`, `updateTask`, `removeTask`, `removeExecutor`, `addNode` on node reregistration) filter out external provider resources before mutating node or allocator state.
- **Reusable external providers (`REUSABLE`):** Provider reports total cluster capacity via `Call::UPDATE_STATE`. Controller tracks `used` (allocated to active non-terminal tasks, reconstructed from reregistering nodes on failover) and `offered` (in outstanding external offers), computing `offerable = total - used - offered`. When a task terminates or becomes unreachable, its reusable external slice returns to `offerable`.
- **Consumable external providers (`CONSUMABLE`):** The provider is the **sole authoritative ledger** for durable reservations, partial-spend settlement, and window refills (preserving `FAC3-0026`). `Call::UpdateState.resources` reports **`available_for_new_reservations`**, which already excludes all settled spend and all active durable reservations.
- **Controller consumable offer formula:**
  ```text
  offerable = provider_available
            - outstanding_external_offers
            - uncorrelated_pending_claims
  ```
  The Controller **never** subtracts running tasks from `provider_available`.

### 3.2. Zero-Gap Operation Correlation & Pipelined `resource_version_uuid`

1. **Stable intra-epoch `resource_version_uuid`:** Within a single `accounting_epoch`, applying `RESERVE_CONSUMABLE`, `RELEASE_CONSUMABLE`, partial-spend settlements, and incremental refills **keeps `resource_version_uuid` stable** so pipelined `ApplyOperation` requests in flight from the active Controller are not spuriously dropped. The provider rotates `resource_version_uuid` only on `accounting_epoch` rollover or full ledger reset, intentionally invalidating stale operations from the superseded epoch.
2. **Recording `pendingClaims`:** When the Controller sends `ApplyOperation(RESERVE_CONSUMABLE)` with `operation_uuid = U`, it records `pendingClaims[U] = {resource, claim_id, accounting_epoch}` (immediately subtracted from `offerable`) and holds the task's node compute (plus any newly added executor) in `pendingConsumableLaunches`.
3. **Atomic provider transition:** When the provider applies `U`, it atomically:
   - validates `controller_id == active_controller_id` and `accounting_epoch == current_epoch` (rejecting mismatches with `OPERATION_DROPPED` / `OPERATION_FAILED` without mutating state),
   - records `(U, claim_id, accounting_epoch, resource)` in its durable ledger (idempotent on both `U` and `(claim_id, accounting_epoch)`),
   - emits `Call::UPDATE_OPERATION_STATUS(U, OPERATION_FINISHED)`, and
   - includes `U` (`OPERATION_FINISHED`) in every subsequent `Call::UpdateState.operations` alongside the decremented `available_for_new_reservations` until `Event::ACKNOWLEDGE_OPERATION_STATUS(U)` is received.
4. **Deferred acknowledgement & exact eviction:**
   - Both `UpdateOperationStatus` and `UpdateState` drive `PendingConsumableLaunch` idempotently (dispatching `RunTaskMessage` on `OPERATION_FINISHED` if the target node and framework remain active/connected, or rolling back held node/executor resources on terminal failure/disconnect/kill/teardown).
   - The Controller **never** evicts `pendingClaims[U]` merely on `resource_version_uuid` change, and **withholds `Event::ACKNOWLEDGE_OPERATION_STATUS(U)`** until **both** (a) `U` has appeared terminal in `Call::UPDATE_STATE.operations` **and** (b) `PendingConsumableLaunch` has either dispatched `RunTaskMessage` or resolved pre-dispatch rollback.
   - When `Call::UPDATE_STATE` lists `U` as `OPERATION_FINISHED`, the Controller updates `provider_available` and erases `pendingClaims[U]` in the **same actor turn** — guaranteeing zero double-subtraction and zero over-offering regardless of HTTP arrival order between `UPDATE_OPERATION_STATUS` and `UPDATE_STATE`.

### 3.3. Recovery, Restart, and Section 10 Failure Rules

1. **Controller restart & single-writer fencing:** A restarted Controller generates a fresh `ControllerInfo::id`. Upon `Event::SUBSCRIBED`, the provider sets `active_controller_id = subscribed.controller_id()` and drops/rejects any `Event::APPLY_OPERATION` carrying a missing or stale `controller_id` on the obsolete stream without mutating its ledger or emitting spurious updates on the new Controller's stream.
2. **Pre-dispatch Controller crash recovery (Scenario 4):** Because `C1` withholds `ACKNOWLEDGE_OPERATION_STATUS(U)` until `RunTaskMessage` is dispatched, any reservation committed before `C1` crashed pre-dispatch is replayed in `UpdateState.operations` to `C2`. Once `C2` completes node recovery with **all** registry nodes reregistered (`nodes.recovered.empty()` and zero failover-unreachable nodes), any unacknowledged `RESERVE_CONSUMABLE` whose `claim_id` is absent from all recovered active/completed tasks is provably pre-dispatch: `C2` emits `RELEASE_CONSUMABLE(claim_id, original_epoch)` and acknowledges `U`. If any registry node failed to reregister, `C2` conservatively retains the reservation (usage uncertain).
3. **Lost reply recovery (Scenario 3):** If `UpdateOperationStatus` is lost across a transient disconnect, reconnect `UpdateState.operations` (or `ReconcileOperations`) delivers `U`'s terminal status idempotently and completes `PendingConsumableLaunch`.
4. **Epoch / window rollover (Scenario 8):** Windowed providers include `accounting_epoch` on `SUBSCRIBE` and every `UPDATE_STATE`. When `accounting_epoch` advances `E1 -> E2`, the Controller rescinds all outstanding `E1` external offers and rejects racing `E1` `ACCEPT`s; the provider rejects `RESERVE_CONSUMABLE` carrying `E1`, retains unresolved `E1` reservations under `E1`, and processes late `E1` settlements or `RELEASE_CONSUMABLE(E1)` strictly against `E1` without inflating `E2`'s `available_for_new_reservations`.
5. **Node loss / kill / teardown before vs. after dispatch (Scenarios 5 & 6):**
   - *Before `RunTaskMessage` dispatch:* Node disconnect/removal/drain, `KILL`, or framework `TEARDOWN` aborts the `PendingConsumableLaunch`, recovers held node/executor resources, emits `TASK_DROPPED` / `TASK_KILLED` as appropriate, and sends `RELEASE_CONSUMABLE` once `U` succeeds.
   - *After `RunTaskMessage` dispatch:* Neither `TASK_FAILED`, `TASK_KILLED`, `TASK_LOST`, nor `TASK_UNREACHABLE` triggers `RELEASE_CONSUMABLE` from the Controller.

---

## 4. Workload Binding and Initial Offer Selection

### 4.1. Binding Workload Usage to a Reservation

- For every joint-acceptance `LAUNCH` consuming an external `CONSUMABLE` resource, `claim_id` is `TaskInfo.task_id.value`.
- Before dispatching `RunTaskMessage`, the Controller stamps `medios.erp.claim_id` (and `medios.erp.accounting_epoch` when set) onto `TaskInfo.labels` if absent, giving cooperative workloads and audit pipelines deterministic reservation correlation without a node publisher. Credentials use existing `Secret` delivery.

### 4.2. Initial Offer Selection and Fairness Boundary

- Cluster-scoped external pools live outside `HierarchicalDRFAllocator` node sorters, keeping draining consumable balances out of instantaneous remaining-balance DRF shares by construction.
- The Controller issues **exclusive** node-less external offers in deterministic round-robin order across active, connected, non-suppressed HTTP v1 frameworks advertising `EXTERNAL_RESOURCES` (matching `external_resource_names` and role), with a bounded expiry timer (`flags.offer_timeout` when set, otherwise `5s` default external offer lease) that returns unaccepted external offers cleanly to `offerable` with zero node `RefusedOfferFilter`.
