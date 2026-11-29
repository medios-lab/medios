# External Resource Providers v2 — Protocol, Co-Offering, and Ownership Specification

**Status:** Active (`medios-lab/medios#53`, `#54`–`#57`)
**Related Principles:** `docs/design/principles/FAC3-0026-offered-accepted-consumed.md`, `FAC3-0014`, `FAC3-0017`, `FAC3-0021`, `FAC3-0022`

---

## 1. Core Boundaries

1. **Provider service:** Running external service managing real-world capacity/budgets and speaking `/api/v1/resource_provider` on the Controller.
2. **Pool & Provider registration:** One `ResourceProviderID` registration models **one pool** with a single uniform `Lifecycle` (`REUSABLE` or `CONSUMABLE`) and optional `accounting_epoch` timeline. One provider service process may register multiple pools.
3. **Coordinated offering (`Controller::offer`):** External pools do not run an uncoupled offer loop. When `HierarchicalDRFAllocator` grants node resources to an opted-in HTTP v1 framework, `Controller::offer` attaches compatible external pool offers in the **same `Event::OFFERS`**, preserving each `Resource.provider_id` and per-pool `OfferID`.
4. **Stateless framework scheduling (`P2`, `P7`):** Frameworks inspect a single `Event::OFFERS`, choose task placement on an offered node, and respond immediately with `ACCEPT` or `DECLINE` — zero cross-event partial-offer buffering.

---

## 2. Wire Contract (`v0` & `v1`)

- **`Offer` (`medios.proto`):** `node_id` and `hostname` are `optional`. Node offers always set both; external pool offers omit both, copy `ExternalInfo.required_node_attributes` onto `Offer.attributes`, and carry `Resource` entries with `provider_id` set.
- **`ResourceProviderInfo::ExternalInfo` (`medios.proto`):** Declares `lifecycle` (`REUSABLE` | `CONSUMABLE`), `requires_node_publish` (`false` in v2), optional `accounting_epoch`, and `required_node_attributes`. Immutable registration fields (`external_lifecycle`, `requires_node_publish`) are persisted in `resource_provider::registry::ResourceProvider`.
- **`FrameworkInfo` (`medios.proto`):** `Capability::Type::EXTERNAL_RESOURCES = 9` (HTTP v1 schedulers only) and `repeated string external_resource_names = 14`. Frameworks optionally specify conjunctive/disjunctive minimum task resource bundles via existing `FrameworkInfo.offer_filters` (`MinAllocatableResources`).
- **`Offer::Operation` (`medios.proto`):** Controller-originated `RESERVE_CONSUMABLE` and `RELEASE_CONSUMABLE` carry `repeated Resource resources`, `claim_id` (`<framework_id>:<task_id>`, exported to command tasks as `MEDIOS_ERP_CLAIM_ID` and stamped onto `TaskInfo.labels["medios.erp.claim_id"]`), and optional `accounting_epoch`. Rejected if submitted directly by a scheduler in `Call::ACCEPT`.
- **Single-writer fencing & epochs (`resource_provider.proto`):** `Event::Subscribed` and `Event::ApplyOperation` carry `controller_id`; `Call::UpdateState` carries `accounting_epoch`.
- **Node publication bypass (`messages.proto`):** `RunTaskMessage` and `RunTaskGroupMessage` carry `external_no_prep_provider_ids` so `Node::publishResources` and `Node::__run` bypass local RP lookup strictly for controller-verified no-publish external providers while failing closed on unknown `provider_id`s.

---

## 3. Allocation, Ownership, and Recovery Rules (`P1`–`P10`)

- **Sorter-level readiness gating (`Allocator::setExternalRoleGated`):** Roles whose external requirements cannot currently be satisfied are paused in `frameworkSorter` without clearing per-node compute `RefusedOfferFilter`s (`P8`), preventing `0%`-share external-waiting frameworks from starving pure-compute roles while preserving hardware-mismatch filters.
- **Node projection of `offer_filters`:** `HierarchicalDRFAllocator` receives the node-resource projection of `FrameworkInfo.offer_filters`, skipping incompatible hardware nodes (`gpus: 1`) in $O(1)$; `Controller::offer` checks the full `(node + compatible_external_offerable)` conjunction before emitting offers.
- **Sequential $K$-pool pre-dispatch acquisition (`P4`):** `PendingExternalLaunch` holds node compute + `REUSABLE` external slices and acquires $K \ge 1$ `CONSUMABLE` pool claims sequentially in canonical `ResourceProviderID` order. Any rejection or pre-dispatch abort (`KILL`, `TEARDOWN`, framework/node disconnect) releases compute + `REUSABLE` slices and compensates earlier committed pre-dispatch claims via `RELEASE_CONSUMABLE`.
- **Conservative post-crash retention (`P6`):** Because Medios does not write a synchronous per-task WAL to the Controller Registry prior to `RunTaskMessage`, a restarted Controller leader never infers non-execution from missing node task records; replayed terminal `RESERVE_CONSUMABLE` operations from a prior `controller_id` are acknowledged and retained at the provider.
- **Two-sided conservation (`P9`):** `REUSABLE` offerable is `total - used - offered`; `CONSUMABLE` offerable is `provider_available - offered - uncorrelated_pending_claims`. When `UpdateState.operations` reflects a terminal claim `U`, `provider_available` updates and `pendingClaims[U]` is erased in the same Controller actor turn.
