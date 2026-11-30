Feature: Coordinated External Resource Providers (v2)
  An external resource provider service may register one or more single-lifecycle
  pools against the Controller HTTP v1 endpoint (/api/v1/resource_provider).
  Throughout these scenarios, an LLM service registers two pools:
    - llm-concurrency-pool: 4 llm_slots with REUSABLE lifecycle
    - llm-credit-pool: 1,000 llm_credits with CONSUMABLE lifecycle
  The Controller coordinates external pool offers inside node allocation batches
  so frameworks acquire compatible compute and external resources in a single
  OFFERS event without cross-event offer hoarding.

  Scenario: Two zero-buffer frameworks make bounded progress under contention (P1, P2, P3, P5, P9)
    Given a cluster with 2 compute nodes advertising "cpus:4;mem:4096"
    And external pool "llm-concurrency-pool" advertising 4 REUSABLE "llm_slots"
    And external pool "llm-credit-pool" advertising 1000 CONSUMABLE "llm_credits" in epoch "epoch-1"
    And Framework A and Framework B subscribed with EXTERNAL_RESOURCES and zero cross-event offer buffers
    And each framework requires "cpus:1;mem:256;llm_slots:1;llm_credits:100" via offer_filters
    When both frameworks submit 4 tasks each under paused-clock allocation ticks
    And each running task settles 70 spent credits and releases 30 unused credits before finishing
    Then neither framework ever receives a partial offer lacking slots or credits
    And no resource unit is ever promised to both frameworks simultaneously
    And all 8 tasks reach TASK_FINISHED within a bounded number of allocation cycles
    And "llm-concurrency-pool" returns to 4 available "llm_slots"
    And "llm-credit-pool" reports exactly 440 remaining "llm_credits" (1000 - 8 * 70)

  Scenario: GPU-blocked and external-blocked frameworks never starve pure-CPU frameworks (P7, P8)
    Given Node 1 advertising "cpus:4;mem:4096" without GPUs and Node 2 advertising "cpus:4;mem:4096;gpus:1"
    And external pool "llm-concurrency-pool" initially advertising 0 REUSABLE "llm_slots"
    And Framework G requiring "cpus:1;gpus:1;llm_slots:1", Framework L requiring "cpus:1;llm_slots:1", and pure-CPU Framework C requiring "cpus:1;mem:256"
    When allocation runs while "llm_slots" is exhausted
    Then Framework G and Framework L are gated in the sorter without clearing node refusal filters
    And pure-CPU Framework C immediately receives Node 1 compute offers without EXTERNAL_RESOURCES capability
    When "llm-concurrency-pool" updates capacity to 2 "llm_slots"
    Then Framework G receives Node 2 paired with "llm_slots" without burning refusal filters on GPU-less Node 1

  Scenario: Hung zero-share framework loses co-offered grant on lease expiry with cooldown (P1, A3)
    Given controller "--offer_timeout=2secs" and 1 compute node with "4 llm_slots" and "1000 llm_credits"
    And hung Framework A (0% share, ignores all offers) and responsive Framework B
    When Framework A receives the initial coordinated "[node, slots, credits]" grant and hangs
    And the clock advances past "--offer_timeout"
    Then all offers in Framework A's coordinated grant are rescinded together with a node cooldown filter
    And responsive Framework B receives the coordinated "[node, slots, credits]" grant on the next cycle and finishes its task

  Scenario: Partial failure across two consumable pools compensates held slices and never dispatches task (P4, P9)
    Given 1 compute node, 4 REUSABLE "llm_slots", 1000 CONSUMABLE "llm_credits", and a second CONSUMABLE pool "search_queries" that rejects RESERVE_CONSUMABLE
    When a framework accepts a coordinated offer to launch a task requiring "cpus:1;llm_slots:1;llm_credits:100;search_queries:10"
    Then "llm_credits" receives RESERVE_CONSUMABLE first and commits 100 credits
    And "search_queries" rejects its RESERVE_CONSUMABLE with OPERATION_FAILED
    And the task is never dispatched to the compute node and transitions to TASK_DROPPED
    And the controller sends RELEASE_CONSUMABLE for the 100 "llm_credits" claim and releases the 1 "llm_slot" and 1 CPU exactly once

  Scenario: Controller failover fences stale leader and retains unverified prior-leader consumable claims (P6, P10)
    Given a running task that reserved 100 "llm_credits" under Controller 1
    When Controller 1 fails over to Controller 2
    And both the compute node and external pools re-subscribe to Controller 2
    Then SUBSCRIBED carries Controller 2's new controller_id so providers fence stale Controller 1 calls
    And any unacknowledged prior-leader finished reservation is conservatively retained rather than auto-released

  Scenario: Epoch rollover in credit pool leaves reusable slot pool untouched and fences stale claims (P5, P10)
    Given outstanding coordinated offers from "llm-concurrency-pool" and "llm-credit-pool" ("epoch-1")
    When "llm-credit-pool" rolls over to "epoch-2" with 1000 fresh "llm_credits"
    Then only the "llm-credit-pool" offer is rescinded while "llm-concurrency-pool" state and version remain intact
    And subsequent tasks reserve and settle cleanly under "epoch-2"

  Scenario: Corrupt or unreadable provider checkpoint aborts startup without resetting state (P9)
    Given an existing pool checkpoint file "<pool>.json" containing corrupt JSON or invalid field types
    When "medios-external-provider" starts against that work directory
    Then startup fails with a nonzero exit code before subscribing to the controller
    And the provider never registers with an empty provider_id or reset capacity

  Scenario: Provider restart before operation ACK preserves outcome and reconciled OPERATION_UNKNOWN fails closed (P4, P9)
    Given a pending consumable launch awaiting RESERVE_CONSUMABLE on "llm-credit-pool"
    When "medios-external-provider" commits the ledger claim, persists the unacked operation, and restarts before receiving ACKNOWLEDGE_OPERATION_STATUS
    Then on reconnect and reconciliation the provider reports the persisted OPERATION_FINISHED status and the task dispatches cleanly
    When instead APPLY_OPERATION is lost before the provider commits and reconciliation returns OPERATION_UNKNOWN
    Then the controller aborts the pending launch, compensates held node compute, reusable slices, and prior committed claims, and emits TASK_DROPPED

  Scenario: Deferred custom executor registration across pending consumable claims preserves launch ordering (P4)
    Given a framework submitting Task 1 (consumable claim pending) and Task 2 (immediate compute) sharing a brand-new custom ExecutorInfo
    When Task 2 dispatches before Task 1's consumable reservation resolves
    Then Task 2 registers the executor and dispatches with launch_executor=true
    And Task 1 attaches to the already-registered executor with launch_executor=false once its claim finishes
    And if all pending launches for an unlaunched custom executor abort before dispatch, the held executor node resources are recovered to the allocator

  Scenario: Unqualified CLI external resource pairing respects pool required node attributes (P1, P2)
    Given an OFFERS event containing Node 1 with "zone=us-east", Node 2 with "zone=us-west", and an external pool requiring "zone=us-west"
    When "medios-execute" runs with unqualified "--external_resources"
    Then it compares non-metadata external offer attributes against each node offer and pairs the pool with Node 2 instead of Node 1

  Scenario: Duplicate terminal status updates never trigger premature teardown in multi-task CLI runs
    Given "medios-execute" running with "--task_count=2" where task-1 and task-2 are active
    When task-1 delivers a terminal TASK_FINISHED update twice due to at-least-once retransmission while task-2 is still TASK_RUNNING
    Then both terminal updates are acknowledged
    And the framework does not send TEARDOWN until task-2 also reaches a terminal state
