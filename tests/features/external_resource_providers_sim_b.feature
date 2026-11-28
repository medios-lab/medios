Feature: Cluster-scoped External Resource Providers in Sim B (Phase 2A and Phase 2B)
  As the Medios cluster controller
  I broker reusable and consumable external resources over HTTP v1 without node pinning
  So frameworks can pair global capacity with compute safely under concurrency and faults

  Scenario: Reusable external licences return to pool on task finish and task failure
    Given a Sim B cluster with CPU and GPU nodes and a reusable licence provider of 4 units
    When an opted-in HTTP framework runs 1 task to TASK_FINISHED and 1 task to TASK_FAILED
    Then pure-compute frameworks receive 0 external offers
    And all 4 reusable licence units become available again after task termination

  Scenario: Consumable 1000-credit pool drains to zero and settles partial usage without overspend
    Given a Sim B cluster with a consumable credit provider initialized to 1000 units in epoch "win-1"
    When an opted-in HTTP framework launches 50 tasks reserving 20 credits each
    Then 50 tasks complete with 0 overspend and 0 credits restored on task exit
    When the provider refills 100 credits and settles 16 of a 20-credit task reservation
    Then available credits equal 84 with 0 conservation violations

  Scenario: Reservation rejection prevents task launch and recovers held node compute
    Given a Sim B cluster where an external consumable reservation is rejected by the provider
    When an opted-in HTTP framework submits a joint ACCEPT for compute and consumable credits
    Then the controller emits TASK_DROPPED without launching on the node and recovers node compute

  Scenario: Lost reservation reply and pre-dispatch controller restart recover without leaks or stale writes
    Given a Sim B cluster exercising lost UpdateOperationStatus and pre-dispatch controller failover
    When the provider fences obsolete controller IDs and replays unacknowledged reservations to the new controller
    Then lost replies still launch once and pre-dispatch stranded reservations are released cleanly

  Scenario: Epoch rollover isolates prior-window settlements and bounded leases prevent two-consumer starvation
    Given a Sim B cluster with in-flight reservations across an epoch rollover and a GPU-waiting contender
    When epoch "win-1" rolls over to "win-2" and an external offer lease expires on the blocked contender
    Then late "win-1" settlement never inflates "win-2" balance and the CPU-ready framework makes progress
