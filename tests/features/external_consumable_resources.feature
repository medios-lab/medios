Feature: Cluster-scoped consumable external resource pools
  As the Medios controller and allocator
  In order to schedule global API and token budgets across heterogeneous nodes without overspending or starving compute
  External consumable pools must use exclusive node-less offers, fail-closed joint acceptance, and authoritative provider settlement

  Scenario: DrainExact1000TokensAndGateUntilRollingRefill
    Given cluster nodes "2 cpu, 1 gpu" and an external consumable pool of 1000 tokens
    And an uninterested compute framework alongside an opted-in framework submitting 55 jobs of 20 tokens each
    When phase 1 runs for 120 allocation cycles
    Then phase 1 completes 50 external jobs with 1000 settled tokens and 0 available tokens
    And phase 1 gates 5 external jobs with 0 overspend events and 0 conservation violations
    And the uninterested framework receives 0 external offers and completes at least 80 compute jobs
    When a rolling refill adds 100 tokens and phase 2 runs for 30 allocation cycles
    Then final execution completes 55 external jobs with 1100 settled tokens and 0 available tokens

  Scenario: PartialSettlementReleasesUnusedWithoutDoubleDebit
    Given cluster nodes "2 cpu" and an external consumable pool of 1000 tokens
    And an opted-in framework submitting 62 jobs reserving 20 and spending 16 tokens plus 1 job of 8 tokens
    When the simulation runs for 220 allocation cycles
    Then final execution completes 63 external jobs with 1000 settled tokens and 0 available tokens
    And tokens recovered on task exit equal 0 and double-subtraction events equal 0
    And every recorded cycle satisfies pool and controller ledger conservation

  Scenario: ScarceGpuPlusGlobalBudgetComplementarity
    Given cluster nodes "3 cpu, 1 dual-gpu" and an external consumable pool of 1000 tokens
    And a CPU batch framework competing with an opted-in GPU framework submitting 50 GPU jobs of 20 tokens each
    When the simulation runs for 200 allocation cycles
    Then final execution completes 50 external jobs with 1000 settled tokens and 0 available tokens
    And all 50 GPU external jobs place on GPU nodes while declining incompatible CPU offers
    And external offer declines trigger 0 compute refusal filters and the CPU framework completes at least 100 compute jobs

  Scenario: AsyncPendingClaimCorrelationAndFailClosedGate
    Given cluster nodes "1 cpu" and an external consumable pool of 33 tokens
    When joint acceptance reserves 20 tokens for operation "op-1" before UPDATE_STATE arrives
    Then pre-sync controller offerable capacity equals 13 tokens across 1 pending claim
    And retrying reservation "op-1" for 20 tokens is idempotent with 0 extra debits and 13 provider tokens available
    When UPDATE_STATE delivers applied operation "op-1"
    Then post-sync pending claims equal 0 and controller offerable capacity equals 13 tokens
    When out-of-band spend reserves 8 tokens leaving 5 available against a stale 13-token offer requesting 10 tokens
    Then the stale joint acceptance fails closed launching 0 new tasks and preserving the live compute offer

  Scenario: StochasticShuffleInvarianceSweep
    Given 30 independent random node-shuffle replications of the 1000-token scenarios
    When all 30 replications execute to completion
    Then all 30 replications record 0 overspend events, 0 double-subtraction events, and 0 conservation violations
    And all 30 replications achieve exact target token settlement with 0 stranded gated jobs at completion
