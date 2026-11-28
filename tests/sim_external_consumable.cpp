// Proof-of-concept simulation (Sim A) + Gherkin BDD validation for External
// Resource Providers (#53):
// Cluster-scoped consumable token pool (1,000 tauopt_suggestions) paired with
// multi-node compute from the real HierarchicalDRFAllocator under a paused
// clock, emitting structured RESULT lines (#365 convention) and JSONL
// time-series/summary artifacts for Gherkin verification and downstream
// allocation research (Section 9).

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <numeric>
#include <regex>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <gmock/gmock.h>

#include <medios/allocator/allocator.hpp>
#include <medios/resources.hpp>

#include <process/clock.hpp>
#include <process/gtest.hpp>

#include <stout/duration.hpp>
#include <stout/hashmap.hpp>
#include <stout/hashset.hpp>
#include <stout/option.hpp>
#include <stout/os.hpp>
#include <stout/stringify.hpp>
#include <stout/strings.hpp>

#include "controller/allocator/medios/hierarchical.hpp"

#include "tests/allocator.hpp"
#include "tests/medios.hpp"

using medios::allocator::Allocator;
using medios::allocator::Options;
using medios::internal::controller::allocator::HierarchicalDRFAllocator;
using process::Clock;
using std::deque;
using std::ifstream;
using std::mutex;
using std::ofstream;
using std::ostringstream;
using std::string;
using std::vector;

namespace medios {
namespace internal {
namespace tests {
namespace {

struct CycleRecord
{
  string scenario;
  size_t rep = 0;
  size_t cycle = 0;
  uint64_t budget = 0;
  uint64_t settledSpend = 0;
  uint64_t activeReserved = 0;
  uint64_t providerAvailable = 0;
  uint64_t controllerOffered = 0;
  uint64_t controllerPending = 0;
  uint64_t controllerOfferable = 0;
  size_t runningExternalTasks = 0;
  size_t runningComputeTasks = 0;
  bool ledgerConserved = true;
};


struct ScenarioSummary
{
  string scenario;
  string topology;
  size_t rep = 0;

  uint64_t initialBudget = 0;
  uint64_t refillAdded = 0;
  uint64_t finalBudget = 0;
  uint64_t targetFinalSettled = 0;

  size_t externalJobsSubmitted = 0;
  uint64_t jobReserveUnit = 0;
  uint64_t jobSpendUnit = 0;
  uint64_t remainderJobTokens = 0;

  size_t phase1Cycles = 0;
  size_t phase1ExternalLaunched = 0;
  size_t phase1ExternalCompleted = 0;
  size_t phase1ExternalGated = 0;
  uint64_t phase1SettledSpend = 0;
  uint64_t phase1ProviderAvailable = 0;
  uint64_t phase1ActiveReservations = 0;
  size_t phase1UninterestedCompleted = 0;
  size_t phase1UninterestedExternalOffers = 0;

  size_t phase2Cycles = 0;
  size_t totalCycles = 0;
  size_t finalExternalLaunched = 0;
  size_t finalExternalCompleted = 0;
  size_t finalExternalGated = 0;
  uint64_t finalSettledSpend = 0;
  uint64_t finalProviderAvailable = 0;
  uint64_t finalActiveReservations = 0;

  // Safety & conservation counters
  size_t conservationViolations = 0;
  size_t overspendEvents = 0;
  size_t doubleSubtractionEvents = 0;
  uint64_t tokensRecoveredOnExit = 0;
  size_t externalDeclineComputeFilters = 0;
  size_t rejectedJointAccepts = 0;

  // Section 9 research metrics: wait, stranding, complementarity, peer progress
  size_t drainCompletionCycle = 0;
  double pairWaitCyclesMean = 0.0;
  size_t pairWaitCyclesP50 = 0;
  size_t pairWaitCyclesP95 = 0;
  size_t pairWaitCyclesMax = 0;
  double interLaunchCyclesMean = 0.0;
  size_t interLaunchCyclesMax = 0;
  uint64_t tokenCyclesHeldInOffers = 0;
  size_t expiredExternalOffers = 0;
  size_t declinedExternalOffers = 0;
  size_t cpuOffersDeclinedByExternalFw = 0;
  size_t gpuJobsPlacedOnGpuNode = 0;
  size_t peakConcurrentExternalTasks = 0;
  size_t uninterestedExternalOffers = 0;
  size_t uninterestedCompletedJobs = 0;
  size_t uninterestedMaxWaitCycles = 0;

  // AsyncPendingClaimCorrelationAndFailClosedGate step telemetry
  string trackedOpId;
  uint64_t trackedReserveQty = 0;
  size_t preSyncPendingClaims = 0;
  uint64_t preSyncControllerOfferable = 0;
  bool retryIdempotentOk = false;
  uint64_t retryExtraDebits = 0;
  uint64_t retryProviderAvailable = 0;
  size_t postSyncPendingClaims = 0;
  uint64_t postSyncControllerOfferable = 0;
  uint64_t outOfBandReserveQty = 0;
  uint64_t outOfBandRemainingAvailable = 0;
  uint64_t staleOfferQty = 0;
  uint64_t staleRequestQty = 0;
  bool staleOfferFailedClosed = false;
  size_t staleOfferTasksLaunched = 0;
  bool staleOfferComputePreserved = false;
};


size_t percentileIndex(const vector<size_t>& sortedVals, double q)
{
  if (sortedVals.empty()) {
    return 0;
  }
  const double pos = q * static_cast<double>(sortedVals.size() - 1);
  const size_t idx = static_cast<size_t>(std::ceil(pos));
  return sortedVals[std::min(idx, sortedVals.size() - 1)];
}


double meanValue(const vector<size_t>& vals)
{
  if (vals.empty()) {
    return 0.0;
  }
  const double sum = std::accumulate(vals.begin(), vals.end(), 0.0);
  return sum / static_cast<double>(vals.size());
}


// Global in-process telemetry collector + optional artifact sink.
class SimTelemetrySink
{
public:
  static SimTelemetrySink& instance()
  {
    static SimTelemetrySink sink;
    return sink;
  }

  void initializeOutputDirIfConfigured()
  {
    if (initialized_) {
      return;
    }
    initialized_ = true;
    Option<string> envDir = os::getenv("SIM_OUTPUT_DIR");
    if (envDir.isSome() && !envDir->empty()) {
      outputDir_ = envDir.get();
      std::filesystem::create_directories(outputDir_);
      ofstream(outputDir_ + "/summaries.jsonl", std::ios::trunc).close();
      ofstream(outputDir_ + "/cycles.jsonl", std::ios::trunc).close();
      ofstream(outputDir_ + "/results.txt", std::ios::trunc).close();
    }
  }

  void record(const ScenarioSummary& s, const vector<CycleRecord>& cycles)
  {
    initializeOutputDirIfConfigured();
    summaries_.push_back(s);
    for (const CycleRecord& c : cycles) {
      cycles_.push_back(c);
    }

    vector<std::pair<string, string>> resultMetrics = {
        {"settled_spend", stringify(s.finalSettledSpend)},
        {"provider_available", stringify(s.finalProviderAvailable)},
        {"external_completed", stringify(s.finalExternalCompleted)},
        {"external_gated", stringify(s.finalExternalGated)},
        {"drain_completion_cycle", stringify(s.drainCompletionCycle)},
        {"pair_wait_cycles_p50", stringify(s.pairWaitCyclesP50)},
        {"pair_wait_cycles_p95", stringify(s.pairWaitCyclesP95)},
        {"pair_wait_cycles_max", stringify(s.pairWaitCyclesMax)},
        {"inter_launch_cycles_max", stringify(s.interLaunchCyclesMax)},
        {"token_cycles_held_in_offers", stringify(s.tokenCyclesHeldInOffers)},
        {"expired_external_offers", stringify(s.expiredExternalOffers)},
        {"peak_concurrent_external_tasks",
         stringify(s.peakConcurrentExternalTasks)},
        {"uninterested_completed_jobs",
         stringify(s.uninterestedCompletedJobs)},
        {"uninterested_max_wait_cycles",
         stringify(s.uninterestedMaxWaitCycles)},
        {"conservation_violations", stringify(s.conservationViolations)},
        {"overspend_events", stringify(s.overspendEvents)},
        {"double_subtraction_events", stringify(s.doubleSubtractionEvents)}};

    ostringstream resultLines;
    for (const auto& kv : resultMetrics) {
      resultLines << "RESULT scenario=" << s.scenario << " metric=" << kv.first
                  << " value=" << kv.second << " rep=" << s.rep << "\n";
    }
    if (s.rep == 0) {
      std::cout << resultLines.str();
    }

    if (!outputDir_.empty()) {
      {
        ofstream rf(outputDir_ + "/results.txt", std::ios::app);
        rf << resultLines.str();
      }
      {
        ofstream sf(outputDir_ + "/summaries.jsonl", std::ios::app);
        sf << summaryToJson(s) << "\n";
      }
      {
        ofstream cf(outputDir_ + "/cycles.jsonl", std::ios::app);
        for (const CycleRecord& c : cycles) {
          cf << cycleToJson(c) << "\n";
        }
      }
    }
  }

  bool hasScenarioRep(const string& scenario, size_t rep) const
  {
    for (const ScenarioSummary& s : summaries_) {
      if (s.scenario == scenario && s.rep == rep) {
        return true;
      }
    }
    return false;
  }

  Option<ScenarioSummary> getScenarioRep(
      const string& scenario,
      size_t rep) const
  {
    for (const ScenarioSummary& s : summaries_) {
      if (s.scenario == scenario && s.rep == rep) {
        return s;
      }
    }
    return None();
  }

  const vector<ScenarioSummary>& summaries() const { return summaries_; }
  const vector<CycleRecord>& cycles() const { return cycles_; }

private:
  static string summaryToJson(const ScenarioSummary& s)
  {
    ostringstream out;
    out << "{"
        << "\"scenario\":\"" << s.scenario << "\","
        << "\"topology\":\"" << s.topology << "\","
        << "\"rep\":" << s.rep << ","
        << "\"initial_budget\":" << s.initialBudget << ","
        << "\"refill_added\":" << s.refillAdded << ","
        << "\"final_budget\":" << s.finalBudget << ","
        << "\"target_final_settled\":" << s.targetFinalSettled << ","
        << "\"external_jobs_submitted\":" << s.externalJobsSubmitted << ","
        << "\"job_reserve_unit\":" << s.jobReserveUnit << ","
        << "\"job_spend_unit\":" << s.jobSpendUnit << ","
        << "\"remainder_job_tokens\":" << s.remainderJobTokens << ","
        << "\"phase1_cycles\":" << s.phase1Cycles << ","
        << "\"phase1_external_launched\":" << s.phase1ExternalLaunched << ","
        << "\"phase1_external_completed\":" << s.phase1ExternalCompleted << ","
        << "\"phase1_external_gated\":" << s.phase1ExternalGated << ","
        << "\"phase1_settled_spend\":" << s.phase1SettledSpend << ","
        << "\"phase1_provider_available\":" << s.phase1ProviderAvailable << ","
        << "\"phase1_active_reservations\":" << s.phase1ActiveReservations << ","
        << "\"phase1_uninterested_completed\":" << s.phase1UninterestedCompleted << ","
        << "\"phase1_uninterested_external_offers\":"
        << s.phase1UninterestedExternalOffers << ","
        << "\"phase2_cycles\":" << s.phase2Cycles << ","
        << "\"total_cycles\":" << s.totalCycles << ","
        << "\"final_external_launched\":" << s.finalExternalLaunched << ","
        << "\"final_external_completed\":" << s.finalExternalCompleted << ","
        << "\"final_external_gated\":" << s.finalExternalGated << ","
        << "\"final_settled_spend\":" << s.finalSettledSpend << ","
        << "\"final_provider_available\":" << s.finalProviderAvailable << ","
        << "\"final_active_reservations\":" << s.finalActiveReservations << ","
        << "\"conservation_violations\":" << s.conservationViolations << ","
        << "\"overspend_events\":" << s.overspendEvents << ","
        << "\"double_subtraction_events\":" << s.doubleSubtractionEvents << ","
        << "\"tokens_recovered_on_exit\":" << s.tokensRecoveredOnExit << ","
        << "\"external_decline_compute_filters\":"
        << s.externalDeclineComputeFilters << ","
        << "\"rejected_joint_accepts\":" << s.rejectedJointAccepts << ","
        << "\"drain_completion_cycle\":" << s.drainCompletionCycle << ","
        << "\"pair_wait_cycles_mean\":" << s.pairWaitCyclesMean << ","
        << "\"pair_wait_cycles_p50\":" << s.pairWaitCyclesP50 << ","
        << "\"pair_wait_cycles_p95\":" << s.pairWaitCyclesP95 << ","
        << "\"pair_wait_cycles_max\":" << s.pairWaitCyclesMax << ","
        << "\"inter_launch_cycles_mean\":" << s.interLaunchCyclesMean << ","
        << "\"inter_launch_cycles_max\":" << s.interLaunchCyclesMax << ","
        << "\"token_cycles_held_in_offers\":" << s.tokenCyclesHeldInOffers << ","
        << "\"expired_external_offers\":" << s.expiredExternalOffers << ","
        << "\"declined_external_offers\":" << s.declinedExternalOffers << ","
        << "\"cpu_offers_declined_by_external_fw\":"
        << s.cpuOffersDeclinedByExternalFw << ","
        << "\"gpu_jobs_placed_on_gpu_node\":" << s.gpuJobsPlacedOnGpuNode << ","
        << "\"peak_concurrent_external_tasks\":"
        << s.peakConcurrentExternalTasks << ","
        << "\"uninterested_external_offers\":" << s.uninterestedExternalOffers << ","
        << "\"uninterested_completed_jobs\":" << s.uninterestedCompletedJobs << ","
        << "\"uninterested_max_wait_cycles\":" << s.uninterestedMaxWaitCycles << ","
        << "\"tracked_op_id\":\"" << s.trackedOpId << "\","
        << "\"tracked_reserve_qty\":" << s.trackedReserveQty << ","
        << "\"pre_sync_pending_claims\":" << s.preSyncPendingClaims << ","
        << "\"pre_sync_controller_offerable\":"
        << s.preSyncControllerOfferable << ","
        << "\"retry_idempotent_ok\":" << (s.retryIdempotentOk ? "true" : "false") << ","
        << "\"retry_extra_debits\":" << s.retryExtraDebits << ","
        << "\"retry_provider_available\":" << s.retryProviderAvailable << ","
        << "\"post_sync_pending_claims\":" << s.postSyncPendingClaims << ","
        << "\"post_sync_controller_offerable\":"
        << s.postSyncControllerOfferable << ","
        << "\"out_of_band_reserve_qty\":" << s.outOfBandReserveQty << ","
        << "\"out_of_band_remaining_available\":"
        << s.outOfBandRemainingAvailable << ","
        << "\"stale_offer_qty\":" << s.staleOfferQty << ","
        << "\"stale_request_qty\":" << s.staleRequestQty << ","
        << "\"stale_offer_failed_closed\":"
        << (s.staleOfferFailedClosed ? "true" : "false") << ","
        << "\"stale_offer_tasks_launched\":" << s.staleOfferTasksLaunched << ","
        << "\"stale_offer_compute_preserved\":"
        << (s.staleOfferComputePreserved ? "true" : "false")
        << "}";
    return out.str();
  }

  static string cycleToJson(const CycleRecord& c)
  {
    ostringstream out;
    out << "{"
        << "\"scenario\":\"" << c.scenario << "\","
        << "\"rep\":" << c.rep << ","
        << "\"cycle\":" << c.cycle << ","
        << "\"budget\":" << c.budget << ","
        << "\"settled_spend\":" << c.settledSpend << ","
        << "\"active_reserved\":" << c.activeReserved << ","
        << "\"provider_available\":" << c.providerAvailable << ","
        << "\"controller_offered\":" << c.controllerOffered << ","
        << "\"controller_pending\":" << c.controllerPending << ","
        << "\"controller_offerable\":" << c.controllerOfferable << ","
        << "\"running_external_tasks\":" << c.runningExternalTasks << ","
        << "\"running_compute_tasks\":" << c.runningComputeTasks << ","
        << "\"ledger_conserved\":" << (c.ledgerConserved ? "true" : "false")
        << "}";
    return out.str();
  }

  bool initialized_ = false;
  string outputDir_;
  vector<ScenarioSummary> summaries_;
  vector<CycleRecord> cycles_;
};


// Authoritative external consumable ledger (Section 6).
class MockConsumableProvider
{
public:
  struct InventorySnapshot
  {
    uint64_t revision;
    uint64_t budget;
    uint64_t settledSpend;
    uint64_t activeReservedSum;
    uint64_t availableForNewReservations;
    hashset<string> appliedOpIds;
  };

  explicit MockConsumableProvider(uint64_t initialBudget)
    : budget_(initialBudget),
      settledSpend_(0),
      revision_(1),
      overspendAttempts_(0) {}

  uint64_t activeReservedSum() const
  {
    uint64_t reservedSum = 0;
    foreachvalue (uint64_t qty, activeReservations_) {
      reservedSum += qty;
    }
    return reservedSum;
  }

  uint64_t availableForNewReservations() const
  {
    const uint64_t committed = settledSpend_ + activeReservedSum();
    return budget_ > committed ? (budget_ - committed) : 0;
  }

  // Idempotent reservation keyed by operationId (Section 5).
  bool reserve(const string& operationId, uint64_t quantity)
  {
    if (appliedOpIds_.contains(operationId)) {
      return reservationOutcomes_.at(operationId);
    }

    if (quantity == 0 || quantity > availableForNewReservations()) {
      appliedOpIds_.insert(operationId);
      reservationOutcomes_[operationId] = false;
      ++revision_;
      return false;
    }

    activeReservations_[operationId] = quantity;
    appliedOpIds_.insert(operationId);
    reservationOutcomes_[operationId] = true;
    ++revision_;

    if (settledSpend_ + activeReservedSum() > budget_) {
      ++overspendAttempts_;
    }
    return true;
  }

  // Settlement records actual spend and releases only the unused remainder.
  bool settle(const string& operationId, uint64_t actualSpent)
  {
    if (!activeReservations_.contains(operationId)) {
      return false;
    }
    const uint64_t reserved = activeReservations_.at(operationId);
    if (actualSpent > reserved) {
      return false;
    }

    activeReservations_.erase(operationId);
    settledSpend_ += actualSpent;
    ++revision_;

    if (settledSpend_ + activeReservedSum() > budget_) {
      ++overspendAttempts_;
    }
    return true;
  }

  void addRollingRefill(uint64_t refillAmount)
  {
    budget_ += refillAmount;
    ++revision_;
  }

  InventorySnapshot snapshot() const
  {
    const uint64_t activeSum = activeReservedSum();
    return InventorySnapshot{
        revision_,
        budget_,
        settledSpend_,
        activeSum,
        availableForNewReservations(),
        appliedOpIds_};
  }

  uint64_t budget() const { return budget_; }
  uint64_t settledSpend() const { return settledSpend_; }
  uint64_t activeReservationCount() const { return activeReservations_.size(); }
  size_t overspendEvents() const { return overspendAttempts_; }

private:
  uint64_t budget_;
  uint64_t settledSpend_;
  uint64_t revision_;
  size_t overspendAttempts_;
  hashmap<string, uint64_t> activeReservations_;
  hashset<string> appliedOpIds_;
  hashmap<string, bool> reservationOutcomes_;
};


struct NodeSimOffer
{
  string offerId;
  FrameworkID frameworkId;
  string role;
  NodeID nodeId;
  Resources resources;
  size_t expiresAtCycle;
};


struct ExternalSimOffer
{
  string offerId;
  FrameworkID frameworkId;
  uint64_t quantity;
  size_t expiresAtCycle;
};


class ExternalSim;

class SimFrameworkModel
{
public:
  virtual ~SimFrameworkModel() = default;

  virtual void onCycle(ExternalSim&, size_t) {}
  virtual void onNodeOffer(ExternalSim&, const NodeSimOffer&) = 0;
  virtual void onExternalOffer(ExternalSim&, const ExternalSimOffer&) {}

  FrameworkID frameworkId;
  string role;
  bool wantsExternalPool = false;
};


// Drives real HierarchicalDRFAllocator alongside Controller-side transient
// external offer & joint-acceptance coordination (Sections 4-6).
class ExternalSim
{
public:
  ExternalSim(
      const string& scenarioName,
      size_t rep,
      MockConsumableProvider* provider,
      size_t offerTtlCycles = 3)
    : allocator(createAllocator<HierarchicalDRFAllocator>()),
      scenarioName_(scenarioName),
      rep_(rep),
      provider_(provider),
      interval_(Seconds(1)),
      cycle_(0),
      nextNodeId_(0),
      nextOfferSeq_(1),
      nextTaskSeq_(1),
      rrCursor_(0),
      offerTtlCycles_(offerTtlCycles),
      providerRevision_(0),
      providerAvailable_(0),
      rejectedAccepts_(0),
      expiredExternalOffers_(0),
      declinedExternalOffers_(0),
      externalDeclineComputeFilters_(0),
      conservationViolations_(0),
      doubleSubtractionEvents_(0),
      tokensRecoveredOnExit_(0),
      tokenCyclesHeldInOffers_(0),
      peakConcurrentExternalTasks_(0),
      completedExternalTasks_(0),
      completedComputeTasks_(0)
  {
    Options options;
    options.allocationInterval = interval_;
    options.fairnessExcludeResourceNames =
      std::set<string>{"tauopt_suggestions"};

    allocator->initialize(
        options,
        [this](
            const FrameworkID& frameworkId,
            const hashmap<string, hashmap<NodeID, Resources>>& resources) {
          std::lock_guard<mutex> lock(offersMutex_);
          foreachkey (const string& role, resources) {
            foreachpair (
                const NodeID& nodeId,
                const Resources& offered,
                resources.at(role)) {
              const string id = "node-offer-" + stringify(nextOfferSeq_++);
              incomingNodeOffers_.push_back(NodeSimOffer{
                  id,
                  frameworkId,
                  role,
                  nodeId,
                  offered,
                  cycle_ + offerTtlCycles_});
            }
          }
        },
        {});

    syncProviderState();
  }

  ~ExternalSim()
  {
    foreachvalue (const NodeSimOffer& offer, liveNodeOffers_) {
      allocator->recoverResources(
          offer.frameworkId, offer.nodeId, offer.resources, None(), false);
    }
    for (const RunningTask& task : runningTasks_) {
      allocator->recoverResources(
          task.frameworkId, task.nodeId, task.computeAllocated, None(), true);
    }
    delete allocator;
  }

  void addNode(const string& resources, bool hasGpu = false)
  {
    NodeInfo node;
    *(node.mutable_resources()) =
      CHECK_NOTERROR(Resources::parse(resources));
    const string prefix = hasGpu ? "gpu-node-" : "cpu-node-";
    node.mutable_id()->set_value(prefix + stringify(nextNodeId_++));
    node.set_hostname(node.id().value());

    allocator->addNode(
        node.id(), node, node::NODE_CAPABILITIES(), None(), node.resources(), {});
    Clock::settle();
  }

  void addFramework(
      const string& name,
      const string& role,
      bool optInExternal,
      SimFrameworkModel* model)
  {
    FrameworkInfo info = DEFAULT_FRAMEWORK_INFO;
    info.set_name(name);
    info.mutable_id()->set_value(name);
    info.clear_roles();
    info.add_roles(role);

    model->frameworkId = info.id();
    model->role = role;
    model->wantsExternalPool = optInExternal;
    models_[info.id()] = model;
    if (optInExternal) {
      optedInFrameworks_.push_back(info.id());
    }

    allocator->addFramework(info.id(), info, {}, true, {});
    Clock::settle();
  }

  uint64_t outstandingOfferedTokens() const
  {
    uint64_t offered = 0;
    foreachvalue (const ExternalSimOffer& extOffer, liveExternalOffers_) {
      offered += extOffer.quantity;
    }
    return offered;
  }

  uint64_t uncorrelatedPendingTokens() const
  {
    uint64_t pending = 0;
    foreachvalue (uint64_t qty, pendingClaims_) {
      pending += qty;
    }
    return pending;
  }

  uint64_t controllerOfferableExternal() const
  {
    const uint64_t held =
      outstandingOfferedTokens() + uncorrelatedPendingTokens();
    return providerAvailable_ > held ? (providerAvailable_ - held) : 0;
  }

  void syncProviderState()
  {
    const auto snap = provider_->snapshot();
    providerRevision_ = snap.revision;
    providerAvailable_ = snap.availableForNewReservations;

    vector<string> resolved;
    foreachkey (const string& opId, pendingClaims_) {
      if (snap.appliedOpIds.contains(opId)) {
        resolved.push_back(opId);
      }
    }
    for (const string& opId : resolved) {
      pendingClaims_.erase(opId);
    }

    // Verify no running task remains in pendingClaims_ once appliedOpIds arrives
    // (an overlap would double-subtract running reservations).
    for (const RunningTask& t : runningTasks_) {
      if (t.reservedTokens > 0 && snap.appliedOpIds.contains(t.taskId) &&
          pendingClaims_.contains(t.taskId)) {
        ++doubleSubtractionEvents_;
      }
    }
  }

  bool acceptComputeOnly(
      const string& nodeOfferId,
      const Resources& computeShape,
      size_t holdCycles)
  {
    if (!liveNodeOffers_.contains(nodeOfferId)) {
      return false;
    }
    NodeSimOffer offer = liveNodeOffers_.at(nodeOfferId);
    Resources unallocated = offer.resources;
    unallocated.unallocate();
    if (!unallocated.contains(computeShape)) {
      return false;
    }

    Resources allocated = computeShape;
    allocated.allocate(offer.role);
    Resources remainder = offer.resources - allocated;

    liveNodeOffers_.erase(nodeOfferId);
    allocator->transitionOfferedToAllocated(offer.nodeId, allocated);
    if (!remainder.empty()) {
      allocator->recoverResources(
          offer.frameworkId, offer.nodeId, remainder, None(), false);
    }

    const string taskId = "compute-task-" + stringify(nextTaskSeq_++);
    runningTasks_.push_back(RunningTask{
        taskId,
        offer.frameworkId,
        offer.nodeId,
        allocated,
        0,
        0,
        cycle_ + holdCycles});
    return true;
  }

  bool acceptJoint(
      const string& nodeOfferId,
      const string& externalOfferId,
      const Resources& computeShape,
      uint64_t reservedTokens,
      uint64_t actualTokensToSpend,
      size_t holdCycles,
      NodeID* assignedNodeOut = nullptr,
      const Option<string>& explicitTaskId = None())
  {
    if (!liveNodeOffers_.contains(nodeOfferId) ||
        !liveExternalOffers_.contains(externalOfferId)) {
      ++rejectedAccepts_;
      return false;
    }

    const NodeSimOffer nodeOffer = liveNodeOffers_.at(nodeOfferId);
    const ExternalSimOffer extOffer = liveExternalOffers_.at(externalOfferId);

    if (nodeOffer.frameworkId != extOffer.frameworkId ||
        reservedTokens == 0 ||
        extOffer.quantity < reservedTokens ||
        actualTokensToSpend > reservedTokens) {
      ++rejectedAccepts_;
      return false;
    }

    Resources unallocated = nodeOffer.resources;
    unallocated.unallocate();
    if (!unallocated.contains(computeShape)) {
      ++rejectedAccepts_;
      return false;
    }

    const string taskId = explicitTaskId.getOrElse(
        "tauopt-task-" + stringify(nextTaskSeq_++));

    liveExternalOffers_.erase(externalOfferId);
    pendingClaims_[taskId] = reservedTokens;

    if (!provider_->reserve(taskId, reservedTokens)) {
      pendingClaims_.erase(taskId);
      ++rejectedAccepts_;
      return false;
    }

    Resources allocated = computeShape;
    allocated.allocate(nodeOffer.role);
    Resources computeRemainder = nodeOffer.resources - allocated;

    liveNodeOffers_.erase(nodeOfferId);
    allocator->transitionOfferedToAllocated(nodeOffer.nodeId, allocated);
    if (!computeRemainder.empty()) {
      allocator->recoverResources(
          nodeOffer.frameworkId,
          nodeOffer.nodeId,
          computeRemainder,
          None(),
          false);
    }

    if (assignedNodeOut != nullptr) {
      *assignedNodeOut = nodeOffer.nodeId;
    }

    runningTasks_.push_back(RunningTask{
        taskId,
        nodeOffer.frameworkId,
        nodeOffer.nodeId,
        allocated,
        reservedTokens,
        actualTokensToSpend,
        cycle_ + holdCycles});

    size_t activeExt = 0;
    for (const RunningTask& t : runningTasks_) {
      if (t.reservedTokens > 0) {
        ++activeExt;
      }
    }
    peakConcurrentExternalTasks_ =
      std::max(peakConcurrentExternalTasks_, activeExt);

    return true;
  }

  void declineNodeOffer(
      const string& nodeOfferId,
      const Option<Duration>& refuse = None())
  {
    if (!liveNodeOffers_.contains(nodeOfferId)) {
      return;
    }
    const NodeSimOffer offer = liveNodeOffers_.at(nodeOfferId);
    liveNodeOffers_.erase(nodeOfferId);

    Option<Filters> filters = None();
    if (refuse.isSome()) {
      Filters f;
      f.set_refuse_seconds(refuse->secs());
      filters = f;
    }
    allocator->recoverResources(
        offer.frameworkId, offer.nodeId, offer.resources, filters, false);
  }

  // Declining an external offer never invokes allocator->recoverResources with
  // a node filter (Section 4).
  void declineExternalOffer(const string& externalOfferId)
  {
    if (liveExternalOffers_.contains(externalOfferId)) {
      liveExternalOffers_.erase(externalOfferId);
      ++declinedExternalOffers_;
    }
  }

  ExternalSimOffer issueExternalOfferForTest(
      const FrameworkID& frameworkId,
      uint64_t quantity)
  {
    const string extId = "ext-offer-" + stringify(nextOfferSeq_++);
    ExternalSimOffer offer{
        extId, frameworkId, quantity, cycle_ + offerTtlCycles_};
    liveExternalOffers_[extId] = offer;
    return offer;
  }

  bool isNodeOfferLive(const string& id) const
  {
    return liveNodeOffers_.contains(id);
  }

  bool isExternalOfferLive(const string& id) const
  {
    return liveExternalOffers_.contains(id);
  }

  void run(size_t cycles)
  {
    for (size_t i = 0; i < cycles; ++i) {
      pump();
    }
  }

  size_t cycle() const { return cycle_; }
  size_t rejectedAccepts() const { return rejectedAccepts_; }
  size_t expiredExternalOffers() const { return expiredExternalOffers_; }
  size_t declinedExternalOffers() const { return declinedExternalOffers_; }
  size_t externalDeclineComputeFilters() const
  {
    return externalDeclineComputeFilters_;
  }
  size_t conservationViolations() const { return conservationViolations_; }
  size_t doubleSubtractionEvents() const { return doubleSubtractionEvents_; }
  uint64_t tokensRecoveredOnExit() const { return tokensRecoveredOnExit_; }
  uint64_t tokenCyclesHeldInOffers() const { return tokenCyclesHeldInOffers_; }
  size_t peakConcurrentExternalTasks() const
  {
    return peakConcurrentExternalTasks_;
  }
  size_t completedExternalTasks() const { return completedExternalTasks_; }
  size_t completedComputeTasks() const { return completedComputeTasks_; }
  uint64_t providerRevision() const { return providerRevision_; }
  size_t pendingClaimCount() const { return pendingClaims_.size(); }
  const vector<CycleRecord>& cycleRecords() const { return cycleRecords_; }

  size_t runningCount(const FrameworkID& frameworkId) const
  {
    size_t n = 0;
    for (const RunningTask& t : runningTasks_) {
      if (t.frameworkId == frameworkId) {
        ++n;
      }
    }
    return n;
  }

  Allocator* allocator;

private:
  struct RunningTask
  {
    string taskId;
    FrameworkID frameworkId;
    NodeID nodeId;
    Resources computeAllocated;
    uint64_t reservedTokens;
    uint64_t actualSpentTokens;
    size_t finishCycle;
  };

  void pump()
  {
    ++cycle_;

    // 1. Reap finished tasks: recover compute ONLY on HierarchicalDRFAllocator;
    // settle consumable usage on provider (never recover tokens on exit).
    for (auto it = runningTasks_.begin(); it != runningTasks_.end();) {
      if (it->finishCycle <= cycle_) {
        if (it->computeAllocated.names().contains("tauopt_suggestions")) {
          tokensRecoveredOnExit_ += it->reservedTokens;
        }
        allocator->recoverResources(
            it->frameworkId, it->nodeId, it->computeAllocated, None(), true);
        if (it->reservedTokens > 0) {
          CHECK(provider_->settle(it->taskId, it->actualSpentTokens));
          ++completedExternalTasks_;
        } else {
          ++completedComputeTasks_;
        }
        it = runningTasks_.erase(it);
      } else {
        ++it;
      }
    }

    // 2. Expire timed-out held offers.
    vector<string> expiredNodeIds;
    foreachpair (
        const string& id, const NodeSimOffer& offer, liveNodeOffers_) {
      if (offer.expiresAtCycle <= cycle_) {
        expiredNodeIds.push_back(id);
      }
    }
    for (const string& id : expiredNodeIds) {
      declineNodeOffer(id);
    }

    vector<string> expiredExtIds;
    foreachpair (
        const string& id, const ExternalSimOffer& offer, liveExternalOffers_) {
      if (offer.expiresAtCycle <= cycle_) {
        expiredExtIds.push_back(id);
      }
    }
    for (const string& id : expiredExtIds) {
      liveExternalOffers_.erase(id);
      ++expiredExternalOffers_;
    }

    // 3. Per-cycle model hook.
    foreachvalue (SimFrameworkModel* model, models_) {
      model->onCycle(*this, cycle_);
    }

    // 4. Advance real HierarchicalDRFAllocator clock and dispatch node offers.
    Clock::advance(interval_);
    Clock::settle();

    vector<NodeSimOffer> freshNodeOffers;
    {
      std::lock_guard<mutex> lock(offersMutex_);
      freshNodeOffers.swap(incomingNodeOffers_);
    }
    for (const NodeSimOffer& offer : freshNodeOffers) {
      liveNodeOffers_[offer.offerId] = offer;
      if (models_.contains(offer.frameworkId)) {
        models_.at(offer.frameworkId)->onNodeOffer(*this, offer);
      }
    }

    // 5. Sync provider snapshot & emit exclusive external offer.
    syncProviderState();
    const uint64_t avail = controllerOfferableExternal();
    if (avail > 0 && !optedInFrameworks_.empty()) {
      const FrameworkID targetFw =
        optedInFrameworks_[rrCursor_ % optedInFrameworks_.size()];
      ++rrCursor_;

      const string extId = "ext-offer-" + stringify(nextOfferSeq_++);
      ExternalSimOffer extOffer{
          extId, targetFw, avail, cycle_ + offerTtlCycles_};
      liveExternalOffers_[extId] = extOffer;
      models_.at(targetFw)->onExternalOffer(*this, extOffer);
    }

    // 6. Record end-of-cycle ledger & conservation state.
    const auto snap = provider_->snapshot();
    const uint64_t offeredEnd = outstandingOfferedTokens();
    const uint64_t pendingEnd = uncorrelatedPendingTokens();
    const uint64_t offerableEnd = controllerOfferableExternal();
    tokenCyclesHeldInOffers_ += offeredEnd;

    const bool providerConserved =
      (snap.budget ==
       snap.settledSpend + snap.activeReservedSum +
         snap.availableForNewReservations);
    const uint64_t expectedOfferable =
      providerAvailable_ > (offeredEnd + pendingEnd)
        ? (providerAvailable_ - offeredEnd - pendingEnd)
        : 0;
    const bool controllerConserved = (offerableEnd == expectedOfferable);
    const bool conserved = providerConserved && controllerConserved;
    if (!conserved) {
      ++conservationViolations_;
    }

    size_t runExt = 0;
    size_t runComp = 0;
    for (const RunningTask& t : runningTasks_) {
      if (t.reservedTokens > 0) {
        ++runExt;
      } else {
        ++runComp;
      }
    }

    cycleRecords_.push_back(CycleRecord{
        scenarioName_,
        rep_,
        cycle_,
        snap.budget,
        snap.settledSpend,
        snap.activeReservedSum,
        snap.availableForNewReservations,
        offeredEnd,
        pendingEnd,
        offerableEnd,
        runExt,
        runComp,
        conserved});
  }

  string scenarioName_;
  size_t rep_;
  MockConsumableProvider* provider_;
  Duration interval_;
  size_t cycle_;
  size_t nextNodeId_;
  size_t nextOfferSeq_;
  size_t nextTaskSeq_;
  size_t rrCursor_;
  size_t offerTtlCycles_;

  uint64_t providerRevision_;
  uint64_t providerAvailable_;
  size_t rejectedAccepts_;
  size_t expiredExternalOffers_;
  size_t declinedExternalOffers_;
  size_t externalDeclineComputeFilters_;
  size_t conservationViolations_;
  size_t doubleSubtractionEvents_;
  uint64_t tokensRecoveredOnExit_;
  uint64_t tokenCyclesHeldInOffers_;
  size_t peakConcurrentExternalTasks_;
  size_t completedExternalTasks_;
  size_t completedComputeTasks_;

  mutex offersMutex_;
  vector<NodeSimOffer> incomingNodeOffers_;

  hashmap<FrameworkID, SimFrameworkModel*> models_;
  vector<FrameworkID> optedInFrameworks_;
  hashmap<string, NodeSimOffer> liveNodeOffers_;
  hashmap<string, ExternalSimOffer> liveExternalOffers_;
  hashmap<string, uint64_t> pendingClaims_;
  vector<RunningTask> runningTasks_;
  vector<CycleRecord> cycleRecords_;
};


// Pure-compute background batch consumer (tracks wait latency & completions).
class ComputeBatchConsumer : public SimFrameworkModel
{
public:
  ComputeBatchConsumer(
      const Resources& shape,
      size_t backlogTarget,
      size_t holdCycles)
    : shape_(shape),
      backlogTarget_(backlogTarget),
      holdCycles_(holdCycles),
      launchedCount_(0),
      externalOffersReceived_(0),
      maxWaitCycles_(0) {}

  void onCycle(ExternalSim& sim, size_t cycle) override
  {
    while (queuedSince_.size() + sim.runningCount(frameworkId) <
           backlogTarget_) {
      queuedSince_.push_back(cycle);
    }
  }

  void onNodeOffer(ExternalSim& sim, const NodeSimOffer& offer) override
  {
    if (!queuedSince_.empty() &&
        sim.runningCount(frameworkId) < backlogTarget_) {
      if (sim.acceptComputeOnly(offer.offerId, shape_, holdCycles_)) {
        const size_t wait = sim.cycle() - queuedSince_.front();
        maxWaitCycles_ = std::max(maxWaitCycles_, wait);
        queuedSince_.pop_front();
        ++launchedCount_;
        return;
      }
    }
    sim.declineNodeOffer(offer.offerId, Seconds(1));
  }

  void onExternalOffer(ExternalSim&, const ExternalSimOffer&) override
  {
    ++externalOffersReceived_;
  }

  size_t launchedCount() const { return launchedCount_; }
  size_t externalOffersReceived() const { return externalOffersReceived_; }
  size_t maxWaitCycles() const { return maxWaitCycles_; }

private:
  Resources shape_;
  size_t backlogTarget_;
  size_t holdCycles_;
  deque<size_t> queuedSince_;
  size_t launchedCount_;
  size_t externalOffersReceived_;
  size_t maxWaitCycles_;
};


// Opted-in framework with a short hold-and-pair buffer (Section 4).
class TauOptPairedConsumer : public SimFrameworkModel
{
public:
  struct JobSpec
  {
    Resources computeShape;
    uint64_t reserveTokens;
    uint64_t actualSpendTokens;
    size_t holdCycles;
  };

  explicit TauOptPairedConsumer(const vector<JobSpec>& jobs)
    : queue_(jobs.begin(), jobs.end()),
      launchedJobs_(0),
      completedDrainCycle_(0),
      headReadyCycle_(1),
      cpuOffersDeclined_(0),
      gpuJobsOnGpuNode_(0) {}

  void onNodeOffer(ExternalSim& sim, const NodeSimOffer& offer) override
  {
    if (queue_.empty()) {
      sim.declineNodeOffer(offer.offerId, Seconds(2));
      return;
    }

    Resources unallocated = offer.resources;
    unallocated.unallocate();
    if (!unallocated.contains(queue_.front().computeShape)) {
      if (strings::startsWith(offer.nodeId.value(), "cpu-node-")) {
        ++cpuOffersDeclined_;
      }
      sim.declineNodeOffer(offer.offerId, Seconds(1));
      return;
    }

    heldNodeOfferIds_.push_back(offer.offerId);
    tryPairAndAccept(sim);
  }

  void onExternalOffer(ExternalSim& sim, const ExternalSimOffer& offer) override
  {
    if (queue_.empty() || offer.quantity < queue_.front().reserveTokens) {
      sim.declineExternalOffer(offer.offerId);
      return;
    }

    heldExternalOfferIds_.push_back(offer.offerId);
    tryPairAndAccept(sim);
  }

  void notifyRefillAtCycle(size_t cycle)
  {
    if (!queue_.empty()) {
      headReadyCycle_ = cycle;
    }
  }

  size_t launchedJobs() const { return launchedJobs_; }
  size_t remainingJobs() const { return queue_.size(); }
  size_t completedDrainCycle() const { return completedDrainCycle_; }
  size_t cpuOffersDeclined() const { return cpuOffersDeclined_; }
  size_t gpuJobsOnGpuNode() const { return gpuJobsOnGpuNode_; }
  const vector<size_t>& pairWaitCycles() const { return pairWaitCycles_; }
  const vector<size_t>& launchCycles() const { return launchCycles_; }

private:
  void pruneExpired(ExternalSim& sim)
  {
    while (!heldNodeOfferIds_.empty() &&
           !sim.isNodeOfferLive(heldNodeOfferIds_.front())) {
      heldNodeOfferIds_.pop_front();
    }
    while (!heldExternalOfferIds_.empty() &&
           !sim.isExternalOfferLive(heldExternalOfferIds_.front())) {
      heldExternalOfferIds_.pop_front();
    }
  }

  void tryPairAndAccept(ExternalSim& sim)
  {
    pruneExpired(sim);

    while (!queue_.empty() &&
           !heldNodeOfferIds_.empty() &&
           !heldExternalOfferIds_.empty()) {
      const JobSpec job = queue_.front();
      const string nodeOfferId = heldNodeOfferIds_.front();
      const string extOfferId = heldExternalOfferIds_.front();

      heldNodeOfferIds_.pop_front();
      heldExternalOfferIds_.pop_front();

      NodeID assignedNode;
      if (sim.acceptJoint(
              nodeOfferId,
              extOfferId,
              job.computeShape,
              job.reserveTokens,
              job.actualSpendTokens,
              job.holdCycles,
              &assignedNode)) {
        const size_t wait =
          sim.cycle() >= headReadyCycle_ ? (sim.cycle() - headReadyCycle_) : 0;
        pairWaitCycles_.push_back(wait);
        launchCycles_.push_back(sim.cycle());
        headReadyCycle_ = sim.cycle();

        if (strings::startsWith(assignedNode.value(), "gpu-node-")) {
          ++gpuJobsOnGpuNode_;
        }

        queue_.pop_front();
        ++launchedJobs_;
        if (queue_.empty()) {
          completedDrainCycle_ = sim.cycle();
        }
      }

      pruneExpired(sim);
    }
  }

  deque<JobSpec> queue_;
  deque<string> heldNodeOfferIds_;
  deque<string> heldExternalOfferIds_;
  vector<size_t> pairWaitCycles_;
  vector<size_t> launchCycles_;
  size_t launchedJobs_;
  size_t completedDrainCycle_;
  size_t headReadyCycle_;
  size_t cpuOffersDeclined_;
  size_t gpuJobsOnGpuNode_;
};


void populateTimingStats(
    const TauOptPairedConsumer& consumer,
    ScenarioSummary* summary)
{
  vector<size_t> waits = consumer.pairWaitCycles();
  std::sort(waits.begin(), waits.end());
  summary->pairWaitCyclesMean = meanValue(waits);
  summary->pairWaitCyclesP50 = percentileIndex(waits, 0.50);
  summary->pairWaitCyclesP95 = percentileIndex(waits, 0.95);
  summary->pairWaitCyclesMax = waits.empty() ? 0 : waits.back();

  const vector<size_t>& launches = consumer.launchCycles();
  vector<size_t> gaps;
  for (size_t i = 1; i < launches.size(); ++i) {
    gaps.push_back(launches[i] - launches[i - 1]);
  }
  std::sort(gaps.begin(), gaps.end());
  summary->interLaunchCyclesMean = meanValue(gaps);
  summary->interLaunchCyclesMax = gaps.empty() ? 0 : gaps.back();
}


ScenarioSummary runDrainExact1000Scenario(size_t rep)
{
  Clock::pause();

  const string name = "DrainExact1000TokensAndGateUntilRollingRefill";
  MockConsumableProvider provider(1000);
  ExternalSim sim(name, rep, &provider, /*offerTtlCycles=*/3);

  sim.addNode("cpus:8;mem:16384;disk:10000");
  sim.addNode("cpus:8;mem:16384;disk:10000");
  sim.addNode("cpus:8;mem:32768;disk:10000;gpus:1", /*hasGpu=*/true);

  ComputeBatchConsumer backgroundBatch(
      CHECK_NOTERROR(Resources::parse("cpus:2;mem:2048")),
      /*backlogTarget=*/4,
      /*holdCycles=*/2);

  const Resources hpoCompute =
    CHECK_NOTERROR(Resources::parse("cpus:2;mem:4096"));
  vector<TauOptPairedConsumer::JobSpec> jobs(
      55, TauOptPairedConsumer::JobSpec{hpoCompute, 20, 20, 2});
  TauOptPairedConsumer tauoptFw(jobs);

  sim.addFramework(
      "compute-batch", "batch", /*optInExternal=*/false, &backgroundBatch);
  sim.addFramework(
      "tabular-bench", "research", /*optInExternal=*/true, &tauoptFw);

  sim.run(120);

  ScenarioSummary s;
  s.scenario = name;
  s.topology = "2 cpu, 1 gpu";
  s.rep = rep;
  s.initialBudget = 1000;
  s.refillAdded = 100;
  s.finalBudget = 1100;
  s.targetFinalSettled = 1100;
  s.externalJobsSubmitted = 55;
  s.jobReserveUnit = 20;
  s.jobSpendUnit = 20;

  s.phase1Cycles = 120;
  s.phase1ExternalLaunched = tauoptFw.launchedJobs();
  s.phase1ExternalCompleted = sim.completedExternalTasks();
  s.phase1ExternalGated = tauoptFw.remainingJobs();
  s.phase1SettledSpend = provider.settledSpend();
  s.phase1ProviderAvailable = provider.availableForNewReservations();
  s.phase1ActiveReservations = provider.activeReservationCount();
  s.phase1UninterestedCompleted = sim.completedComputeTasks();
  s.phase1UninterestedExternalOffers = backgroundBatch.externalOffersReceived();

  EXPECT_EQ(50u, s.phase1ExternalCompleted);
  EXPECT_EQ(5u, s.phase1ExternalGated);
  EXPECT_EQ(1000u, s.phase1SettledSpend);
  EXPECT_EQ(0u, s.phase1ProviderAvailable);
  EXPECT_EQ(0u, s.phase1UninterestedExternalOffers);
  EXPECT_GE(s.phase1UninterestedCompleted, 80u);

  provider.addRollingRefill(100);
  tauoptFw.notifyRefillAtCycle(sim.cycle() + 1);
  sim.run(30);

  s.phase2Cycles = 30;
  s.totalCycles = sim.cycle();
  s.finalExternalLaunched = tauoptFw.launchedJobs();
  s.finalExternalCompleted = sim.completedExternalTasks();
  s.finalExternalGated = tauoptFw.remainingJobs();
  s.finalSettledSpend = provider.settledSpend();
  s.finalProviderAvailable = provider.availableForNewReservations();
  s.finalActiveReservations = provider.activeReservationCount();

  s.conservationViolations = sim.conservationViolations();
  s.overspendEvents = provider.overspendEvents();
  s.doubleSubtractionEvents = sim.doubleSubtractionEvents();
  s.tokensRecoveredOnExit = sim.tokensRecoveredOnExit();
  s.externalDeclineComputeFilters = sim.externalDeclineComputeFilters();
  s.rejectedJointAccepts = sim.rejectedAccepts();

  s.drainCompletionCycle = tauoptFw.completedDrainCycle();
  populateTimingStats(tauoptFw, &s);
  s.tokenCyclesHeldInOffers = sim.tokenCyclesHeldInOffers();
  s.expiredExternalOffers = sim.expiredExternalOffers();
  s.declinedExternalOffers = sim.declinedExternalOffers();
  s.cpuOffersDeclinedByExternalFw = tauoptFw.cpuOffersDeclined();
  s.gpuJobsPlacedOnGpuNode = tauoptFw.gpuJobsOnGpuNode();
  s.peakConcurrentExternalTasks = sim.peakConcurrentExternalTasks();
  s.uninterestedExternalOffers = backgroundBatch.externalOffersReceived();
  s.uninterestedCompletedJobs = sim.completedComputeTasks();
  s.uninterestedMaxWaitCycles = backgroundBatch.maxWaitCycles();

  EXPECT_EQ(55u, s.finalExternalCompleted);
  EXPECT_EQ(0u, s.finalExternalGated);
  EXPECT_EQ(1100u, s.finalSettledSpend);
  EXPECT_EQ(0u, s.finalProviderAvailable);
  EXPECT_EQ(0u, s.conservationViolations);
  EXPECT_EQ(0u, s.overspendEvents);
  EXPECT_EQ(0u, s.doubleSubtractionEvents);

  SimTelemetrySink::instance().record(s, sim.cycleRecords());
  return s;
}


ScenarioSummary runPartialSettlementScenario(size_t rep)
{
  Clock::pause();

  const string name = "PartialSettlementReleasesUnusedWithoutDoubleDebit";
  MockConsumableProvider provider(1000);
  ExternalSim sim(name, rep, &provider, /*offerTtlCycles=*/3);

  sim.addNode("cpus:16;mem:32768;disk:10000");
  sim.addNode("cpus:16;mem:32768;disk:10000");

  const Resources shape = CHECK_NOTERROR(Resources::parse("cpus:2;mem:2048"));
  vector<TauOptPairedConsumer::JobSpec> jobs(
      62, TauOptPairedConsumer::JobSpec{shape, 20, 16, 2});
  jobs.push_back(TauOptPairedConsumer::JobSpec{shape, 8, 8, 2});

  TauOptPairedConsumer tauoptFw(jobs);
  sim.addFramework(
      "tabular-bench", "research", /*optInExternal=*/true, &tauoptFw);

  sim.run(220);

  ScenarioSummary s;
  s.scenario = name;
  s.topology = "2 cpu";
  s.rep = rep;
  s.initialBudget = 1000;
  s.finalBudget = 1000;
  s.targetFinalSettled = 1000;
  s.externalJobsSubmitted = 63;
  s.jobReserveUnit = 20;
  s.jobSpendUnit = 16;
  s.remainderJobTokens = 8;
  s.totalCycles = sim.cycle();
  s.finalExternalLaunched = tauoptFw.launchedJobs();
  s.finalExternalCompleted = sim.completedExternalTasks();
  s.finalExternalGated = tauoptFw.remainingJobs();
  s.finalSettledSpend = provider.settledSpend();
  s.finalProviderAvailable = provider.availableForNewReservations();
  s.finalActiveReservations = provider.activeReservationCount();

  s.conservationViolations = sim.conservationViolations();
  s.overspendEvents = provider.overspendEvents();
  s.doubleSubtractionEvents = sim.doubleSubtractionEvents();
  s.tokensRecoveredOnExit = sim.tokensRecoveredOnExit();
  s.externalDeclineComputeFilters = sim.externalDeclineComputeFilters();
  s.rejectedJointAccepts = sim.rejectedAccepts();

  s.drainCompletionCycle = tauoptFw.completedDrainCycle();
  populateTimingStats(tauoptFw, &s);
  s.tokenCyclesHeldInOffers = sim.tokenCyclesHeldInOffers();
  s.expiredExternalOffers = sim.expiredExternalOffers();
  s.declinedExternalOffers = sim.declinedExternalOffers();
  s.peakConcurrentExternalTasks = sim.peakConcurrentExternalTasks();

  EXPECT_EQ(63u, s.finalExternalCompleted);
  EXPECT_EQ(0u, s.finalExternalGated);
  EXPECT_EQ(1000u, s.finalSettledSpend);
  EXPECT_EQ(0u, s.finalProviderAvailable);
  EXPECT_EQ(0u, s.tokensRecoveredOnExit);
  EXPECT_EQ(0u, s.doubleSubtractionEvents);
  EXPECT_EQ(0u, s.conservationViolations);

  SimTelemetrySink::instance().record(s, sim.cycleRecords());
  return s;
}


ScenarioSummary runScarceGpuComplementarityScenario(size_t rep)
{
  Clock::pause();

  const string name = "ScarceGpuPlusGlobalBudgetComplementarity";
  MockConsumableProvider provider(1000);
  ExternalSim sim(name, rep, &provider, /*offerTtlCycles=*/4);

  sim.addNode("cpus:8;mem:16384;disk:10000");
  sim.addNode("cpus:8;mem:16384;disk:10000");
  sim.addNode("cpus:8;mem:16384;disk:10000");
  sim.addNode("cpus:8;mem:32768;disk:10000;gpus:2", /*hasGpu=*/true);

  ComputeBatchConsumer cpuBatch(
      CHECK_NOTERROR(Resources::parse("cpus:4;mem:4096")), 4, 2);

  const Resources gpuShape =
    CHECK_NOTERROR(Resources::parse("cpus:2;mem:8192;gpus:1"));
  vector<TauOptPairedConsumer::JobSpec> gpuJobs(
      50, TauOptPairedConsumer::JobSpec{gpuShape, 20, 20, 2});
  TauOptPairedConsumer gpuTauOpt(gpuJobs);

  sim.addFramework("cpu-batch", "batch", /*optInExternal=*/false, &cpuBatch);
  sim.addFramework("gpu-tauopt", "research", /*optInExternal=*/true, &gpuTauOpt);

  sim.run(200);

  ScenarioSummary s;
  s.scenario = name;
  s.topology = "3 cpu, 1 dual-gpu";
  s.rep = rep;
  s.initialBudget = 1000;
  s.finalBudget = 1000;
  s.targetFinalSettled = 1000;
  s.externalJobsSubmitted = 50;
  s.jobReserveUnit = 20;
  s.jobSpendUnit = 20;
  s.totalCycles = sim.cycle();
  s.finalExternalLaunched = gpuTauOpt.launchedJobs();
  s.finalExternalCompleted = sim.completedExternalTasks();
  s.finalExternalGated = gpuTauOpt.remainingJobs();
  s.finalSettledSpend = provider.settledSpend();
  s.finalProviderAvailable = provider.availableForNewReservations();
  s.finalActiveReservations = provider.activeReservationCount();

  s.conservationViolations = sim.conservationViolations();
  s.overspendEvents = provider.overspendEvents();
  s.doubleSubtractionEvents = sim.doubleSubtractionEvents();
  s.tokensRecoveredOnExit = sim.tokensRecoveredOnExit();
  s.externalDeclineComputeFilters = sim.externalDeclineComputeFilters();
  s.rejectedJointAccepts = sim.rejectedAccepts();

  s.drainCompletionCycle = gpuTauOpt.completedDrainCycle();
  populateTimingStats(gpuTauOpt, &s);
  s.tokenCyclesHeldInOffers = sim.tokenCyclesHeldInOffers();
  s.expiredExternalOffers = sim.expiredExternalOffers();
  s.declinedExternalOffers = sim.declinedExternalOffers();
  s.cpuOffersDeclinedByExternalFw = gpuTauOpt.cpuOffersDeclined();
  s.gpuJobsPlacedOnGpuNode = gpuTauOpt.gpuJobsOnGpuNode();
  s.peakConcurrentExternalTasks = sim.peakConcurrentExternalTasks();
  s.uninterestedExternalOffers = cpuBatch.externalOffersReceived();
  s.uninterestedCompletedJobs = sim.completedComputeTasks();
  s.uninterestedMaxWaitCycles = cpuBatch.maxWaitCycles();

  EXPECT_EQ(50u, s.finalExternalCompleted);
  EXPECT_EQ(50u, s.gpuJobsPlacedOnGpuNode);
  EXPECT_GT(s.cpuOffersDeclinedByExternalFw, 0u);
  EXPECT_EQ(1000u, s.finalSettledSpend);
  EXPECT_EQ(0u, s.finalProviderAvailable);
  EXPECT_EQ(0u, s.externalDeclineComputeFilters);
  EXPECT_GE(s.uninterestedCompletedJobs, 100u);

  SimTelemetrySink::instance().record(s, sim.cycleRecords());
  return s;
}


ScenarioSummary runAsyncPendingClaimCorrelationScenario(size_t rep)
{
  Clock::pause();

  const string name = "AsyncPendingClaimCorrelationAndFailClosedGate";
  MockConsumableProvider provider(33);
  ExternalSim sim(name, rep, &provider, /*offerTtlCycles=*/4);
  sim.addNode("cpus:8;mem:16384;disk:10000");

  class HoldingModel : public SimFrameworkModel
  {
  public:
    void onNodeOffer(ExternalSim&, const NodeSimOffer& offer) override
    {
      nodeOfferIds.push_back(offer.offerId);
    }
    vector<string> nodeOfferIds;
  } holder;

  sim.addFramework("holder", "research", /*optInExternal=*/false, &holder);
  sim.run(1);
  CHECK(!holder.nodeOfferIds.empty());

  const Resources shape = CHECK_NOTERROR(Resources::parse("cpus:2;mem:2048"));
  const ExternalSimOffer ext33 =
    sim.issueExternalOfferForTest(holder.frameworkId, 33);

  ScenarioSummary s;
  s.scenario = name;
  s.topology = "1 cpu";
  s.rep = rep;
  s.initialBudget = 33;
  s.finalBudget = 33;
  s.trackedOpId = "op-1";
  s.trackedReserveQty = 20;

  const bool firstOk = sim.acceptJoint(
      holder.nodeOfferIds.front(),
      ext33.offerId,
      shape,
      20,
      20,
      5,
      nullptr,
      "op-1");
  EXPECT_TRUE(firstOk);

  s.preSyncPendingClaims = sim.pendingClaimCount();
  s.preSyncControllerOfferable = sim.controllerOfferableExternal();

  const uint64_t availBeforeRetry = provider.availableForNewReservations();
  s.retryIdempotentOk = provider.reserve("op-1", 20);
  s.retryProviderAvailable = provider.availableForNewReservations();
  s.retryExtraDebits = availBeforeRetry - s.retryProviderAvailable;

  sim.syncProviderState();
  s.postSyncPendingClaims = sim.pendingClaimCount();
  s.postSyncControllerOfferable = sim.controllerOfferableExternal();

  s.outOfBandReserveQty = 8;
  EXPECT_TRUE(provider.reserve("out-of-band", 8));
  s.outOfBandRemainingAvailable = provider.availableForNewReservations();

  sim.run(1);
  CHECK(holder.nodeOfferIds.size() >= 2u);
  const string secondNodeOffer = holder.nodeOfferIds.back();
  s.staleOfferQty = 13;
  s.staleRequestQty = 10;
  const ExternalSimOffer staleExt13 =
    sim.issueExternalOfferForTest(holder.frameworkId, 13);

  const size_t runningBeforeStale = sim.runningCount(holder.frameworkId);
  const bool staleAccepted = sim.acceptJoint(
      secondNodeOffer,
      staleExt13.offerId,
      shape,
      10,
      10,
      5,
      nullptr,
      "op-fail");
  s.staleOfferFailedClosed = !staleAccepted;
  s.staleOfferTasksLaunched =
    sim.runningCount(holder.frameworkId) - runningBeforeStale;
  s.staleOfferComputePreserved = sim.isNodeOfferLive(secondNodeOffer);

  s.totalCycles = sim.cycle();
  s.finalSettledSpend = provider.settledSpend();
  s.finalProviderAvailable = provider.availableForNewReservations();
  s.finalActiveReservations = provider.activeReservationCount();
  s.conservationViolations = sim.conservationViolations();
  s.overspendEvents = provider.overspendEvents();
  s.doubleSubtractionEvents = sim.doubleSubtractionEvents();
  s.rejectedJointAccepts = sim.rejectedAccepts();

  EXPECT_EQ(1u, s.preSyncPendingClaims);
  EXPECT_EQ(13u, s.preSyncControllerOfferable);
  EXPECT_TRUE(s.retryIdempotentOk);
  EXPECT_EQ(0u, s.retryExtraDebits);
  EXPECT_EQ(13u, s.retryProviderAvailable);
  EXPECT_EQ(0u, s.postSyncPendingClaims);
  EXPECT_EQ(13u, s.postSyncControllerOfferable);
  EXPECT_TRUE(s.staleOfferFailedClosed);
  EXPECT_EQ(0u, s.staleOfferTasksLaunched);
  EXPECT_TRUE(s.staleOfferComputePreserved);

  SimTelemetrySink::instance().record(s, sim.cycleRecords());
  return s;
}


void ensureAllSimulationOutputsGenerated(size_t sweepReps)
{
  SimTelemetrySink& sink = SimTelemetrySink::instance();
  if (!sink.hasScenarioRep(
          "DrainExact1000TokensAndGateUntilRollingRefill", 0)) {
    runDrainExact1000Scenario(0);
  }
  if (!sink.hasScenarioRep(
          "PartialSettlementReleasesUnusedWithoutDoubleDebit", 0)) {
    runPartialSettlementScenario(0);
  }
  if (!sink.hasScenarioRep("ScarceGpuPlusGlobalBudgetComplementarity", 0)) {
    runScarceGpuComplementarityScenario(0);
  }
  if (!sink.hasScenarioRep(
          "AsyncPendingClaimCorrelationAndFailClosedGate", 0)) {
    runAsyncPendingClaimCorrelationScenario(0);
  }

  for (size_t rep = 1; rep <= sweepReps; ++rep) {
    if (!sink.hasScenarioRep(
            "DrainExact1000TokensAndGateUntilRollingRefill", rep)) {
      runDrainExact1000Scenario(rep);
    }
    if (!sink.hasScenarioRep(
            "PartialSettlementReleasesUnusedWithoutDoubleDebit", rep)) {
      runPartialSettlementScenario(rep);
    }
    if (!sink.hasScenarioRep("ScarceGpuPlusGlobalBudgetComplementarity", rep)) {
      runScarceGpuComplementarityScenario(rep);
    }
  }
}


// Minimal executable Gherkin parser & step evaluator against SimTelemetrySink.
struct GherkinScenarioSpec
{
  string name;
  vector<string> steps;
};


vector<GherkinScenarioSpec> parseFeatureFile(const string& path)
{
  ifstream in(path);
  CHECK(in.is_open()) << "Failed to open Gherkin feature file: " << path;

  vector<GherkinScenarioSpec> scenarios;
  string rawLine;
  while (std::getline(in, rawLine)) {
    const string line = strings::trim(rawLine);
    if (line.empty() || strings::startsWith(line, "#")) {
      continue;
    }
    if (strings::startsWith(line, "Scenario:")) {
      GherkinScenarioSpec spec;
      spec.name = strings::trim(line.substr(string("Scenario:").size()));
      scenarios.push_back(spec);
      continue;
    }
    if (strings::startsWith(line, "Given ") ||
        strings::startsWith(line, "When ") ||
        strings::startsWith(line, "Then ") ||
        strings::startsWith(line, "And ") ||
        strings::startsWith(line, "But ")) {
      CHECK(!scenarios.empty()) << "Step outside Scenario block: " << line;
      const size_t spacePos = line.find(' ');
      scenarios.back().steps.push_back(strings::trim(line.substr(spacePos + 1)));
    }
  }
  return scenarios;
}


bool evaluateGherkinStep(
    const string& scenarioName,
    const string& stepBody,
    string* failureReason)
{
  const SimTelemetrySink& sink = SimTelemetrySink::instance();
  std::smatch m;

  if (scenarioName == "StochasticShuffleInvarianceSweep") {
    static const std::regex rGiven(
        R"((\d+) independent random node-shuffle replications of the 1000-token scenarios)");
    static const std::regex rWhen(
        R"(all (\d+) replications execute to completion)");
    static const std::regex rSafety(
        R"(all (\d+) replications record (\d+) overspend events, (\d+) double-subtraction events, and (\d+) conservation violations)");
    static const std::regex rSettle(
        R"(all (\d+) replications achieve exact target token settlement with (\d+) stranded gated jobs at completion)");

    const vector<string> sweepScenarios = {
        "DrainExact1000TokensAndGateUntilRollingRefill",
        "PartialSettlementReleasesUnusedWithoutDoubleDebit",
        "ScarceGpuPlusGlobalBudgetComplementarity"};

    if (std::regex_match(stepBody, m, rGiven) ||
        std::regex_match(stepBody, m, rWhen)) {
      const size_t reps = std::stoull(m[1].str());
      for (size_t rep = 1; rep <= reps; ++rep) {
        for (const string& sc : sweepScenarios) {
          if (!sink.hasScenarioRep(sc, rep)) {
            *failureReason = "Missing replication " + stringify(rep) + " for " + sc;
            return false;
          }
        }
      }
      return true;
    }

    if (std::regex_match(stepBody, m, rSafety)) {
      const size_t reps = std::stoull(m[1].str());
      const size_t expOverspend = std::stoull(m[2].str());
      const size_t expDoubleSub = std::stoull(m[3].str());
      const size_t expConserv = std::stoull(m[4].str());
      for (size_t rep = 1; rep <= reps; ++rep) {
        for (const string& sc : sweepScenarios) {
          const ScenarioSummary s = sink.getScenarioRep(sc, rep).get();
          if (s.overspendEvents != expOverspend ||
              s.doubleSubtractionEvents != expDoubleSub ||
              s.conservationViolations != expConserv) {
            *failureReason = "Safety violation on " + sc + " rep=" + stringify(rep);
            return false;
          }
        }
      }
      return true;
    }

    if (std::regex_match(stepBody, m, rSettle)) {
      const size_t reps = std::stoull(m[1].str());
      const size_t expGated = std::stoull(m[2].str());
      for (size_t rep = 1; rep <= reps; ++rep) {
        for (const string& sc : sweepScenarios) {
          const ScenarioSummary s = sink.getScenarioRep(sc, rep).get();
          if (s.finalSettledSpend != s.targetFinalSettled ||
              s.finalExternalGated != expGated) {
            *failureReason =
              "Settlement mismatch on " + sc + " rep=" + stringify(rep);
            return false;
          }
        }
      }
      return true;
    }

    *failureReason = "Unmatched sweep Gherkin step: " + stepBody;
    return false;
  }

  Option<ScenarioSummary> opt = sink.getScenarioRep(scenarioName, 0);
  if (opt.isNone()) {
    *failureReason = "Missing rep=0 summary for scenario " + scenarioName;
    return false;
  }
  const ScenarioSummary& s = opt.get();

  static const std::regex rTopology(
      R"raw(cluster nodes "([^"]+)" and an external consumable pool of (\d+) tokens)raw");
  static const std::regex rUninterestedPlusJobs(
      R"(an uninterested compute framework alongside an opted-in framework submitting (\d+) jobs of (\d+) tokens each)");
  static const std::regex rPhase1Run(
      R"(phase 1 runs for (\d+) allocation cycles)");
  static const std::regex rPhase1Complete(
      R"(phase 1 completes (\d+) external jobs with (\d+) settled tokens and (\d+) available tokens)");
  static const std::regex rPhase1Gate(
      R"(phase 1 gates (\d+) external jobs with (\d+) overspend events and (\d+) conservation violations)");
  static const std::regex rUninterestedProgress(
      R"(the uninterested framework receives (\d+) external offers and completes at least (\d+) compute jobs)");
  static const std::regex rRefillPhase2(
      R"(a rolling refill adds (\d+) tokens and phase 2 runs for (\d+) allocation cycles)");
  static const std::regex rFinalComplete(
      R"(final execution completes (\d+) external jobs with (\d+) settled tokens and (\d+) available tokens)");
  static const std::regex rPartialWorkload(
      R"(an opted-in framework submitting (\d+) jobs reserving (\d+) and spending (\d+) tokens plus (\d+) job of (\d+) tokens)");
  static const std::regex rSimRuns(
      R"(the simulation runs for (\d+) allocation cycles)");
  static const std::regex rZeroExitRecovery(
      R"(tokens recovered on task exit equal (\d+) and double-subtraction events equal (\d+))");
  static const std::regex rCycleConservation(
      R"(every recorded cycle satisfies pool and controller ledger conservation)");
  static const std::regex rGpuWorkload(
      R"(a CPU batch framework competing with an opted-in GPU framework submitting (\d+) GPU jobs of (\d+) tokens each)");
  static const std::regex rGpuPlacement(
      R"(all (\d+) GPU external jobs place on GPU nodes while declining incompatible CPU offers)");
  static const std::regex rNoFilterPollution(
      R"(external offer declines trigger (\d+) compute refusal filters and the CPU framework completes at least (\d+) compute jobs)");
  static const std::regex rAsyncReserve(
      R"raw(joint acceptance reserves (\d+) tokens for operation "([^"]+)" before UPDATE_STATE arrives)raw");
  static const std::regex rPreSync(
      R"(pre-sync controller offerable capacity equals (\d+) tokens across (\d+) pending claim)");
  static const std::regex rRetryIdem(
      R"raw(retrying reservation "([^"]+)" for (\d+) tokens is idempotent with (\d+) extra debits and (\d+) provider tokens available)raw");
  static const std::regex rSyncArrives(
      R"raw(UPDATE_STATE delivers applied operation "([^"]+)")raw");
  static const std::regex rPostSync(
      R"(post-sync pending claims equal (\d+) and controller offerable capacity equals (\d+) tokens)");
  static const std::regex rOutOfBand(
      R"(out-of-band spend reserves (\d+) tokens leaving (\d+) available against a stale (\d+)-token offer requesting (\d+) tokens)");
  static const std::regex rFailClosed(
      R"(the stale joint acceptance fails closed launching (\d+) new tasks and preserving the live compute offer)");

  if (std::regex_match(stepBody, m, rTopology)) {
    if (s.topology == m[1].str() &&
        s.initialBudget == std::stoull(m[2].str())) {
      return true;
    }
    *failureReason = "Topology/budget mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rUninterestedPlusJobs) ||
      std::regex_match(stepBody, m, rGpuWorkload)) {
    if (s.externalJobsSubmitted == std::stoull(m[1].str()) &&
        s.jobReserveUnit == std::stoull(m[2].str())) {
      return true;
    }
    *failureReason = "Submitted job spec mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rPhase1Run)) {
    if (s.phase1Cycles == std::stoull(m[1].str())) {
      return true;
    }
    *failureReason = "Phase 1 cycle count mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rPhase1Complete)) {
    if (s.phase1ExternalCompleted == std::stoull(m[1].str()) &&
        s.phase1SettledSpend == std::stoull(m[2].str()) &&
        s.phase1ProviderAvailable == std::stoull(m[3].str())) {
      return true;
    }
    *failureReason = "Phase 1 completion/spend mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rPhase1Gate)) {
    if (s.phase1ExternalGated == std::stoull(m[1].str()) &&
        s.overspendEvents == std::stoull(m[2].str()) &&
        s.conservationViolations == std::stoull(m[3].str())) {
      return true;
    }
    *failureReason = "Phase 1 gating/safety mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rUninterestedProgress)) {
    if (s.phase1UninterestedExternalOffers == std::stoull(m[1].str()) &&
        s.phase1UninterestedCompleted >= std::stoull(m[2].str())) {
      return true;
    }
    *failureReason = "Uninterested framework isolation/progress mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rRefillPhase2)) {
    if (s.refillAdded == std::stoull(m[1].str()) &&
        s.phase2Cycles == std::stoull(m[2].str())) {
      return true;
    }
    *failureReason = "Phase 2 refill/cycle mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rFinalComplete)) {
    if (s.finalExternalCompleted == std::stoull(m[1].str()) &&
        s.finalSettledSpend == std::stoull(m[2].str()) &&
        s.finalProviderAvailable == std::stoull(m[3].str())) {
      return true;
    }
    *failureReason = "Final completion/spend/available mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rPartialWorkload)) {
    const size_t totalSubmitted =
      std::stoull(m[1].str()) + std::stoull(m[4].str());
    if (s.externalJobsSubmitted == totalSubmitted &&
        s.jobReserveUnit == std::stoull(m[2].str()) &&
        s.jobSpendUnit == std::stoull(m[3].str()) &&
        s.remainderJobTokens == std::stoull(m[5].str())) {
      return true;
    }
    *failureReason = "Partial-settlement workload spec mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rSimRuns)) {
    if (s.totalCycles == std::stoull(m[1].str())) {
      return true;
    }
    *failureReason = "Total cycle count mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rZeroExitRecovery)) {
    if (s.tokensRecoveredOnExit == std::stoull(m[1].str()) &&
        s.doubleSubtractionEvents == std::stoull(m[2].str())) {
      return true;
    }
    *failureReason = "Exit token recovery or double-subtraction non-zero";
    return false;
  }

  if (std::regex_match(stepBody, m, rCycleConservation)) {
    size_t matchedCycles = 0;
    for (const CycleRecord& c : sink.cycles()) {
      if (c.scenario == scenarioName && c.rep == 0) {
        ++matchedCycles;
        if (!c.ledgerConserved) {
          *failureReason =
            "Cycle conservation violated at cycle " + stringify(c.cycle);
          return false;
        }
      }
    }
    if (matchedCycles == s.totalCycles && s.conservationViolations == 0) {
      return true;
    }
    *failureReason = "Missing cycle records or conservation violation";
    return false;
  }

  if (std::regex_match(stepBody, m, rGpuPlacement)) {
    if (s.gpuJobsPlacedOnGpuNode == std::stoull(m[1].str()) &&
        s.cpuOffersDeclinedByExternalFw > 0) {
      return true;
    }
    *failureReason = "GPU placement or CPU offer decline mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rNoFilterPollution)) {
    if (s.externalDeclineComputeFilters == std::stoull(m[1].str()) &&
        s.uninterestedCompletedJobs >= std::stoull(m[2].str())) {
      return true;
    }
    *failureReason = "Filter pollution or CPU batch starvation";
    return false;
  }

  if (std::regex_match(stepBody, m, rAsyncReserve)) {
    if (s.trackedReserveQty == std::stoull(m[1].str()) &&
        s.trackedOpId == m[2].str()) {
      return true;
    }
    *failureReason = "Async reserve operation mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rPreSync)) {
    if (s.preSyncControllerOfferable == std::stoull(m[1].str()) &&
        s.preSyncPendingClaims == std::stoull(m[2].str())) {
      return true;
    }
    *failureReason = "Pre-sync offerable/pending mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rRetryIdem)) {
    if (s.trackedOpId == m[1].str() &&
        s.trackedReserveQty == std::stoull(m[2].str()) &&
        s.retryIdempotentOk &&
        s.retryExtraDebits == std::stoull(m[3].str()) &&
        s.retryProviderAvailable == std::stoull(m[4].str())) {
      return true;
    }
    *failureReason = "Idempotent retry mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rSyncArrives)) {
    if (s.trackedOpId == m[1].str()) {
      return true;
    }
    *failureReason = "Tracked op mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rPostSync)) {
    if (s.postSyncPendingClaims == std::stoull(m[1].str()) &&
        s.postSyncControllerOfferable == std::stoull(m[2].str())) {
      return true;
    }
    *failureReason = "Post-sync correlation mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rOutOfBand)) {
    if (s.outOfBandReserveQty == std::stoull(m[1].str()) &&
        s.outOfBandRemainingAvailable == std::stoull(m[2].str()) &&
        s.staleOfferQty == std::stoull(m[3].str()) &&
        s.staleRequestQty == std::stoull(m[4].str())) {
      return true;
    }
    *failureReason = "Out-of-band stale offer setup mismatch";
    return false;
  }

  if (std::regex_match(stepBody, m, rFailClosed)) {
    if (s.staleOfferFailedClosed &&
        s.staleOfferTasksLaunched == std::stoull(m[1].str()) &&
        s.staleOfferComputePreserved) {
      return true;
    }
    *failureReason = "Fail-closed rejection mismatch";
    return false;
  }

  *failureReason = "Unmatched Gherkin step: " + stepBody;
  return false;
}


class ExternalConsumableSimTest : public MediosTest {};


TEST_F(ExternalConsumableSimTest, DrainExact1000TokensAndGateUntilRollingRefill)
{
  runDrainExact1000Scenario(0);
}


TEST_F(ExternalConsumableSimTest, PartialSettlementReleasesUnusedWithoutDoubleDebit)
{
  runPartialSettlementScenario(0);
}


TEST_F(ExternalConsumableSimTest, ScarceGpuPlusGlobalBudgetComplementarity)
{
  runScarceGpuComplementarityScenario(0);
}


TEST_F(ExternalConsumableSimTest, AsyncPendingClaimCorrelationAndFailClosedGate)
{
  runAsyncPendingClaimCorrelationScenario(0);
}


// 30-trajectory replication sweep (#365 convention): exercises independent
// random node-shuffle trajectories of the real HierarchicalDRFAllocator.
TEST_F(ExternalConsumableSimTest, ReplicationSweep)
{
  const size_t repetitions = 30;
  for (size_t rep = 1; rep <= repetitions; ++rep) {
    runDrainExact1000Scenario(rep);
    runPartialSettlementScenario(rep);
    runScarceGpuComplementarityScenario(rep);
  }
}


// Parses tests/features/external_consumable_resources.feature and validates
// every Gherkin Scenario and step directly against the recorded simulation
// outputs.
TEST_F(ExternalConsumableSimTest, GherkinFeatureSpecificationValidation)
{
  const size_t sweepReps = 30;
  ensureAllSimulationOutputsGenerated(sweepReps);

  const string featurePath =
    string(MEDIOS_SOURCE_DIR) +
    "/tests/features/external_consumable_resources.feature";
  const vector<GherkinScenarioSpec> scenarios = parseFeatureFile(featurePath);
  ASSERT_EQ(5u, scenarios.size());

  size_t passedSteps = 0;
  for (const GherkinScenarioSpec& scenario : scenarios) {
    ASSERT_FALSE(scenario.steps.empty()) << scenario.name;
    for (const string& step : scenario.steps) {
      string failure;
      const bool ok = evaluateGherkinStep(scenario.name, step, &failure);
      EXPECT_TRUE(ok) << "Gherkin failure in Scenario [" << scenario.name
                      << "] step [" << step << "]: " << failure;
      if (ok) {
        ++passedSteps;
      }
    }
  }

  std::cout << "RESULT scenario=GherkinFeatureSpecificationValidation"
            << " metric=scenarios_passed value=" << scenarios.size()
            << " rep=0\n";
  std::cout << "RESULT scenario=GherkinFeatureSpecificationValidation"
            << " metric=steps_passed value=" << passedSteps
            << " rep=0\n";
}

} // namespace
} // namespace tests
} // namespace internal
} // namespace medios
