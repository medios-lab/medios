// Proof-of-concept simulation (Sim A) for External Resource Providers:
// Cluster-scoped consumable token pool (1,000 tauopt_suggestions) paired with
// multi-node compute from the real HierarchicalDRFAllocator under a paused
// deterministic clock.
//
// Validates Sections 3, 4, 5, 6, and 9 of the External Resource Providers
// design without modifying libmedios:
//   - Separate exclusive external offers (no NodeID) gated by framework opt-in
//   - Brief framework hold-and-pair buffer combining one node offer + one
//     external offer in a single joint acceptance (1 task per acceptance)
//   - Fail-closed reservation boundary keyed by idempotent task/operation ID
//   - Authoritative provider ledger reporting available-for-new-reservations
//     (budget - settled - activeReservations), while Controller subtracts only
//     outstanding external offers and uncorrelated pending claims (never
//     running tasks), bridging async UPDATE_STATE lag with zero double-debit
//   - Task exit recovers compute only; partial spend settles on the provider

#include <algorithm>
#include <cstdint>
#include <deque>
#include <iostream>
#include <memory>
#include <mutex>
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
#include <stout/stringify.hpp>

#include "controller/allocator/medios/hierarchical.hpp"

#include "tests/allocator.hpp"
#include "tests/medios.hpp"

using medios::allocator::Allocator;
using medios::allocator::Options;
using medios::internal::controller::allocator::HierarchicalDRFAllocator;
using process::Clock;
using std::deque;
using std::mutex;
using std::string;
using std::vector;

namespace medios {
namespace internal {
namespace tests {
namespace {

// Authoritative external consumable ledger (Section 6).
class MockConsumableProvider
{
public:
  struct InventorySnapshot
  {
    uint64_t revision;
    uint64_t availableForNewReservations;
    hashset<string> appliedOpIds;
  };

  explicit MockConsumableProvider(uint64_t initialBudget)
    : budget_(initialBudget),
      settledSpend_(0),
      revision_(1) {}

  uint64_t availableForNewReservations() const
  {
    uint64_t reservedSum = 0;
    foreachvalue (uint64_t qty, activeReservations_) {
      reservedSum += qty;
    }
    const uint64_t committed = settledSpend_ + reservedSum;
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
    return true;
  }

  // Simulates rolling-window usage expiry adding capacity back to the window.
  void addRollingRefill(uint64_t refillAmount)
  {
    budget_ += refillAmount;
    ++revision_;
  }

  InventorySnapshot snapshot() const
  {
    return InventorySnapshot{
        revision_, availableForNewReservations(), appliedOpIds_};
  }

  uint64_t settledSpend() const { return settledSpend_; }
  uint64_t activeReservationCount() const { return activeReservations_.size(); }

private:
  uint64_t budget_;
  uint64_t settledSpend_;
  uint64_t revision_;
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


// Cluster-scoped external offer: carries no NodeID (Section 4).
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
  ExternalSim(MockConsumableProvider* provider, size_t offerTtlCycles = 3)
    : allocator(createAllocator<HierarchicalDRFAllocator>()),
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
      peakConcurrentExternalTasks_(0)
  {
    Options options;
    options.allocationInterval = interval_;
    // Exclude consumable pool name from DRF share calculation (Section 9).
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

  // Controller-side available calculation (Section 6):
  // providerAvailable - outstandingExternalOffers - uncorrelatedPendingClaims.
  // Running tasks are NEVER subtracted here.
  uint64_t controllerOfferableExternal() const
  {
    uint64_t offered = 0;
    foreachvalue (const ExternalSimOffer& extOffer, liveExternalOffers_) {
      offered += extOffer.quantity;
    }
    uint64_t pending = 0;
    foreachvalue (uint64_t qty, pendingClaims_) {
      pending += qty;
    }
    const uint64_t held = offered + pending;
    return providerAvailable_ > held ? (providerAvailable_ - held) : 0;
  }

  void syncProviderState()
  {
    const auto snap = provider_->snapshot();
    providerRevision_ = snap.revision;
    providerAvailable_ = snap.availableForNewReservations;

    // Atomically drop local pending claims reflected in appliedOpIds.
    vector<string> resolved;
    foreachkey (const string& opId, pendingClaims_) {
      if (snap.appliedOpIds.contains(opId)) {
        resolved.push_back(opId);
      }
    }
    for (const string& opId : resolved) {
      pendingClaims_.erase(opId);
    }
  }

  // Pure compute task launch (for non-external frameworks).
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

  // Joint ACCEPT([nodeOfferId, externalOfferId]) — Section 4 & Section 5.
  // Fail-closed: reserves durably on the provider before launching compute.
  // Deliberately leaves pendingClaims_[taskId] uncorrelated until the next
  // syncProviderState() call to model asynchronous UPDATE_STATE delivery.
  bool acceptJoint(
      const string& nodeOfferId,
      const string& externalOfferId,
      const Resources& computeShape,
      uint64_t reservedTokens,
      uint64_t actualTokensToSpend,
      size_t holdCycles,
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
      // Fail-closed: reservation rejected -> do NOT launch task; compute offer
      // remains untouched in liveNodeOffers_.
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

  // Declining an external offer never filters node compute (Section 4).
  void declineExternalOffer(const string& externalOfferId)
  {
    liveExternalOffers_.erase(externalOfferId);
  }

  // Injects an external offer directly for targeted protocol unit assertions.
  ExternalSimOffer issueExternalOfferForTest(
      const FrameworkID& frameworkId,
      uint64_t quantity)
  {
    const string extId = "ext-offer-" + stringify(nextOfferSeq_++);
    ExternalSimOffer offer{extId, frameworkId, quantity, cycle_ + offerTtlCycles_};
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
  size_t peakConcurrentExternalTasks() const
  {
    return peakConcurrentExternalTasks_;
  }
  uint64_t providerRevision() const { return providerRevision_; }
  size_t pendingClaimCount() const { return pendingClaims_.size(); }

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
        allocator->recoverResources(
            it->frameworkId, it->nodeId, it->computeAllocated, None(), true);
        if (it->reservedTokens > 0) {
          CHECK(provider_->settle(it->taskId, it->actualSpentTokens));
        }
        it = runningTasks_.erase(it);
      } else {
        ++it;
      }
    }

    // 2. Expire timed-out held offers so no framework strands compute or budget.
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

    // 5. Deliver provider UPDATE_STATE snapshot & emit exclusive external offer.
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
  }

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
  size_t peakConcurrentExternalTasks_;

  mutex offersMutex_;
  vector<NodeSimOffer> incomingNodeOffers_;

  hashmap<FrameworkID, SimFrameworkModel*> models_;
  vector<FrameworkID> optedInFrameworks_;
  hashmap<string, NodeSimOffer> liveNodeOffers_;
  hashmap<string, ExternalSimOffer> liveExternalOffers_;
  hashmap<string, uint64_t> pendingClaims_;
  vector<RunningTask> runningTasks_;
};


// Pure-compute background batch consumer (never opts into external offers).
class ComputeBatchConsumer : public SimFrameworkModel
{
public:
  ComputeBatchConsumer(
      const Resources& shape,
      size_t concurrencyTarget,
      size_t holdCycles)
    : shape_(shape),
      concurrencyTarget_(concurrencyTarget),
      holdCycles_(holdCycles),
      launchedCount_(0),
      externalOffersReceived_(0) {}

  void onNodeOffer(ExternalSim& sim, const NodeSimOffer& offer) override
  {
    if (sim.runningCount(frameworkId) < concurrencyTarget_) {
      if (sim.acceptComputeOnly(offer.offerId, shape_, holdCycles_)) {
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

private:
  Resources shape_;
  size_t concurrencyTarget_;
  size_t holdCycles_;
  size_t launchedCount_;
  size_t externalOffersReceived_;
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
      completedDrainCycle_(0) {}

  void onNodeOffer(ExternalSim& sim, const NodeSimOffer& offer) override
  {
    if (queue_.empty()) {
      sim.declineNodeOffer(offer.offerId, Seconds(2));
      return;
    }

    Resources unallocated = offer.resources;
    unallocated.unallocate();
    if (!unallocated.contains(queue_.front().computeShape)) {
      // Incompatible node (e.g. CPU-only when waiting for GPU): decline compute
      // without touching any held external offer.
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

  size_t launchedJobs() const { return launchedJobs_; }
  size_t remainingJobs() const { return queue_.size(); }
  size_t completedDrainCycle() const { return completedDrainCycle_; }
  const vector<string>& capturedNodeIds() const { return capturedNodeOfferIds_; }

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

      if (sim.acceptJoint(
              nodeOfferId,
              extOfferId,
              job.computeShape,
              job.reserveTokens,
              job.actualSpendTokens,
              job.holdCycles)) {
        queue_.pop_front();
        ++launchedJobs_;
        capturedNodeOfferIds_.push_back(nodeOfferId);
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
  vector<string> capturedNodeOfferIds_;
  size_t launchedJobs_;
  size_t completedDrainCycle_;
};


class ExternalConsumableSimTest : public MediosTest {};


// 1. Drains an exact 1,000-token TauOpt budget across 50 x 20-token jobs
// alongside competing pure-compute traffic, gates jobs 51-55 at zero with
// zero overspend, and drains the remaining 5 jobs after a rolling refill.
TEST_F(ExternalConsumableSimTest, DrainExact1000TokensAndGateUntilRollingRefill)
{
  Clock::pause();

  MockConsumableProvider provider(1000);
  ExternalSim sim(&provider, /*offerTtlCycles=*/3);

  sim.addNode("cpus:8;mem:16384;disk:10000");
  sim.addNode("cpus:8;mem:16384;disk:10000");
  sim.addNode("cpus:8;mem:32768;disk:10000;gpus:1", /*hasGpu=*/true);

  ComputeBatchConsumer backgroundBatch(
      CHECK_NOTERROR(Resources::parse("cpus:2;mem:2048")),
      /*concurrencyTarget=*/4,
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

  // Exactly 50 jobs (50 * 20 = 1,000 tokens) completed; 5 remain gated at 0.
  EXPECT_EQ(50u, tauoptFw.launchedJobs());
  EXPECT_EQ(5u, tauoptFw.remainingJobs());
  EXPECT_EQ(0u, sim.runningCount(tauoptFw.frameworkId));
  EXPECT_EQ(1000u, provider.settledSpend());
  EXPECT_EQ(0u, provider.availableForNewReservations());
  EXPECT_EQ(0u, provider.activeReservationCount());
  EXPECT_EQ(0u, sim.rejectedAccepts());

  // Uninterested compute framework never received external offers and kept running.
  EXPECT_EQ(0u, backgroundBatch.externalOffersReceived());
  EXPECT_GT(backgroundBatch.launchedCount(), 80u);

  std::cout << "[SimA-1000] 50x20 drain complete: settled="
            << provider.settledSpend()
            << " gated=" << tauoptFw.remainingJobs()
            << " peak_concurrent=" << sim.peakConcurrentExternalTasks()
            << " expired_ext_offers=" << sim.expiredExternalOffers()
            << " bg_compute_jobs=" << backgroundBatch.launchedCount()
            << std::endl;

  // Simulate 100 tokens of rolling 24-hour usage expiring: remaining 5 jobs drain.
  provider.addRollingRefill(100);
  sim.run(30);

  EXPECT_EQ(55u, tauoptFw.launchedJobs());
  EXPECT_EQ(0u, tauoptFw.remainingJobs());
  EXPECT_EQ(1100u, provider.settledSpend());
  EXPECT_EQ(0u, provider.availableForNewReservations());
  EXPECT_GT(sim.providerRevision(), 100u);
}


// 2. Partial-spend settlement (Section 6): reserving 20 and spending 16
// releases only the 4 unused tokens (never returning 20 on task exit),
// allowing 62 x 16-token jobs + 1 x 8-token remainder job = exact 1,000 spend.
TEST_F(ExternalConsumableSimTest, PartialSettlementReleasesUnusedWithoutDoubleDebit)
{
  Clock::pause();

  MockConsumableProvider provider(1000);
  ExternalSim sim(&provider, /*offerTtlCycles=*/3);

  sim.addNode("cpus:16;mem:32768;disk:10000");
  sim.addNode("cpus:16;mem:32768;disk:10000");

  const Resources shape = CHECK_NOTERROR(Resources::parse("cpus:2;mem:2048"));
  vector<TauOptPairedConsumer::JobSpec> jobs(
      62, TauOptPairedConsumer::JobSpec{shape, 20, 16, 2});
  // 62 * 16 = 992 settled -> 8 tokens remain for final job!
  jobs.push_back(TauOptPairedConsumer::JobSpec{shape, 8, 8, 2});

  TauOptPairedConsumer tauoptFw(jobs);
  sim.addFramework(
      "tabular-bench", "research", /*optInExternal=*/true, &tauoptFw);

  sim.run(220);

  EXPECT_EQ(63u, tauoptFw.launchedJobs());
  EXPECT_EQ(0u, tauoptFw.remainingJobs());
  EXPECT_EQ(1000u, provider.settledSpend());
  EXPECT_EQ(0u, provider.availableForNewReservations());
  EXPECT_EQ(0u, provider.activeReservationCount());

  std::cout << "[SimA-Partial] 63 jobs settled exact " << provider.settledSpend()
            << " tokens in " << tauoptFw.completedDrainCycle() << " cycles"
            << std::endl;
}


// 3. Cross-node GPU + global pool complementarity (Section 4 & Section 9):
// 3 CPU-only nodes + 1 GPU node; GPU HPO jobs decline CPU offers without
// dropping their external offer or starving on random-node hot-potato.
TEST_F(ExternalConsumableSimTest, ScarceGpuPlusGlobalBudgetComplementarity)
{
  Clock::pause();

  MockConsumableProvider provider(1000);
  ExternalSim sim(&provider, /*offerTtlCycles=*/4);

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

  EXPECT_EQ(50u, gpuTauOpt.launchedJobs());
  EXPECT_EQ(0u, gpuTauOpt.remainingJobs());
  EXPECT_EQ(1000u, provider.settledSpend());
  EXPECT_EQ(0u, provider.availableForNewReservations());
  EXPECT_GT(cpuBatch.launchedCount(), 100u);

  std::cout << "[SimA-GPU] 50 GPU+TauOpt jobs drained 1000 tokens in "
            << gpuTauOpt.completedDrainCycle()
            << " cycles alongside " << cpuBatch.launchedCount()
            << " CPU batch jobs" << std::endl;
}


// 4. Fail-closed admission, async UPDATE_STATE pending-claim correlation, and
// idempotent reservation retry (Sections 5 & 6).
TEST_F(ExternalConsumableSimTest, AsyncPendingClaimCorrelationAndFailClosedGate)
{
  Clock::pause();

  MockConsumableProvider provider(33);
  ExternalSim sim(&provider, /*offerTtlCycles=*/4);
  sim.addNode("cpus:8;mem:16384;disk:10000");

  // Captures one node offer without auto-pairing so we can test step-by-step.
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
  ASSERT_FALSE(holder.nodeOfferIds.empty());

  const Resources shape = CHECK_NOTERROR(Resources::parse("cpus:2;mem:2048"));
  const ExternalSimOffer ext33 =
    sim.issueExternalOfferForTest(holder.frameworkId, 33);

  // Accept 20 out of 33: BEFORE syncProviderState() runs, pendingClaims_ holds
  // 20 against stale providerAvailable_=33 -> controllerOfferableExternal == 13!
  ASSERT_TRUE(sim.acceptJoint(
      holder.nodeOfferIds.front(), ext33.offerId, shape, 20, 20, 5, "op-1"));
  EXPECT_EQ(1u, sim.pendingClaimCount());
  EXPECT_EQ(13u, sim.controllerOfferableExternal());

  // Duplicate retry on provider with same op-1 is idempotent (still 13 left).
  EXPECT_TRUE(provider.reserve("op-1", 20));
  EXPECT_EQ(13u, provider.availableForNewReservations());

  // AFTER syncProviderState() delivers appliedOpIds={"op-1"}, pendingClaims_
  // drops atomically with providerAvailable_=13 -> still exact 13 (zero gap!).
  sim.syncProviderState();
  EXPECT_EQ(0u, sim.pendingClaimCount());
  EXPECT_EQ(13u, sim.controllerOfferableExternal());

  // Now simulate out-of-band provider spend dropping provider balance to 5
  // while Controller still issued a stale 13-token offer: fail-closed!
  ASSERT_TRUE(provider.reserve("out-of-band", 8));
  EXPECT_EQ(5u, provider.availableForNewReservations());

  sim.run(1);
  ASSERT_GE(holder.nodeOfferIds.size(), 2u);
  const string secondNodeOffer = holder.nodeOfferIds.back();
  const ExternalSimOffer staleExt13 =
    sim.issueExternalOfferForTest(holder.frameworkId, 13);

  // Asking for 10 against stale offer (13) fails closed at provider (5 < 10):
  // task does NOT launch, and compute offer stays live!
  EXPECT_FALSE(sim.acceptJoint(
      secondNodeOffer, staleExt13.offerId, shape, 10, 10, 5, "op-fail"));
  EXPECT_EQ(1u, sim.runningCount(holder.frameworkId));
  EXPECT_TRUE(sim.isNodeOfferLive(secondNodeOffer));
}

} // namespace
} // namespace tests
} // namespace internal
} // namespace medios
