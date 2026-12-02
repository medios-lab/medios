// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef __CONTROLLER_EXTERNAL_RESOURCES_HPP__
#define __CONTROLLER_EXTERNAL_RESOURCES_HPP__

#include <deque>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <medios/medios.hpp>
#include <medios/resource_quantities.hpp>
#include <medios/resources.hpp>
#include <medios/scheduler/scheduler.hpp>

#include <process/future.hpp>
#include <process/http.hpp>
#include <process/owned.hpp>

#include <stout/duration.hpp>
#include <stout/error.hpp>
#include <stout/hashmap.hpp>
#include <stout/hashset.hpp>
#include <stout/option.hpp>

#include "controller/registry.hpp"

#include "messages/messages.hpp"

#include "resource_provider/manager.hpp"
#include "resource_provider/message.hpp"
#include "resource_provider/registry.hpp"

namespace medios {
namespace internal {
namespace controller {

class Controller;
struct Framework;
struct Node;


// Coordinates cluster-scoped external resource pools mounted on the Controller:
// - Single-pool lifecycle per registration (`REUSABLE` vs `CONSUMABLE`).
// - Node-triggered coordinated co-offering inside `Controller::offer`.
// - Sorter-level external readiness gating (`Allocator::setExternalRoleGated`).
// - Sequential K-pool consumable acquisition with deterministic pre-dispatch
//   compensation (`P4`) and conservative post-failover retention (`P6`).
class ExternalResourceCoordinator
{
public:
  struct UnverifiedClaimRecord
  {
    ResourceProviderID providerId;
    std::string poolName;
    std::string operationUuid;
    Option<FrameworkID> frameworkId;
    std::string claimId;
    Option<std::string> accountingEpoch;
    Resources resources;
  };

  explicit ExternalResourceCoordinator(Controller* controller);
  ~ExternalResourceCoordinator();

  ExternalResourceCoordinator(const ExternalResourceCoordinator&) = delete;
  ExternalResourceCoordinator& operator=(
      const ExternalResourceCoordinator&) = delete;

  void initialize(const Registry& registry);
  void finalize();

  const std::deque<UnverifiedClaimRecord>& unverifiedClaims() const
  {
    return unverifiedClaims_;
  }

  process::Future<process::http::Response> api(
      const process::http::Request& request,
      const Option<process::http::authentication::Principal>& principal);

  void handleMessage(const process::Future<ResourceProviderMessage>& message);

  bool isExternalProvider(const ResourceProviderID& providerId) const;
  bool isReusablePool(const ResourceProviderID& providerId) const;
  bool isConsumablePool(const ResourceProviderID& providerId) const;
  bool isKnownExternalResourceName(const std::string& resourceName) const;
  bool hasConsumableResources(const Resources& resources) const;

  Resources filterNodeResources(const Resources& resources) const;
  Resources filterExternalResources(const Resources& resources) const;

  // Projects `FrameworkInfo.offer_filters` onto node-scoped resource names so
  // `HierarchicalDRFAllocator` skips incompatible hardware nodes without
  // rejecting external resource names absent from node totals, pruning
  // alternatives whose external requirements are currently unsatisfiable.
  FrameworkInfo projectNodeOfferFilters(
      const FrameworkInfo& frameworkInfo) const;
  FrameworkInfo projectAndRecordNodeOfferFilters(
      const FrameworkInfo& frameworkInfo);

  // Recomputes sorter-level external gating for one or all active frameworks.
  void syncFrameworkRoleGating(
      Framework* framework,
      bool triggerWakeup = false);
  void syncAllFrameworksRoleGating(bool triggerWakeup = false);
  void clearFrameworkState(const FrameworkID& frameworkId);

  // Filters node grants against `(node + compatible_external_offerable)` and
  // builds co-offered external `Offer`s to send in the same `Event::OFFERS`.
  void coordinateOfferBatch(
      Framework* framework,
      const std::string& role,
      std::vector<std::pair<Node*, Resources>>* nodeGrants,
      std::vector<Offer*>* outExternalOffers);

  void recordCoOfferedGrant(const std::vector<OfferID>& grantOfferIds);
  bool isCoOfferedNodeOffer(const OfferID& offerId) const;
  std::vector<OfferID> takeCoOfferedSiblings(const OfferID& offerId);

  void recoverOfferResources(const Offer* offer);
  void rescindIncompatibleOffers(
      Framework* framework,
      const FrameworkInfo& newInfo);

  Option<Error> validateOffer(const Offer* offer) const;
  Option<Error> validateOfferNodeEligibility(
      const Offer* offer,
      const Node* node) const;
  Option<Error> validateTask(const TaskInfo& task) const;

  void populateNoPrepProviderIds(
      google::protobuf::RepeatedPtrField<ResourceProviderID>* out) const;

  void allocateReusable(const Resources& resources);
  void recoverReusable(const Resources& resources);
  void reconstructUsedFromNode(const Node* node);

  bool hasPendingTask(
      const FrameworkID& frameworkId,
      const TaskID& taskId) const;
  bool hasPendingLaunchesOnNode(const NodeID& nodeId) const;
  bool hasPendingExecutor(
      const FrameworkID& frameworkId,
      const NodeID& nodeId,
      const ExecutorID& executorId) const;
  void onExecutorDispatched(
      const FrameworkID& frameworkId,
      const NodeID& nodeId,
      const ExecutorID& executorId);

  void startPendingLaunch(
      Framework* framework,
      Node* node,
      const TaskInfo& task,
      bool holdsPendingExecutor,
      const Resources& heldExecutorNodeResources,
      const Resources& nodeConsumed,
      const Resources& reusableExternalConsumed);

  bool tryKillPendingLaunch(
      Framework* framework,
      const TaskID& taskId,
      const Option<NodeID>& nodeId);

  void abortPendingLaunchesForNode(
      const NodeID& nodeId,
      TaskStatus::Reason reason,
      const std::string& message);

  void abortPendingLaunchesForFramework(Framework* framework);

  bool tryReconcileOperation(
      const medios::scheduler::Call::ReconcileOperations::Operation& operation,
      OperationStatus* outStatus) const;

private:
  struct PendingClaim
  {
    UUID operationUuid;
    uint64_t launchId = 0;
    ResourceProviderID providerId;
    FrameworkID frameworkId;
    std::string claimId;
    Option<std::string> accountingEpoch;
    Resources resources;
    bool reflectedInUpdateState = false;
    bool launchResolved = false;
    Option<UUID> pendingAckStatusUuid;
  };

  struct PoolState
  {
    ResourceProviderInfo info;
    bool subscribed = false;
    Option<UUID> resourceVersion;
    Option<std::string> accountingEpoch;
    Resources providerResources;
    Resources usedResources;
    Resources offeredResources;
    hashmap<OfferID, Offer*> offers;
    hashmap<OfferID, Option<std::string>> offerEpochs;
    hashmap<UUID, PendingClaim> pendingClaims;
    hashmap<UUID, Operation*> internalOperations;
    hashset<UUID> opsToReconcileOnNextUpdateState;

    // Finished `RESERVE_CONSUMABLE` operations this controller acknowledged
    // and stopped tracking. The provider keeps listing an operation in
    // `UPDATE_STATE` until it processes the acknowledgement, so a report sent
    // before that point must not be mistaken for a prior leader's claim
    // (`P6`). An entry is removed by the first `UPDATE_STATE` that no longer
    // lists the operation.
    hashset<UUID> acknowledgedClaimOps;
  };

  struct RequiredPoolSlice
  {
    ResourceProviderID providerId;
    Resources resources;
    Option<std::string> targetEpoch;
    Option<std::string> committedEpoch;
    Option<UUID> operationUuid;
    bool committed = false;
  };

  struct PendingLaunch
  {
    uint64_t launchId = 0;
    FrameworkID frameworkId;
    NodeID nodeId;
    TaskInfo task;
    std::string claimId;
    bool holdsPendingExecutor = false;
    Resources nodeConsumed;
    Resources reusableExternalConsumed;
    std::vector<RequiredPoolSlice> consumableSlices;
    size_t nextSliceIndex = 0;
    bool aborted = false;
    bool dispatched = false;
  };

  struct PendingExecutorHold
  {
    FrameworkID frameworkId;
    NodeID nodeId;
    ExecutorID executorId;
    Resources heldNodeResources;
    size_t refCount = 0;
  };

  Resources computeOfferable(const PoolState& pool) const;
  bool nodeSatisfiesPool(const Node* node, const PoolState& pool) const;
  bool isExternalFilterKey(
      const FrameworkInfo& frameworkInfo,
      const std::string& key) const;
  bool externalRequirementsSatisfiable(
      const FrameworkInfo& frameworkInfo,
      const std::string& role,
      const OfferFilters::ResourceQuantities& extReqs,
      const Node* optionalNode) const;
  bool externalSelectorHasOfferable(
      const FrameworkInfo& frameworkInfo,
      const std::string& role,
      const std::string& selectorToken,
      const Node* optionalNode) const;
  bool hasStaticPoolMatchOnNode(
      const Node* node,
      const std::string& selectorToken) const;
  bool roleExternallySatisfiable(
      const Framework& framework,
      const std::string& role) const;

  void issueNextConsumableClaim(uint64_t launchId);
  void onClaimStatus(
      const ResourceProviderID& providerId,
      const UUID& operationUuid,
      const OperationStatus& status,
      const Option<UUID>& statusUuid);
  void maybeAcknowledgeClaim(
      const ResourceProviderID& providerId,
      const UUID& operationUuid);
  void sendReleaseConsumable(
      const ResourceProviderID& providerId,
      const FrameworkID& frameworkId,
      const Resources& resources,
      const std::string& claimId,
      const Option<std::string>& accountingEpoch);
  void rollbackHeldComputeAndReusable(PendingLaunch* launch);
  void releasePendingExecutorHold(
      Node* node,
      const FrameworkID& frameworkId,
      const NodeID& nodeId,
      const ExecutorID& executorId);

  Controller* const controller_;
  process::Owned<ResourceProviderManager> manager_;

  hashmap<ResourceProviderID, PoolState> pools_;
  hashmap<
      ResourceProviderID,
      medios::resource_provider::registry::ResourceProvider>
    knownProviders_;
  hashset<std::string> knownResourceNames_;

  hashmap<OfferID, ResourceProviderID> offerProviders_;
  hashmap<OfferID, uint64_t> offerGrantIds_;
  hashmap<uint64_t, std::vector<OfferID>> grantOffers_;
  hashset<OfferID> coOfferedNodeOffers_;
  uint64_t nextGrantId_ = 1;

  uint64_t nextLaunchId_ = 1;
  hashmap<uint64_t, PendingLaunch> pendingLaunches_;
  hashmap<std::string, PendingExecutorHold> pendingExecutors_;
  hashmap<UUID, uint64_t> opToLaunchId_;

  hashmap<FrameworkID, std::set<std::string>> lastGatedRoles_;
  hashmap<FrameworkID, FrameworkInfo> lastProjectedInfo_;
  std::deque<UnverifiedClaimRecord> unverifiedClaims_;
  hashset<UUID> recordedUnverifiedOps_;
};

} // namespace controller {
} // namespace internal {
} // namespace medios {

#endif // __CONTROLLER_EXTERNAL_RESOURCES_HPP__
