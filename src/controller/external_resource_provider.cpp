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

#include "controller/controller.hpp"

#include <algorithm>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <medios/attributes.hpp>

#include <process/defer.hpp>
#include <process/delay.hpp>
#include <process/http.hpp>

#include <stout/check.hpp>
#include <stout/duration.hpp>
#include <stout/foreach.hpp>
#include <stout/stringify.hpp>
#include <stout/utils.hpp>
#include <stout/uuid.hpp>

#include "common/protobuf_utils.hpp"
#include "common/resources_utils.hpp"

#include "hook/manager.hpp"

#include "resource_provider/registrar.hpp"

using std::set;
using std::string;
using std::vector;

using google::protobuf::RepeatedPtrField;

using process::Clock;
using process::Future;
using process::Owned;
using process::UPID;
using process::defer;
using process::delay;

using process::http::Response;
using process::http::ServiceUnavailable;
using process::http::authentication::Principal;

namespace medios {
namespace internal {
namespace controller {

namespace {

constexpr Duration DEFAULT_EXTERNAL_OFFER_TIMEOUT = Seconds(5);

bool frameworkMatchesExternalResource(
    const FrameworkInfo& frameworkInfo,
    const string& resourceName)
{
  if (frameworkInfo.external_resource_names().empty()) {
    return true;
  }

  foreach (const string& allowed, frameworkInfo.external_resource_names()) {
    if (allowed == resourceName) {
      return true;
    }
  }

  return false;
}


void ensureLabel(
    TaskInfo* task,
    const string& key,
    const string& value)
{
  if (task->has_labels()) {
    foreach (const Label& label, task->labels().labels()) {
      if (label.key() == key) {
        return;
      }
    }
  }

  Label* added = task->mutable_labels()->add_labels();
  added->set_key(key);
  added->set_value(value);
}

} // namespace


bool Controller::isExternalResourceProvider(
    const ResourceProviderID& providerId) const
{
  return externalResourceProviders.contains(providerId) ||
         knownExternalResourceProviders.contains(providerId);
}


bool Controller::isReusableExternalResourceProvider(
    const ResourceProviderID& providerId) const
{
  if (externalResourceProviders.contains(providerId)) {
    const ResourceProviderInfo& info =
      externalResourceProviders.at(providerId).info;
    return info.has_external() &&
           info.external().lifecycle() ==
             ResourceProviderInfo::ExternalInfo::REUSABLE;
  }

  if (knownExternalResourceProviders.contains(providerId)) {
    const auto& reg = knownExternalResourceProviders.at(providerId);
    return reg.has_external_lifecycle() &&
           reg.external_lifecycle() ==
             ResourceProviderInfo::ExternalInfo::REUSABLE;
  }

  return false;
}


bool Controller::isConsumableExternalResourceProvider(
    const ResourceProviderID& providerId) const
{
  if (externalResourceProviders.contains(providerId)) {
    const ResourceProviderInfo& info =
      externalResourceProviders.at(providerId).info;
    return info.has_external() &&
           info.external().lifecycle() ==
             ResourceProviderInfo::ExternalInfo::CONSUMABLE;
  }

  if (knownExternalResourceProviders.contains(providerId)) {
    const auto& reg = knownExternalResourceProviders.at(providerId);
    return reg.has_external_lifecycle() &&
           reg.external_lifecycle() ==
             ResourceProviderInfo::ExternalInfo::CONSUMABLE;
  }

  return false;
}


bool Controller::hasConsumableExternalResources(
    const Resources& resources) const
{
  foreach (const Resource& resource, resources) {
    if (resource.has_provider_id() &&
        isConsumableExternalResourceProvider(resource.provider_id())) {
      return true;
    }
  }

  return false;
}


Resources Controller::filterNodeResources(const Resources& resources) const
{
  return resources.filter([this](const Resource& resource) {
    return !resource.has_provider_id() ||
           !isExternalResourceProvider(resource.provider_id());
  });
}


Resources Controller::filterExternalResources(const Resources& resources) const
{
  return resources.filter([this](const Resource& resource) {
    return resource.has_provider_id() &&
           isExternalResourceProvider(resource.provider_id());
  });
}


Option<Error> Controller::validateExternalOffer(const Offer* offer) const
{
  CHECK_NOTNULL(offer);

  if (!externalOfferProviders.contains(offer->id())) {
    return Error(
        "External offer " + stringify(offer->id()) + " is no longer valid");
  }

  const ResourceProviderID& providerId =
    externalOfferProviders.at(offer->id());

  if (!externalResourceProviders.contains(providerId)) {
    return Error(
        "External resource provider " + stringify(providerId) +
        " is not known");
  }

  const ExternalResourceProviderState& provider =
    externalResourceProviders.at(providerId);

  if (!provider.subscribed) {
    return Error(
        "External resource provider " + stringify(providerId) +
        " is disconnected");
  }

  if (provider.offerEpochs.contains(offer->id()) &&
      provider.offerEpochs.at(offer->id()) != provider.accountingEpoch) {
    return Error(
        "External offer " + stringify(offer->id()) +
        " belongs to superseded accounting epoch");
  }

  return None();
}


Option<Error> Controller::validateExternalOfferNodeEligibility(
    const Offer* offer,
    const Node* node) const
{
  CHECK_NOTNULL(offer);
  CHECK_NOTNULL(node);

  if (!externalOfferProviders.contains(offer->id())) {
    return Error(
        "External offer " + stringify(offer->id()) + " is no longer valid");
  }

  const ResourceProviderID& providerId =
    externalOfferProviders.at(offer->id());
  const ExternalResourceProviderState& provider =
    externalResourceProviders.at(providerId);

  if (provider.info.has_external() &&
      !provider.info.external().required_node_attributes().empty()) {
    const Attributes actual(node->info.attributes());

    foreach (
        const Attribute& requiredAttr,
        provider.info.external().required_node_attributes()) {
      if (!actual.contains(requiredAttr)) {
        return Error(
            "Node " + stringify(node->id) +
            " does not satisfy required_node_attributes of external provider " +
            stringify(providerId));
      }
    }
  }

  return None();
}


bool Controller::hasPendingConsumableTask(
    const FrameworkID& frameworkId,
    const TaskID& taskId) const
{
  foreachvalue (
      const PendingConsumableLaunch& pending, pendingConsumableLaunches) {
    if (pending.frameworkId == frameworkId &&
        pending.task.task_id() == taskId &&
        !pending.abortedBeforeFinish) {
      return true;
    }
  }

  return false;
}


bool Controller::hasPendingConsumableLaunchesOnNode(const NodeID& nodeId) const
{
  foreachvalue (
      const PendingConsumableLaunch& pending, pendingConsumableLaunches) {
    if (pending.nodeId == nodeId && !pending.abortedBeforeFinish) {
      return true;
    }
  }

  return false;
}


void Controller::initializeExternalResourceProviders(const Registry& registry)
{
  foreach (
      const medios::resource_provider::registry::ResourceProvider& provider,
      registry.resource_provider_registry().resource_providers()) {
    if (provider.has_external_lifecycle()) {
      knownExternalResourceProviders.put(provider.id(), provider);
    }
  }

  Try<Owned<medios::resource_provider::Registrar>> rpRegistrar =
    medios::resource_provider::Registrar::create(
        registrar,
        registry.resource_provider_registry());

  CHECK_SOME(rpRegistrar)
    << "Failed to create controller resource provider registrar: "
    << rpRegistrar.error();

  externalResourceProviderManager.reset(new ResourceProviderManager(
      std::move(rpRegistrar.get()),
      info_.id()));

  externalResourceProviderManager->messages().get()
    .onAny(defer(
        self(),
        &Self::handleExternalResourceProviderMessage,
        lambda::_1));
}


void Controller::finalizeExternalResourceProviders()
{
  // Discard all outstanding node-less external offers before tearing down
  // frameworks and verifying `offers.empty()`.
  foreachkey (const OfferID& offerId, utils::copy(externalOfferProviders)) {
    Offer* offer = getOffer(offerId);
    if (offer != nullptr) {
      discardOffer(offer);
    }
  }

  // Clean up any held resources for in-flight consumable launches.
  foreachpair (
      const UUID& opUuid,
      PendingConsumableLaunch& pending,
      pendingConsumableLaunches) {
    (void)opUuid;
    pending.abortedBeforeFinish = true;
    if (nodes.registered.contains(pending.nodeId)) {
      Node* node = nodes.registered.get(pending.nodeId);
      if (!pending.nodeConsumed.empty()) {
        allocator->recoverResources(
            pending.frameworkId,
            pending.nodeId,
            pending.nodeConsumed,
            None(),
            true);
        pending.nodeConsumed = Resources();
      }
      if (pending.executorAddedToNode && pending.task.has_executor()) {
        pending.executorAddedToNode = false;
        releaseOrTransferPendingExecutor(
            node,
            pending.frameworkId,
            pending.task.executor().executor_id());
      }
    }
  }
  pendingConsumableLaunches.clear();

  foreachvalue (
      ExternalResourceProviderState& provider, externalResourceProviders) {
    foreachvalue (Operation* operation, utils::copy(provider.operations)) {
      Framework* framework = operation->has_framework_id()
        ? getFramework(operation->framework_id())
        : nullptr;
      if (framework != nullptr &&
          framework->operations.contains(operation->uuid())) {
        framework->removeOperation(operation);
      }
      delete operation;
    }
    provider.operations.clear();
  }

  externalResourceProviderManager.reset();
}


Future<Response> Controller::externalResourceProviderApi(
    const process::http::Request& request,
    const Option<Principal>& principal)
{
  if (!elected()) {
    return http.redirect(request);
  }

  CHECK_SOME(recovered);

  if (!recovered->isReady()) {
    return ServiceUnavailable("Controller has not finished recovery");
  }

  CHECK_NOTNULL(externalResourceProviderManager.get());
  return externalResourceProviderManager->api(request, principal);
}


void Controller::handleExternalResourceProviderMessage(
    const Future<ResourceProviderMessage>& message)
{
  if (!message.isReady()) {
    if (message.isFailed()) {
      LOG(ERROR) << "External resource provider message stream failed: "
                 << message.failure();
    }
    return;
  }

  switch (message->type) {
    case ResourceProviderMessage::Type::SUBSCRIBE: {
      CHECK_SOME(message->subscribe);
      const ResourceProviderInfo& info = message->subscribe->info;
      CHECK(info.has_id());
      CHECK(info.has_external());

      const ResourceProviderID& providerId = info.id();

      medios::resource_provider::registry::ResourceProvider regEntry;
      regEntry.mutable_id()->CopyFrom(providerId);
      regEntry.set_name(info.name());
      regEntry.set_type(info.type());
      regEntry.set_external_lifecycle(info.external().lifecycle());
      regEntry.set_requires_node_publish(
          info.external().requires_node_publish());
      knownExternalResourceProviders.put(providerId, regEntry);

      ExternalResourceProviderState& state =
        externalResourceProviders[providerId];
      state.info = info;
      state.subscribed = true;
      if (info.external().has_accounting_epoch()) {
        state.accountingEpoch = info.external().accounting_epoch();
      }

      // Record any pre-existing unreflected claims or non-terminal tracked
      // operations so the post-subscribe UPDATE_STATE can reconcile any
      // ApplyOperation that was dropped en route or lost before persistence.
      state.opsToReconcileOnNextUpdateState.clear();
      foreachpair (
          const UUID& opUuid,
          const PendingExternalClaim& claim,
          state.pendingClaims) {
        if (!claim.reflectedInUpdateState) {
          state.opsToReconcileOnNextUpdateState.insert(opUuid);
        }
      }
      foreachpair (
          const UUID& opUuid,
          const Operation* op,
          state.operations) {
        if (!protobuf::isTerminalState(op->latest_status().state())) {
          state.opsToReconcileOnNextUpdateState.insert(opUuid);
        }
      }

      // Reconstruct active REUSABLE allocations if nodes reregistered before
      // this provider subscribed.
      if (info.external().lifecycle() ==
            ResourceProviderInfo::ExternalInfo::REUSABLE) {
        state.usedResources = Resources();
        foreachvalue (const Node* node, nodes.registered) {
          foreachvalue (const auto& fwTasks, node->tasks) {
            foreachvalue (const Task* task, fwTasks) {
              if (!protobuf::isTerminalState(task->state()) &&
                  task->state() != TASK_UNREACHABLE) {
                Resources taskExt = Resources(task->resources()).filter(
                    [&providerId](const Resource& r) {
                      return r.has_provider_id() &&
                             r.provider_id() == providerId;
                    });
                taskExt.unallocate();
                state.usedResources += taskExt;
              }
            }
          }
        }
      }

      LOG(INFO) << "Subscribed external resource provider " << providerId
                << " (" << info.name() << ", lifecycle="
                << ResourceProviderInfo::ExternalInfo::Lifecycle_Name(
                       info.external().lifecycle())
                << ")";
      break;
    }

    case ResourceProviderMessage::Type::UPDATE_STATE: {
      CHECK_SOME(message->updateState);
      const ResourceProviderMessage::UpdateState& update =
        message->updateState.get();
      const ResourceProviderID& providerId = update.resourceProviderId;

      if (!externalResourceProviders.contains(providerId)) {
        LOG(WARNING) << "Ignoring UPDATE_STATE for unknown external provider "
                     << providerId;
        break;
      }

      ExternalResourceProviderState& state =
        externalResourceProviders.at(providerId);

      const Option<string> previousEpoch = state.accountingEpoch;
      if (update.accountingEpoch.isSome()) {
        state.accountingEpoch = update.accountingEpoch;
      }

      // If the accounting epoch changed, rescind all outstanding external
      // offers from the superseded epoch before updating available inventory.
      if (previousEpoch != state.accountingEpoch) {
        foreachvalue (Offer* offer, utils::copy(state.offers)) {
          rescindOffer(offer);
        }
      }

      Resources unallocatedTotal = update.totalResources;
      unallocatedTotal.unallocate();
      state.providerResources = unallocatedTotal;
      state.resourceVersion = update.resourceVersion;

      // Correlate applied operations atomically in the same turn:
      // (1) Drive any pending consumable launch or tracked standalone operation
      //     waiting on a lost reply.
      // (2) Mark reflected claims and release/acknowledge once resolved.
      foreachpair (
          const UUID& opUuid,
          const Operation& operation,
          update.operations) {
        state.opsToReconcileOnNextUpdateState.erase(opUuid);

        if (operation.has_latest_status() &&
            protobuf::isTerminalState(operation.latest_status().state())) {
          Option<UUID> statusUuid = operation.latest_status().has_uuid()
            ? Option<UUID>(operation.latest_status().uuid())
            : None();

          if (state.operations.contains(opUuid)) {
            if (state.pendingClaims.contains(opUuid)) {
              state.pendingClaims.erase(opUuid);
            }
            Operation* tracked = state.operations.at(opUuid);
            if (!protobuf::isTerminalState(tracked->latest_status().state())) {
              UpdateOperationStatusMessage synth;
              if (operation.has_framework_id()) {
                synth.mutable_framework_id()->CopyFrom(
                    operation.framework_id());
              }
              synth.mutable_status()->CopyFrom(operation.latest_status());
              synth.mutable_latest_status()->CopyFrom(
                  operation.latest_status());
              synth.mutable_operation_uuid()->CopyFrom(opUuid);
              handleExternalTrackedOperationUpdate(
                  state, providerId, tracked, std::move(synth));
            }
            continue;
          }

          if (state.pendingClaims.contains(opUuid)) {
            PendingExternalClaim& claim = state.pendingClaims.at(opUuid);
            claim.reflectedInUpdateState = true;
            if (statusUuid.isSome()) {
              claim.pendingAckStatusUuid = statusUuid;
            }
          }

          if (pendingConsumableLaunches.contains(opUuid)) {
            resolvePendingConsumableLaunch(
                opUuid,
                operation.latest_status(),
                statusUuid);
          }

          if (state.pendingClaims.contains(opUuid)) {
            if (operation.latest_status().state() != OPERATION_FINISHED) {
              if (statusUuid.isSome() &&
                  externalResourceProviderManager.get() != nullptr) {
                AcknowledgeOperationStatusMessage ack;
                ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
                ack.mutable_operation_uuid()->CopyFrom(opUuid);
                ack.mutable_resource_provider_id()->CopyFrom(providerId);
                externalResourceProviderManager->acknowledgeOperationStatus(
                    ack);
              }
              state.pendingClaims.erase(opUuid);
            } else {
              maybeAcknowledgeExternalClaim(opUuid);
            }
          }
        }

        // Track unacknowledged terminal RESERVE_CONSUMABLE operations from a
        // prior controller instance so failover recovery can reconcile them.
        if (!state.pendingClaims.contains(opUuid) &&
            !pendingConsumableLaunches.contains(opUuid) &&
            !state.operations.contains(opUuid) &&
            operation.info().type() == Offer::Operation::RESERVE_CONSUMABLE &&
            operation.has_latest_status() &&
            operation.latest_status().state() == OPERATION_FINISHED) {
          state.operations.put(opUuid, new Operation(operation));
        }
      }

      // Reconcile any pre-reconnect in-flight claims/operations that were
      // absent from the provider's post-subscribe UPDATE_STATE snapshot.
      if (!state.opsToReconcileOnNextUpdateState.empty() &&
          externalResourceProviderManager.get() != nullptr) {
        ReconcileOperationsMessage reconcileMsg;
        foreach (
            const UUID& missingUuid,
            state.opsToReconcileOnNextUpdateState) {
          ReconcileOperationsMessage::Operation* op =
            reconcileMsg.add_operations();
          op->mutable_operation_uuid()->CopyFrom(missingUuid);
          op->mutable_resource_provider_id()->CopyFrom(providerId);
        }
        state.opsToReconcileOnNextUpdateState.clear();
        externalResourceProviderManager->reconcileOperations(reconcileMsg);
      }

      // Rescind outstanding external offers if provider inventory shrank below
      // currently offered + pending quantities (e.g. out-of-band adjustment).
      Resources committedOrPending = state.usedResources;
      foreachvalue (const PendingExternalClaim& claim, state.pendingClaims) {
        if (!claim.reflectedInUpdateState) {
          Resources unalloc = claim.resource;
          unalloc.unallocate();
          committedOrPending += unalloc;
        }
      }

      if (!state.providerResources.contains(
              committedOrPending + state.offeredResources)) {
        foreachvalue (Offer* offer, utils::copy(state.offers)) {
          rescindOffer(offer);
        }
      }

      maybeReconcileRecoveredPreDispatchClaims();
      generateExternalOffers();
      break;
    }

    case ResourceProviderMessage::Type::UPDATE_OPERATION_STATUS: {
      CHECK_SOME(message->updateOperationStatus);
      UpdateOperationStatusMessage update =
        message->updateOperationStatus->update;

      if (!update.has_operation_uuid()) {
        if (update.has_framework_id()) {
          Framework* framework = getFramework(update.framework_id());
          if (framework != nullptr && framework->connected()) {
            framework->send(update);
          }
        }
        break;
      }

      const UUID& opUuid = update.operation_uuid();
      const Option<UUID> statusUuid = update.status().has_uuid()
        ? Option<UUID>(update.status().uuid())
        : None();

      const Option<ResourceProviderID> providerId =
        update.status().has_resource_provider_id()
          ? Option<ResourceProviderID>(update.status().resource_provider_id())
          : None();

      if (providerId.isSome() &&
          externalResourceProviders.contains(providerId.get())) {
        ExternalResourceProviderState& state =
          externalResourceProviders.at(providerId.get());

        state.opsToReconcileOnNextUpdateState.erase(opUuid);

        // Standalone external-only framework operation (from acceptExternalOnly)
        // or controller-originated RELEASE_CONSUMABLE operation.
        if (state.operations.contains(opUuid)) {
          if (state.pendingClaims.contains(opUuid) &&
              protobuf::isTerminalState(update.status().state())) {
            if (update.status().state() != OPERATION_FINISHED ||
                state.pendingClaims.at(opUuid).reflectedInUpdateState) {
              state.pendingClaims.erase(opUuid);
            }
          }

          Operation* operation = state.operations.at(opUuid);
          handleExternalTrackedOperationUpdate(
              state, providerId.get(), operation, std::move(update));
          break;
        }

        // Internal RESERVE_CONSUMABLE claim correlation for joint LAUNCH.
        if (state.pendingClaims.contains(opUuid) ||
            pendingConsumableLaunches.contains(opUuid)) {
          if (state.pendingClaims.contains(opUuid) && statusUuid.isSome()) {
            state.pendingClaims.at(opUuid).pendingAckStatusUuid = statusUuid;
          }

          if (pendingConsumableLaunches.contains(opUuid)) {
            resolvePendingConsumableLaunch(opUuid, update.status(), statusUuid);
          }

          if (protobuf::isTerminalState(update.status().state())) {
            if (update.status().state() != OPERATION_FINISHED) {
              // Failed/dropped reservation created no durable claim; ack
              // immediately and restore offerable inventory.
              if (statusUuid.isSome() &&
                  externalResourceProviderManager.get() != nullptr) {
                AcknowledgeOperationStatusMessage ack;
                ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
                ack.mutable_operation_uuid()->CopyFrom(opUuid);
                ack.mutable_resource_provider_id()->CopyFrom(providerId.get());
                externalResourceProviderManager->acknowledgeOperationStatus(
                    ack);
              }
              state.pendingClaims.erase(opUuid);
              generateExternalOffers();
            } else {
              maybeAcknowledgeExternalClaim(opUuid);
            }
          }
          break;
        }

        // Unknown operation UUID (e.g. stale status); acknowledge if needed
        // without forwarding unrequested controller-internal noise.
        if (statusUuid.isSome() && !update.status().has_operation_id() &&
            externalResourceProviderManager.get() != nullptr) {
          AcknowledgeOperationStatusMessage ack;
          ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
          ack.mutable_operation_uuid()->CopyFrom(opUuid);
          ack.mutable_resource_provider_id()->CopyFrom(providerId.get());
          externalResourceProviderManager->acknowledgeOperationStatus(ack);
        }
      }
      break;
    }

    case ResourceProviderMessage::Type::DISCONNECT: {
      CHECK_SOME(message->disconnect);
      const ResourceProviderID& providerId =
        message->disconnect->resourceProviderId;

      if (externalResourceProviders.contains(providerId)) {
        ExternalResourceProviderState& state =
          externalResourceProviders.at(providerId);
        state.subscribed = false;

        foreachvalue (Offer* offer, utils::copy(state.offers)) {
          rescindOffer(offer);
        }
      }
      break;
    }

    case ResourceProviderMessage::Type::REMOVE: {
      CHECK_SOME(message->remove);
      const ResourceProviderID& providerId =
        message->remove->resourceProviderId;

      if (externalResourceProviders.contains(providerId)) {
        ExternalResourceProviderState& state =
          externalResourceProviders.at(providerId);
        foreachvalue (Offer* offer, utils::copy(state.offers)) {
          rescindOffer(offer);
        }
        externalResourceProviders.erase(providerId);
      }
      knownExternalResourceProviders.erase(providerId);
      break;
    }
  }

  if (externalResourceProviderManager.get() != nullptr) {
    externalResourceProviderManager->messages().get()
      .onAny(defer(
          self(),
          &Self::handleExternalResourceProviderMessage,
          lambda::_1));
  }
}


void Controller::generateExternalOffers()
{
  if (!elected() || recovered.isNone() || !recovered->isReady()) {
    return;
  }

  // Collect deterministic ordered list of connected, active HTTP v1 frameworks
  // opted in to EXTERNAL_RESOURCES.
  vector<Framework*> candidates;
  foreachvalue (Framework* framework, frameworks.registered) {
    if (framework->connected() &&
        framework->active() &&
        framework->http().isSome() &&
        framework->capabilities.externalResources &&
        !framework->roles.empty()) {
      candidates.push_back(framework);
    }
  }

  if (candidates.empty()) {
    return;
  }

  std::sort(
      candidates.begin(),
      candidates.end(),
      [](const Framework* left, const Framework* right) {
        return left->id().value() < right->id().value();
      });

  foreachpair (
      const ResourceProviderID& providerId,
      ExternalResourceProviderState& provider,
      externalResourceProviders) {
    if (!provider.subscribed || provider.resourceVersion.isNone()) {
      continue;
    }

    Resources unavailable = provider.offeredResources;
    if (provider.info.external().lifecycle() ==
          ResourceProviderInfo::ExternalInfo::REUSABLE) {
      unavailable += provider.usedResources;
    } else {
      foreachvalue (const PendingExternalClaim& claim, provider.pendingClaims) {
        if (!claim.reflectedInUpdateState) {
          Resources unalloc = claim.resource;
          unalloc.unallocate();
          unavailable += unalloc;
        }
      }
    }

    Resources offerable = provider.providerResources - unavailable;
    if (offerable.empty()) {
      continue;
    }

    // Attempt round-robin selection starting at `externalOfferFrameworkCursor`.
    const size_t n = candidates.size();
    for (size_t offset = 0; offset < n && !offerable.empty(); ++offset) {
      const size_t idx = (externalOfferFrameworkCursor + offset) % n;
      Framework* framework = candidates[idx];

      // Determine role & matching resources for this framework.
      Option<string> chosenRole;
      Resources matched;

      foreach (const string& role, framework->roles) {
        if (suppressedExternalRoles.contains(framework->id()) &&
            suppressedExternalRoles.at(framework->id()).contains(role)) {
          continue;
        }

        Resources roleMatch = offerable.allocatableTo(role).filter(
            [framework](const Resource& resource) {
              return frameworkMatchesExternalResource(
                  framework->info, resource.name());
            });

        if (!roleMatch.empty()) {
          chosenRole = role;
          matched = roleMatch;
          break;
        }
      }

      if (chosenRole.isNone() || matched.empty()) {
        continue;
      }

      Resources allocatedSlice = matched;
      allocatedSlice.allocate(chosenRole.get());

      Offer* offer = new Offer();
      offer->mutable_id()->MergeFrom(newOfferId());
      offer->mutable_framework_id()->MergeFrom(framework->id());
      offer->mutable_resources()->MergeFrom(allocatedSlice);
      offer->mutable_allocation_info()->set_role(chosenRole.get());

      if (provider.info.has_external() &&
          !provider.info.external().required_node_attributes().empty()) {
        offer->mutable_attributes()->CopyFrom(
            provider.info.external().required_node_attributes());
      }

      offers[offer->id()] = offer;
      externalOfferProviders.put(offer->id(), providerId);
      provider.offers.put(offer->id(), offer);
      provider.offerEpochs.put(offer->id(), provider.accountingEpoch);
      provider.offeredResources += matched;
      offerable -= matched;

      framework->addOffer(offer);

      const Duration leaseTimeout = flags.offer_timeout.isSome()
        ? flags.offer_timeout.get()
        : DEFAULT_EXTERNAL_OFFER_TIMEOUT;

      offerTimers[offer->id()] =
        delay(leaseTimeout, self(), &Self::offerTimeout, offer->id());

      Offer wireOffer = *offer;
      if (!framework->capabilities.multiRole) {
        wireOffer.clear_allocation_info();
        foreach (Resource& resource, *wireOffer.mutable_resources()) {
          resource.clear_allocation_info();
        }
      }
      if (!framework->capabilities.reservationRefinement) {
        convertResourceFormat(
            wireOffer.mutable_resources(), PRE_RESERVATION_REFINEMENT);
      }

      ResourceOffersMessage message;
      *message.add_offers() = std::move(wireOffer);

      framework->metrics.offers_sent += 1;
      framework->send(message);

      externalOfferFrameworkCursor = (idx + 1) % n;
    }
  }
}


void Controller::recoverExternalOfferResources(
    const Offer* offer,
    bool advanceCursor)
{
  CHECK_NOTNULL(offer);

  if (!externalOfferProviders.contains(offer->id())) {
    return;
  }

  const ResourceProviderID providerId = externalOfferProviders.at(offer->id());
  externalOfferProviders.erase(offer->id());

  if (externalResourceProviders.contains(providerId)) {
    ExternalResourceProviderState& provider =
      externalResourceProviders.at(providerId);
    Resources unallocated = offer->resources();
    unallocated.unallocate();
    provider.offeredResources -= unallocated;
    provider.offers.erase(offer->id());
    provider.offerEpochs.erase(offer->id());
  }

  if (advanceCursor) {
    ++externalOfferFrameworkCursor;
  }
}


void Controller::rescindIncompatibleExternalOffers(
    Framework* framework,
    const FrameworkInfo& newInfo)
{
  CHECK_NOTNULL(framework);
  const protobuf::framework::Capabilities newCaps(newInfo.capabilities());

  foreach (Offer* offer, utils::copy(framework->offers)) {
    if (offer->has_node_id()) {
      continue;
    }

    if (!newCaps.externalResources) {
      rescindOffer(offer);
      continue;
    }

    foreach (const Resource& resource, offer->resources()) {
      if (!frameworkMatchesExternalResource(newInfo, resource.name())) {
        rescindOffer(offer);
        break;
      }
    }
  }
}


void Controller::populateExternalNoPrepProviderIds(
    RepeatedPtrField<ResourceProviderID>* out) const
{
  CHECK_NOTNULL(out);

  foreachpair (
      const ResourceProviderID& providerId,
      const ExternalResourceProviderState& provider,
      externalResourceProviders) {
    if (provider.info.has_external() &&
        !provider.info.external().requires_node_publish()) {
      out->Add()->CopyFrom(providerId);
    }
  }

  foreachpair (
      const ResourceProviderID& providerId,
      const medios::resource_provider::registry::ResourceProvider& reg,
      knownExternalResourceProviders) {
    if (!externalResourceProviders.contains(providerId) &&
        (!reg.has_requires_node_publish() || !reg.requires_node_publish())) {
      out->Add()->CopyFrom(providerId);
    }
  }
}


void Controller::allocateReusableExternalResources(const Resources& resources)
{
  foreach (const Resource& resource, resources) {
    if (resource.has_provider_id() &&
        isReusableExternalResourceProvider(resource.provider_id()) &&
        externalResourceProviders.contains(resource.provider_id())) {
      Resource unalloc = resource;
      unalloc.clear_allocation_info();
      externalResourceProviders.at(resource.provider_id()).usedResources +=
        unalloc;
    }
  }
}


void Controller::recoverReusableExternalResources(const Resources& resources)
{
  bool anyRecovered = false;
  foreach (const Resource& resource, resources) {
    if (resource.has_provider_id() &&
        isReusableExternalResourceProvider(resource.provider_id()) &&
        externalResourceProviders.contains(resource.provider_id())) {
      Resource unalloc = resource;
      unalloc.clear_allocation_info();
      externalResourceProviders.at(resource.provider_id()).usedResources -=
        unalloc;
      anyRecovered = true;
    }
  }

  if (anyRecovered) {
    generateExternalOffers();
  }
}


void Controller::reconstructExternalProviderUsedFromNode(const Node* node)
{
  CHECK_NOTNULL(node);

  foreachvalue (const auto& fwTasks, node->tasks) {
    foreachvalue (const Task* task, fwTasks) {
      if (!protobuf::isTerminalState(task->state()) &&
          task->state() != TASK_UNREACHABLE) {
        allocateReusableExternalResources(task->resources());
      }
    }
  }

  maybeReconcileRecoveredPreDispatchClaims();
}


void Controller::maybeReconcileRecoveredPreDispatchClaims()
{
  // Reconcile unacknowledged pre-dispatch RESERVE_CONSUMABLE operations from a
  // prior controller instance ONLY once every registry-recovered node has
  // reregistered without any failover-unreachable nodes.
  if (!nodes.recovered.empty()) {
    return;
  }

  hashset<string> knownTaskKeysOnNodes;
  hashset<string> knownBareTaskIdsOnNodes;
  auto recordTaskClaimKeys = [&](const Task& task) {
    knownBareTaskIdsOnNodes.insert(task.task_id().value());
    knownTaskKeysOnNodes.insert(
        task.framework_id().value() + ":" + task.task_id().value());
    if (task.has_labels()) {
      Option<string> claimLabel;
      Option<string> epochLabel;
      foreach (const Label& label, task.labels().labels()) {
        if (label.key() == "medios.erp.claim_id") {
          claimLabel = label.value();
        } else if (label.key() == "medios.erp.accounting_epoch") {
          epochLabel = label.value();
        }
      }
      if (claimLabel.isSome()) {
        knownBareTaskIdsOnNodes.insert(claimLabel.get());
        knownTaskKeysOnNodes.insert(
            task.framework_id().value() + ":" +
            epochLabel.getOrElse("") + ":" + claimLabel.get());
      }
    }
  };

  foreachvalue (const Node* node, nodes.registered) {
    foreachvalue (const auto& fwTasks, node->tasks) {
      foreachvalue (const Task* task, fwTasks) {
        recordTaskClaimKeys(*task);
      }
    }
  }
  foreachvalue (const Framework* framework, frameworks.registered) {
    foreach (const Owned<Task>& completed, framework->completedTasks) {
      recordTaskClaimKeys(*completed);
    }
    foreachkey (const TaskID& unreachableId, framework->unreachableTasks) {
      knownBareTaskIdsOnNodes.insert(unreachableId.value());
      knownTaskKeysOnNodes.insert(
          framework->id().value() + ":" + unreachableId.value());
    }
  }

  foreachpair (
      const ResourceProviderID& providerId,
      ExternalResourceProviderState& state,
      externalResourceProviders) {
    if (!state.subscribed || state.resourceVersion.isNone()) {
      continue;
    }

    foreachpair (
        const UUID& opUuid,
        Operation* operation,
        utils::copy(state.operations)) {
      if (operation->info().has_id() ||
          operation->info().type() != Offer::Operation::RESERVE_CONSUMABLE ||
          !operation->has_latest_status() ||
          operation->latest_status().state() != OPERATION_FINISHED) {
        continue;
      }

      const Offer::Operation::ReserveConsumable& reserve =
        operation->info().reserve_consumable();
      const string fwKey = operation->has_framework_id()
        ? operation->framework_id().value()
        : "";
      const string epochKey = reserve.has_accounting_epoch()
        ? reserve.accounting_epoch()
        : "";
      const string dedupKey =
        providerId.value() + ":" + fwKey + ":" + epochKey + ":" +
        reserve.claim_id();
      if (reconciledRecoveredClaimKeys.contains(dedupKey)) {
        continue;
      }

      const bool claimFoundOnNodes = operation->has_framework_id()
        ? (knownTaskKeysOnNodes.contains(fwKey + ":" + reserve.claim_id()) ||
           knownTaskKeysOnNodes.contains(
               fwKey + ":" + epochKey + ":" + reserve.claim_id()))
        : knownBareTaskIdsOnNodes.contains(reserve.claim_id());

      if (failoverUnreachableNodeOccurred || claimFoundOnNodes) {
        // Either the task reached a node or a node is unreachable (usage
        // uncertain): conservatively retain the reservation and acknowledge
        // the replayed status if needed.
        if (operation->latest_status().has_uuid() &&
            externalResourceProviderManager.get() != nullptr) {
          AcknowledgeOperationStatusMessage ack;
          ack.mutable_status_uuid()->CopyFrom(
              operation->latest_status().uuid());
          ack.mutable_operation_uuid()->CopyFrom(opUuid);
          ack.mutable_resource_provider_id()->CopyFrom(providerId);
          externalResourceProviderManager->acknowledgeOperationStatus(ack);
        }
        reconciledRecoveredClaimKeys.insert(dedupKey);
        state.operations.erase(opUuid);
        delete operation;
        continue;
      }

      // All registry nodes reregistered and none ever received `claim_id`:
      // this reservation was stranded before RunTaskMessage dispatch.
      reconciledRecoveredClaimKeys.insert(dedupKey);

      sendExternalReleaseConsumable(
          providerId,
          operation->has_framework_id()
            ? Option<FrameworkID>(operation->framework_id())
            : None(),
          reserve.resource(),
          reserve.claim_id(),
          reserve.has_accounting_epoch()
            ? Option<string>(reserve.accounting_epoch())
            : None());

      if (operation->latest_status().has_uuid() &&
          externalResourceProviderManager.get() != nullptr) {
        AcknowledgeOperationStatusMessage ack;
        ack.mutable_status_uuid()->CopyFrom(operation->latest_status().uuid());
        ack.mutable_operation_uuid()->CopyFrom(opUuid);
        ack.mutable_resource_provider_id()->CopyFrom(providerId);
        externalResourceProviderManager->acknowledgeOperationStatus(ack);
      }

      state.operations.erase(opUuid);
      delete operation;
    }
  }
}


Option<Error> Controller::validateTaskExternalResources(
    const TaskInfo& task) const
{
  if (task.has_executor()) {
    foreach (const Resource& resource, task.executor().resources()) {
      if (resource.has_provider_id() &&
          isExternalResourceProvider(resource.provider_id())) {
        return Error(
            "External provider resources must be declared on TaskInfo rather "
            "than ExecutorInfo");
      }
    }
  }

  hashset<ResourceProviderID> consumableProviders;
  foreach (const Resource& resource, task.resources()) {
    if (!resource.has_provider_id() ||
        !isExternalResourceProvider(resource.provider_id())) {
      continue;
    }

    const ResourceProviderID& providerId = resource.provider_id();
    if (!externalResourceProviders.contains(providerId) ||
        !externalResourceProviders.at(providerId).subscribed) {
      return Error(
          "External resource provider " + stringify(providerId) +
          " is not subscribed");
    }

    const ExternalResourceProviderState& provider =
      externalResourceProviders.at(providerId);
    if (provider.info.has_external() &&
        provider.info.external().requires_node_publish()) {
      return Error(
          "External resource provider " + stringify(providerId) +
          " requires node publication which is not supported");
    }

    if (isConsumableExternalResourceProvider(providerId)) {
      consumableProviders.insert(providerId);
    }
  }

  if (consumableProviders.size() > 1) {
    return Error(
        "A single task cannot consume from multiple CONSUMABLE external "
        "resource providers in Gate 0 / Phase 2B");
  }

  return None();
}


void Controller::startPendingConsumableLaunch(
    Framework* framework,
    Node* node,
    const TaskInfo& task,
    bool launchExecutor,
    bool executorAddedToNode,
    const Resources& nodeConsumed,
    const Resources& reusableExternalConsumed)
{
  CHECK_NOTNULL(framework);
  CHECK_NOTNULL(node);
  CHECK_NOTNULL(externalResourceProviderManager.get());

  Resources consumableSlice;
  Option<ResourceProviderID> providerId;
  foreach (const Resource& resource, task.resources()) {
    if (resource.has_provider_id() &&
        isConsumableExternalResourceProvider(resource.provider_id())) {
      providerId = resource.provider_id();
      consumableSlice += resource;
    }
  }

  CHECK_SOME(providerId);
  CHECK_EQ(1u, consumableSlice.size());

  ExternalResourceProviderState& provider =
    externalResourceProviders.at(providerId.get());
  CHECK_SOME(provider.resourceVersion);

  const UUID opUuid = protobuf::createUUID();

  Offer::Operation reserveOp;
  reserveOp.set_type(Offer::Operation::RESERVE_CONSUMABLE);
  Offer::Operation::ReserveConsumable* reserve =
    reserveOp.mutable_reserve_consumable();
  reserve->mutable_resource()->CopyFrom(*consumableSlice.begin());
  reserve->set_claim_id(task.task_id().value());
  if (provider.accountingEpoch.isSome()) {
    reserve->set_accounting_epoch(provider.accountingEpoch.get());
  }

  PendingExternalClaim claim;
  claim.operationUuid = opUuid;
  claim.providerId = providerId.get();
  claim.frameworkId = framework->id();
  claim.claimId = task.task_id().value();
  claim.accountingEpoch = provider.accountingEpoch;
  claim.resource = consumableSlice;
  provider.pendingClaims.put(opUuid, claim);

  PendingConsumableLaunch pending;
  pending.operationUuid = opUuid;
  pending.providerId = providerId.get();
  pending.frameworkId = framework->id();
  pending.nodeId = node->id;
  pending.task = task;
  pending.launchExecutor = launchExecutor;
  pending.executorAddedToNode = executorAddedToNode;
  pending.nodeConsumed = nodeConsumed;
  pending.reusableExternalConsumed = reusableExternalConsumed;
  pending.accountingEpoch = provider.accountingEpoch;
  pendingConsumableLaunches.put(opUuid, pending);

  ApplyOperationMessage applyMsg;
  applyMsg.mutable_framework_id()->CopyFrom(framework->id());
  applyMsg.mutable_operation_info()->CopyFrom(reserveOp);
  applyMsg.mutable_operation_uuid()->CopyFrom(opUuid);
  applyMsg.mutable_resource_version_uuid()
    ->mutable_resource_provider_id()
    ->CopyFrom(providerId.get());
  applyMsg.mutable_resource_version_uuid()->mutable_uuid()->CopyFrom(
      provider.resourceVersion.get());

  externalResourceProviderManager->applyOperation(applyMsg);
}


void Controller::resolvePendingConsumableLaunch(
    const UUID& operationUuid,
    const OperationStatus& status,
    const Option<UUID>& statusUuid)
{
  if (!pendingConsumableLaunches.contains(operationUuid)) {
    return;
  }

  if (!protobuf::isTerminalState(status.state())) {
    return;
  }

  PendingConsumableLaunch pending =
    pendingConsumableLaunches.at(operationUuid);
  pendingConsumableLaunches.erase(operationUuid);

  Framework* framework = getFramework(pending.frameworkId);
  Node* node = nodes.registered.get(pending.nodeId);

  auto rollbackHeldComputeAndExecutor = [&]() {
    if (!pending.reusableExternalConsumed.empty()) {
      recoverReusableExternalResources(pending.reusableExternalConsumed);
    }

    if (node != nullptr) {
      if (!pending.nodeConsumed.empty()) {
        allocator->recoverResources(
            pending.frameworkId,
            pending.nodeId,
            pending.nodeConsumed,
            None(),
            true);
      }

      if (pending.executorAddedToNode && pending.task.has_executor()) {
        releaseOrTransferPendingExecutor(
            node,
            pending.frameworkId,
            pending.task.executor().executor_id());
      }

      checkAndTransitionDrainingNode(node);
    }
  };

  if (status.state() != OPERATION_FINISHED) {
    rollbackHeldComputeAndExecutor();

    if (!pending.abortedBeforeFinish && framework != nullptr) {
      const TaskState failState =
        framework->capabilities.partitionAware ? TASK_DROPPED : TASK_LOST;
      const string reasonMsg = status.has_message()
        ? status.message()
        : "External consumable reservation rejected";

      const StatusUpdate& update = protobuf::createStatusUpdate(
          framework->id(),
          pending.nodeId,
          pending.task.task_id(),
          failState,
          TaskStatus::SOURCE_CONTROLLER,
          None(),
          reasonMsg,
          TaskStatus::REASON_RESOURCES_UNKNOWN);

      if (framework->capabilities.partitionAware) {
        metrics->tasks_dropped++;
      } else {
        metrics->tasks_lost++;
      }
      metrics->incrementTasksStates(
          failState,
          TaskStatus::SOURCE_CONTROLLER,
          TaskStatus::REASON_RESOURCES_UNKNOWN);

      forward(update, UPID(), framework);
    }
    return;
  }

  // Reservation succeeded (`OPERATION_FINISHED`)!
  // Verify that the launch was not aborted while in flight and that both
  // framework and target node remain usable before dispatching RunTaskMessage.
  const bool nodeUsable =
    node != nullptr && node->connected && !nodes.draining.contains(node->id);
  const bool frameworkUsable = framework != nullptr;

  if (pending.abortedBeforeFinish || !nodeUsable || !frameworkUsable) {
    if (!pending.abortedBeforeFinish) {
      rollbackHeldComputeAndExecutor();

      if (framework != nullptr) {
        const TaskState dropState =
          framework->capabilities.partitionAware ? TASK_DROPPED : TASK_LOST;
        const TaskStatus::Reason reason = node == nullptr
          ? TaskStatus::REASON_NODE_REMOVED
          : TaskStatus::REASON_NODE_DISCONNECTED;
        const StatusUpdate& update = protobuf::createStatusUpdate(
            framework->id(),
            pending.nodeId,
            pending.task.task_id(),
            dropState,
            TaskStatus::SOURCE_CONTROLLER,
            None(),
            "Target node became unavailable before task dispatch",
            reason);

        if (framework->capabilities.partitionAware) {
          metrics->tasks_dropped++;
        } else {
          metrics->tasks_lost++;
        }
        metrics->incrementTasksStates(
            dropState, TaskStatus::SOURCE_CONTROLLER, reason);

        forward(update, UPID(), framework);
      }
    }

    // Zero external spend occurred because RunTaskMessage was never sent:
    // release the reservation under its original accounting epoch.
    if (externalResourceProviders.contains(pending.providerId) &&
        externalResourceProviders.at(pending.providerId)
          .pendingClaims.contains(operationUuid)) {
      PendingExternalClaim& claim =
        externalResourceProviders.at(pending.providerId)
          .pendingClaims.at(operationUuid);
      claim.launchResolved = true;
      if (statusUuid.isSome()) {
        claim.pendingAckStatusUuid = statusUuid;
      }

      sendExternalReleaseConsumable(
          pending.providerId,
          pending.frameworkId,
          claim.resource,
          claim.claimId,
          claim.accountingEpoch);
    }
    return;
  }

  // Stamp deterministic reservation correlation labels onto TaskInfo.
  TaskInfo launchTask = pending.task;
  ensureLabel(&launchTask, "medios.erp.claim_id", launchTask.task_id().value());
  if (pending.accountingEpoch.isSome()) {
    ensureLabel(
        &launchTask,
        "medios.erp.accounting_epoch",
        pending.accountingEpoch.get());
  }

  addTask(launchTask, framework, node);

  RunTaskMessage message;
  message.mutable_framework()->MergeFrom(framework->info);

  hashmap<Option<ResourceProviderID>, UUID> resourceVersions;
  if (node->resourceVersion.isSome()) {
    resourceVersions.put(None(), node->resourceVersion.get());
  }
  foreachpair (
      const ResourceProviderID& rpId,
      const Node::ResourceProvider& rp,
      node->resourceProviders) {
    resourceVersions.put(rpId, rp.resourceVersion);
  }
  message.mutable_resource_version_uuids()->CopyFrom(
      protobuf::createResourceVersions(resourceVersions));
  populateExternalNoPrepProviderIds(
      message.mutable_external_no_prep_provider_ids());

  message.set_pid(framework->pid().getOrElse(UPID()));
  message.mutable_task()->MergeFrom(launchTask);
  message.set_launch_executor(pending.launchExecutor);

  if (HookManager::hooksAvailable()) {
    *message.mutable_task()->mutable_labels() =
      HookManager::controllerLaunchTaskLabelDecorator(
          launchTask, framework->info, node->info);
  }

  if (!node->capabilities.reservationRefinement) {
    CHECK_SOME(downgradeResources(&message));
  }

  Offer::Operation launchMetricOp;
  launchMetricOp.set_type(Offer::Operation::LAUNCH);
  framework->metrics.incrementOperation(launchMetricOp);

  send(node->pid, message);

  if (externalResourceProviders.contains(pending.providerId) &&
      externalResourceProviders.at(pending.providerId)
        .pendingClaims.contains(operationUuid)) {
    PendingExternalClaim& claim =
      externalResourceProviders.at(pending.providerId)
        .pendingClaims.at(operationUuid);
    claim.launchResolved = true;
    if (statusUuid.isSome()) {
      claim.pendingAckStatusUuid = statusUuid;
    }
  }
}


void Controller::maybeAcknowledgeExternalClaim(const UUID& operationUuid)
{
  foreachpair (
      const ResourceProviderID& providerId,
      ExternalResourceProviderState& state,
      externalResourceProviders) {
    if (!state.pendingClaims.contains(operationUuid)) {
      continue;
    }

    const PendingExternalClaim claim = state.pendingClaims.at(operationUuid);
    if (!claim.reflectedInUpdateState || !claim.launchResolved) {
      return;
    }

    if (claim.pendingAckStatusUuid.isSome() &&
        externalResourceProviderManager.get() != nullptr) {
      AcknowledgeOperationStatusMessage ack;
      ack.mutable_status_uuid()->CopyFrom(claim.pendingAckStatusUuid.get());
      ack.mutable_operation_uuid()->CopyFrom(operationUuid);
      ack.mutable_resource_provider_id()->CopyFrom(providerId);
      externalResourceProviderManager->acknowledgeOperationStatus(ack);
    }

    state.pendingClaims.erase(operationUuid);
    return;
  }
}


void Controller::sendExternalReleaseConsumable(
    const ResourceProviderID& providerId,
    const Option<FrameworkID>& frameworkId,
    const Resources& resource,
    const string& claimId,
    const Option<string>& accountingEpoch)
{
  if (!externalResourceProviders.contains(providerId) ||
      externalResourceProviderManager.get() == nullptr) {
    return;
  }

  ExternalResourceProviderState& provider =
    externalResourceProviders.at(providerId);
  if (provider.resourceVersion.isNone() || resource.empty()) {
    return;
  }

  Offer::Operation releaseOp;
  releaseOp.set_type(Offer::Operation::RELEASE_CONSUMABLE);
  Offer::Operation::ReleaseConsumable* release =
    releaseOp.mutable_release_consumable();
  release->mutable_resource()->CopyFrom(*resource.begin());
  release->set_claim_id(claimId);
  if (accountingEpoch.isSome()) {
    release->set_accounting_epoch(accountingEpoch.get());
  }

  const UUID opUuid = protobuf::createUUID();
  Operation* opRecord = new Operation(protobuf::createOperation(
      releaseOp,
      protobuf::createOperationStatus(
          OPERATION_PENDING,
          None(),
          None(),
          None(),
          None(),
          None(),
          providerId),
      frameworkId,
      None(),
      opUuid));
  provider.operations.put(opUuid, opRecord);

  ApplyOperationMessage applyMsg;
  if (frameworkId.isSome()) {
    applyMsg.mutable_framework_id()->CopyFrom(frameworkId.get());
  }
  applyMsg.mutable_operation_info()->CopyFrom(releaseOp);
  applyMsg.mutable_operation_uuid()->CopyFrom(opUuid);
  applyMsg.mutable_resource_version_uuid()
    ->mutable_resource_provider_id()
    ->CopyFrom(providerId);
  applyMsg.mutable_resource_version_uuid()->mutable_uuid()->CopyFrom(
      provider.resourceVersion.get());

  externalResourceProviderManager->applyOperation(applyMsg);
}


void Controller::acceptExternalOnly(
    Framework* framework,
    const Resource::AllocationInfo& allocationInfo,
    medios::scheduler::Call::Accept&& accept)
{
  CHECK_NOTNULL(framework);

  Resources offeredResources;
  size_t offersAccepted = 0;

  foreach (const OfferID& offerId, accept.offer_ids()) {
    Offer* offer = getOffer(offerId);
    if (offer == nullptr) {
      continue;
    }
    offeredResources += offer->resources();
    ++offersAccepted;
    // Remove offer without restoring offerable yet; unused remainder is
    // restored at the end of this method.
    const ResourceProviderID providerId =
      externalOfferProviders.at(offer->id());
    externalOfferProviders.erase(offer->id());
    if (externalResourceProviders.contains(providerId)) {
      ExternalResourceProviderState& provider =
        externalResourceProviders.at(providerId);
      Resources unalloc = offer->resources();
      unalloc.unallocate();
      provider.offeredResources -= unalloc;
      provider.offers.erase(offer->id());
      provider.offerEpochs.erase(offer->id());
    }
    _removeOffer(framework, offer);
  }

  framework->metrics.offers_accepted += offersAccepted;

  Resources remainingResources = offeredResources;

  foreach (Offer::Operation operation, accept.operations()) {
    Option<Error> error = validateAndUpgradeResources(&operation);
    if (error.isNone()) {
      protobuf::injectAllocationInfo(&operation, allocationInfo);
    }

    if (operation.type() == Offer::Operation::LAUNCH ||
        operation.type() == Offer::Operation::LAUNCH_GROUP) {
      const RepeatedPtrField<TaskInfo>& tasks =
        operation.type() == Offer::Operation::LAUNCH
          ? operation.launch().task_infos()
          : operation.launch_group().task_group().tasks();

      foreach (const TaskInfo& task, tasks) {
        const StatusUpdate& update = protobuf::createStatusUpdate(
            framework->id(),
            task.has_node_id() ? Option<NodeID>(task.node_id()) : None(),
            task.task_id(),
            TASK_ERROR,
            TaskStatus::SOURCE_CONTROLLER,
            None(),
            "LAUNCH requires a node-scoped compute offer",
            TaskStatus::REASON_TASK_INVALID);
        metrics->tasks_error++;
        metrics->incrementTasksStates(
            TASK_ERROR,
            TaskStatus::SOURCE_CONTROLLER,
            TaskStatus::REASON_TASK_INVALID);
        forward(update, UPID(), framework);
      }
      continue;
    }

    if (error.isSome()) {
      drop(framework, operation, error->message);
      continue;
    }

    if (operation.type() != Offer::Operation::RESERVE_CONSUMABLE) {
      drop(
          framework,
          operation,
          "Unsupported external-only offer operation " +
            Offer::Operation::Type_Name(operation.type()));
      continue;
    }

    const Resource& consumed = operation.reserve_consumable().resource();
    if (!remainingResources.contains(consumed)) {
      drop(
          framework,
          operation,
          "External offer resources do not contain " + stringify(consumed));
      continue;
    }

    const ResourceProviderID& providerId = consumed.provider_id();
    if (!isConsumableExternalResourceProvider(providerId) ||
        !externalResourceProviders.contains(providerId) ||
        !externalResourceProviders.at(providerId).subscribed) {
      drop(
          framework,
          operation,
          "External consumable provider " + stringify(providerId) +
            " is not available");
      continue;
    }

    ExternalResourceProviderState& provider =
      externalResourceProviders.at(providerId);
    if (provider.info.has_external() &&
        provider.info.external().requires_node_publish()) {
      drop(
          framework,
          operation,
          "External resource provider " + stringify(providerId) +
            " requires node publication which is not supported");
      continue;
    }
    CHECK_SOME(provider.resourceVersion);

    if (!operation.reserve_consumable().has_accounting_epoch() &&
        provider.accountingEpoch.isSome()) {
      operation.mutable_reserve_consumable()->set_accounting_epoch(
          provider.accountingEpoch.get());
    }

    remainingResources -= consumed;

    const UUID opUuid = protobuf::createUUID();
    Operation* opObj = new Operation(protobuf::createOperation(
        operation,
        protobuf::createOperationStatus(
            OPERATION_PENDING,
            operation.has_id()
              ? Option<OperationID>(operation.id())
              : None(),
            None(),
            None(),
            None(),
            None(),
            providerId),
        framework->id(),
        None(),
        opUuid));

    provider.operations.put(opUuid, opObj);
    framework->addOperation(opObj);

    PendingExternalClaim claim;
    claim.operationUuid = opUuid;
    claim.providerId = providerId;
    claim.frameworkId = framework->id();
    claim.claimId = operation.reserve_consumable().claim_id();
    claim.accountingEpoch = provider.accountingEpoch;
    claim.resource = consumed;
    claim.launchResolved = true;
    provider.pendingClaims.put(opUuid, claim);

    ApplyOperationMessage applyMsg;
    applyMsg.mutable_framework_id()->CopyFrom(framework->id());
    applyMsg.mutable_operation_info()->CopyFrom(operation);
    applyMsg.mutable_operation_uuid()->CopyFrom(opUuid);
    applyMsg.mutable_resource_version_uuid()
      ->mutable_resource_provider_id()
      ->CopyFrom(providerId);
    applyMsg.mutable_resource_version_uuid()->mutable_uuid()->CopyFrom(
        provider.resourceVersion.get());

    framework->metrics.incrementOperation(operation);
    externalResourceProviderManager->applyOperation(applyMsg);
  }

  generateExternalOffers();
}


bool Controller::tryKillPendingConsumableLaunch(
    Framework* framework,
    const TaskID& taskId,
    const Option<NodeID>& nodeId)
{
  CHECK_NOTNULL(framework);

  foreachpair (
      const UUID& opUuid,
      PendingConsumableLaunch& pending,
      pendingConsumableLaunches) {
    if (pending.frameworkId != framework->id() ||
        pending.task.task_id() != taskId ||
        pending.abortedBeforeFinish) {
      continue;
    }

    if (nodeId.isSome() && nodeId.get() != pending.nodeId) {
      LOG(WARNING) << "Cannot kill pending task " << taskId << " of node "
                   << nodeId.get() << " of framework " << *framework
                   << " because it belongs to different node "
                   << pending.nodeId;
      return true;
    }

    pending.abortedBeforeFinish = true;

    if (!pending.reusableExternalConsumed.empty()) {
      recoverReusableExternalResources(pending.reusableExternalConsumed);
      pending.reusableExternalConsumed = Resources();
    }

    Node* node = nodes.registered.get(pending.nodeId);
    if (node != nullptr) {
      if (!pending.nodeConsumed.empty()) {
        allocator->recoverResources(
            pending.frameworkId,
            pending.nodeId,
            pending.nodeConsumed,
            None(),
            true);
        pending.nodeConsumed = Resources();
      }

      if (pending.executorAddedToNode && pending.task.has_executor()) {
        pending.executorAddedToNode = false;
        releaseOrTransferPendingExecutor(
            node,
            pending.frameworkId,
            pending.task.executor().executor_id());
      }

      checkAndTransitionDrainingNode(node);
    }

    const StatusUpdate& update = protobuf::createStatusUpdate(
        framework->id(),
        pending.nodeId,
        taskId,
        TASK_KILLED,
        TaskStatus::SOURCE_CONTROLLER,
        None(),
        "Task killed before consumable reservation completed");

    metrics->tasks_killed++;
    forward(update, UPID(), framework);

    (void)opUuid;
    return true;
  }

  return false;
}


void Controller::abortPendingConsumableLaunchesForNode(
    const NodeID& nodeId,
    TaskStatus::Reason reason,
    const string& message)
{
  Node* node = nodes.registered.get(nodeId);

  foreachvalue (
      PendingConsumableLaunch& pending, pendingConsumableLaunches) {
    if (pending.nodeId != nodeId || pending.abortedBeforeFinish) {
      continue;
    }

    pending.abortedBeforeFinish = true;

    if (!pending.reusableExternalConsumed.empty()) {
      recoverReusableExternalResources(pending.reusableExternalConsumed);
      pending.reusableExternalConsumed = Resources();
    }

    if (node != nullptr) {
      if (!pending.nodeConsumed.empty()) {
        allocator->recoverResources(
            pending.frameworkId,
            pending.nodeId,
            pending.nodeConsumed,
            None(),
            true);
        pending.nodeConsumed = Resources();
      }

      if (pending.executorAddedToNode && pending.task.has_executor()) {
        pending.executorAddedToNode = false;
        releaseOrTransferPendingExecutor(
            node,
            pending.frameworkId,
            pending.task.executor().executor_id());
      }
    }

    Framework* framework = getFramework(pending.frameworkId);
    if (framework != nullptr) {
      const TaskState dropState =
        framework->capabilities.partitionAware ? TASK_DROPPED : TASK_LOST;
      const StatusUpdate& update = protobuf::createStatusUpdate(
          framework->id(),
          pending.nodeId,
          pending.task.task_id(),
          dropState,
          TaskStatus::SOURCE_CONTROLLER,
          None(),
          message,
          reason);

      if (framework->capabilities.partitionAware) {
        metrics->tasks_dropped++;
      } else {
        metrics->tasks_lost++;
      }
      metrics->incrementTasksStates(
          dropState, TaskStatus::SOURCE_CONTROLLER, reason);

      forward(update, UPID(), framework);
    }
  }
}


void Controller::abortPendingConsumableLaunchesForFramework(
    Framework* framework)
{
  CHECK_NOTNULL(framework);

  foreachvalue (
      PendingConsumableLaunch& pending, pendingConsumableLaunches) {
    if (pending.frameworkId != framework->id() ||
        pending.abortedBeforeFinish) {
      continue;
    }

    pending.abortedBeforeFinish = true;

    if (!pending.reusableExternalConsumed.empty()) {
      recoverReusableExternalResources(pending.reusableExternalConsumed);
      pending.reusableExternalConsumed = Resources();
    }

    Node* node = nodes.registered.get(pending.nodeId);
    if (node != nullptr) {
      if (!pending.nodeConsumed.empty()) {
        allocator->recoverResources(
            pending.frameworkId,
            pending.nodeId,
            pending.nodeConsumed,
            None(),
            true);
        pending.nodeConsumed = Resources();
      }

      if (pending.executorAddedToNode && pending.task.has_executor()) {
        pending.executorAddedToNode = false;
        releaseOrTransferPendingExecutor(
            node,
            pending.frameworkId,
            pending.task.executor().executor_id());
      }

      checkAndTransitionDrainingNode(node);
    }
  }
}


void Controller::releaseOrTransferPendingExecutor(
    Node* node,
    const FrameworkID& frameworkId,
    const ExecutorID& executorId)
{
  CHECK_NOTNULL(node);

  if (!node->hasExecutor(frameworkId, executorId)) {
    return;
  }

  // If another non-aborted PendingConsumableLaunch on the same (framework, node)
  // shares this newly added custom executor, transfer launch/cleanup ownership
  // to it so the executor is not prematurely removed before that sibling task
  // dispatches.
  foreachvalue (PendingConsumableLaunch& sibling, pendingConsumableLaunches) {
    if (!sibling.abortedBeforeFinish &&
        sibling.frameworkId == frameworkId &&
        sibling.nodeId == node->id &&
        sibling.task.has_executor() &&
        sibling.task.executor().executor_id() == executorId) {
      sibling.launchExecutor = true;
      sibling.executorAddedToNode = true;
      return;
    }
  }

  bool usedByActiveTask = false;
  if (node->tasks.contains(frameworkId)) {
    foreachvalue (Task* activeTask, node->tasks.at(frameworkId)) {
      if (activeTask->has_executor_id() &&
          activeTask->executor_id() == executorId) {
        usedByActiveTask = true;
        break;
      }
    }
  }

  if (!usedByActiveTask) {
    removeExecutor(node, frameworkId, executorId);
  }
}


void Controller::handleExternalTrackedOperationUpdate(
    ExternalResourceProviderState& state,
    const ResourceProviderID& providerId,
    Operation* operation,
    UpdateOperationStatusMessage update)
{
  CHECK_NOTNULL(operation);
  (void)state;

  const UUID opUuid = operation->uuid();
  const Option<UUID> statusUuid = update.status().has_uuid()
    ? Option<UUID>(update.status().uuid())
    : None();

  if (!operation->has_framework_id() ||
      operation->info().type() == Offer::Operation::RELEASE_CONSUMABLE) {
    // Controller-originated operation (e.g. RELEASE_CONSUMABLE, never added to
    // framework->operations): acknowledge directly and clean up when terminal.
    if (statusUuid.isSome() &&
        externalResourceProviderManager.get() != nullptr) {
      AcknowledgeOperationStatusMessage ack;
      ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
      ack.mutable_operation_uuid()->CopyFrom(opUuid);
      ack.mutable_resource_provider_id()->CopyFrom(providerId);
      externalResourceProviderManager->acknowledgeOperationStatus(ack);
    }
    if (protobuf::isTerminalState(update.status().state())) {
      state.operations.erase(opUuid);
      delete operation;
    }
    return;
  }

  const FrameworkID frameworkId = operation->framework_id();
  update.mutable_framework_id()->CopyFrom(frameworkId);
  if (operation->info().has_id()) {
    update.mutable_status()->mutable_operation_id()->CopyFrom(
        operation->info().id());
  }

  updateOperation(operation, update, false);
  CHECK(operation->statuses_size() > 0);
  const OperationStatus& latestStatus = *operation->statuses().rbegin();

  const bool frameworkWillAcknowledge =
    operation->info().has_id() && !isCompletedFramework(frameworkId);

  if (frameworkWillAcknowledge) {
    Framework* framework = getFramework(frameworkId);
    if (framework != nullptr && framework->connected()) {
      framework->send(update);
    }

    if (protobuf::isTerminalState(latestStatus.state()) &&
        !latestStatus.has_uuid()) {
      removeOperation(operation);
    }
  } else {
    if (latestStatus.has_uuid() &&
        externalResourceProviderManager.get() != nullptr) {
      AcknowledgeOperationStatusMessage ack;
      ack.mutable_status_uuid()->CopyFrom(latestStatus.uuid());
      ack.mutable_operation_uuid()->CopyFrom(opUuid);
      ack.mutable_resource_provider_id()->CopyFrom(providerId);
      externalResourceProviderManager->acknowledgeOperationStatus(ack);
    }

    if (protobuf::isTerminalState(latestStatus.state())) {
      removeOperation(operation);
    }
  }

  if (protobuf::isTerminalState(latestStatus.state()) &&
      latestStatus.state() != OPERATION_FINISHED) {
    generateExternalOffers();
  }
}


void Controller::handleExternalAcknowledgeOperationStatus(
    Framework* framework,
    medios::scheduler::Call::AcknowledgeOperationStatus&& acknowledge)
{
  CHECK_NOTNULL(framework);
  CHECK(acknowledge.has_resource_provider_id());

  const ResourceProviderID& providerId = acknowledge.resource_provider_id();
  const OperationID& operationId = acknowledge.operation_id();

  Try<id::UUID> statusUuid_ = id::UUID::fromBytes(acknowledge.uuid());
  if (statusUuid_.isError()) {
    metrics->invalid_operation_status_update_acknowledgements++;
    return;
  }
  const id::UUID statusUuid = statusUuid_.get();

  const Option<UUID> opUuid_ = framework->operationUUIDs.get(operationId);
  if (opUuid_.isNone() || !externalResourceProviders.contains(providerId)) {
    metrics->invalid_operation_status_update_acknowledgements++;
    return;
  }

  const UUID opUuid = opUuid_.get();
  ExternalResourceProviderState& state =
    externalResourceProviders.at(providerId);

  if (!state.operations.contains(opUuid)) {
    metrics->invalid_operation_status_update_acknowledgements++;
    return;
  }

  Operation* operation = state.operations.at(opUuid);

  auto it = std::find_if(
      operation->statuses().begin(),
      operation->statuses().end(),
      [&statusUuid](const OperationStatus& opStatus) {
        return opStatus.has_uuid() &&
               opStatus.uuid().value() == statusUuid.toBytes();
      });

  if (it == operation->statuses().end()) {
    LOG(WARNING)
      << "Ignoring external operation status acknowledgement for unknown "
      << "status " << statusUuid << " of operation '" << operationId << "'";
    metrics->invalid_operation_status_update_acknowledgements++;
    return;
  }

  const bool isTerminal = protobuf::isTerminalState(it->state());
  if (isTerminal) {
    removeOperation(operation);
  }

  if (externalResourceProviderManager.get() != nullptr) {
    AcknowledgeOperationStatusMessage ack;
    ack.mutable_status_uuid()->CopyFrom(protobuf::createUUID(statusUuid));
    ack.mutable_operation_uuid()->CopyFrom(opUuid);
    ack.mutable_resource_provider_id()->CopyFrom(providerId);
    externalResourceProviderManager->acknowledgeOperationStatus(ack);
  }

  metrics->valid_operation_status_update_acknowledgements++;
}


bool Controller::tryReconcileExternalOperation(
    Framework* framework,
    const medios::scheduler::Call::ReconcileOperations::Operation& operation,
    OperationStatus* outStatus)
{
  CHECK_NOTNULL(framework);
  CHECK_NOTNULL(outStatus);

  if (operation.has_node_id() || !operation.has_resource_provider_id()) {
    return false;
  }

  const ResourceProviderID& providerId = operation.resource_provider_id();
  if (!isExternalResourceProvider(providerId)) {
    return false;
  }

  if (externalResourceProviders.contains(providerId) &&
      externalResourceProviders.at(providerId).subscribed) {
    *outStatus = protobuf::createOperationStatus(
        OperationState::OPERATION_UNKNOWN,
        operation.operation_id(),
        "Reconciliation: External operation is unknown",
        None(),
        None(),
        None(),
        providerId);
  } else {
    *outStatus = protobuf::createOperationStatus(
        OperationState::OPERATION_RECOVERING,
        operation.operation_id(),
        "Reconciliation: External resource provider is disconnected",
        None(),
        None(),
        None(),
        providerId);
  }

  return true;
}

} // namespace controller {
} // namespace internal {
} // namespace medios {
