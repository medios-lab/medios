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

#include "controller/external_resources.hpp"

#include <algorithm>
#include <functional>

#include <medios/attributes.hpp>
#include <medios/type_utils.hpp>

#include <process/clock.hpp>
#include <process/defer.hpp>
#include <process/delay.hpp>

#include <stout/check.hpp>
#include <stout/foreach.hpp>
#include <stout/stringify.hpp>
#include <stout/utils.hpp>
#include <stout/uuid.hpp>

#include "common/authorization.hpp"
#include "common/http.hpp"
#include "common/protobuf_utils.hpp"
#include "common/resources_utils.hpp"

#include "controller/controller.hpp"

#include "hook/manager.hpp"

#include "resource_provider/registrar.hpp"

using std::pair;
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
constexpr size_t MAX_UNVERIFIED_EXTERNAL_CLAIMS = 1000;


struct ExternalSelector
{
  Option<string> providerName;
  string resourceName;
};


ExternalSelector parseExternalSelector(const string& token)
{
  const size_t slash = token.find('/');
  if (slash == string::npos) {
    return ExternalSelector{None(), token};
  }
  return ExternalSelector{
      token.substr(0, slash),
      token.substr(slash + 1)};
}


bool frameworkMatchesExternalResource(
    const FrameworkInfo& frameworkInfo,
    const string& poolName,
    const string& resourceName)
{
  if (frameworkInfo.external_resource_names().empty()) {
    return true;
  }

  const string qualified = poolName.empty()
    ? resourceName
    : (poolName + "/" + resourceName);

  foreach (const string& allowed, frameworkInfo.external_resource_names()) {
    if (allowed == resourceName || allowed == qualified) {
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


void ensureCommandEnv(
    TaskInfo* task,
    const string& name,
    const string& value)
{
  if (!task->has_command()) {
    return;
  }

  Environment* env = task->mutable_command()->mutable_environment();
  foreach (const Environment::Variable& var, env->variables()) {
    if (var.name() == name) {
      return;
    }
  }

  Environment::Variable* added = env->add_variables();
  added->set_name(name);
  added->set_value(value);
}

} // namespace


ExternalResourceCoordinator::ExternalResourceCoordinator(Controller* controller)
  : controller_(CHECK_NOTNULL(controller)) {}


ExternalResourceCoordinator::~ExternalResourceCoordinator() = default;


void ExternalResourceCoordinator::initialize(const Registry& registry)
{
  foreach (
      const medios::resource_provider::registry::ResourceProvider& provider,
      registry.resource_provider_registry().resource_providers()) {
    if (provider.has_external_lifecycle()) {
      knownProviders_.put(provider.id(), provider);
    }
  }

  Try<Owned<medios::resource_provider::Registrar>> rpRegistrar =
    medios::resource_provider::Registrar::create(
        controller_->registrar,
        registry.resource_provider_registry());

  CHECK_SOME(rpRegistrar)
    << "Failed to create controller resource provider registrar: "
    << rpRegistrar.error();

  manager_.reset(new ResourceProviderManager(
      std::move(rpRegistrar.get()),
      controller_->info_.id()));

  manager_->messages().get()
    .onAny(defer(
        controller_->self(),
        [this](const Future<ResourceProviderMessage>& msg) {
          handleMessage(msg);
        }));
}


void ExternalResourceCoordinator::finalize()
{
  foreachkey (const OfferID& offerId, utils::copy(offerProviders_)) {
    Offer* offer = controller_->getOffer(offerId);
    if (offer != nullptr) {
      controller_->discardOffer(offer);
    }
  }

  foreachvalue (PendingLaunch& launch, pendingLaunches_) {
    launch.aborted = true;
    rollbackHeldComputeAndReusable(&launch);
  }
  pendingLaunches_.clear();
  opToLaunchId_.clear();

  foreachvalue (PoolState& pool, pools_) {
    foreachvalue (Operation* op, utils::copy(pool.internalOperations)) {
      delete op;
    }
    pool.internalOperations.clear();
    pool.pendingClaims.clear();
  }

  offerGrantIds_.clear();
  grantOffers_.clear();
  coOfferedNodeOffers_.clear();
  lastGatedRoles_.clear();
  lastProjectedInfo_.clear();
  unverifiedClaims_.clear();
  recordedUnverifiedOps_.clear();

  manager_.reset();
}


Future<Response> ExternalResourceCoordinator::api(
    const process::http::Request& request,
    const Option<Principal>& principal)
{
  if (!controller_->elected()) {
    return controller_->http.redirect(request);
  }

  CHECK_SOME(controller_->recovered);

  if (!controller_->recovered->isReady()) {
    return ServiceUnavailable("Controller has not finished recovery");
  }

  return ObjectApprovers::create(
             controller_->authorizer,
             principal,
             {authorization::MODIFY_RESOURCE_PROVIDER_CONFIG})
    .then(defer(
        controller_->self(),
        [this, request, principal](
            const Owned<ObjectApprovers>& approvers) -> Future<Response> {
          if (!approvers->approved<
                  authorization::MODIFY_RESOURCE_PROVIDER_CONFIG>()) {
            return process::http::Forbidden();
          }

          CHECK_NOTNULL(manager_.get());
          return manager_->api(request, principal);
        }));
}


bool ExternalResourceCoordinator::isExternalProvider(
    const ResourceProviderID& providerId) const
{
  return pools_.contains(providerId) || knownProviders_.contains(providerId);
}


bool ExternalResourceCoordinator::isReusablePool(
    const ResourceProviderID& providerId) const
{
  if (pools_.contains(providerId)) {
    const ResourceProviderInfo& info = pools_.at(providerId).info;
    return info.has_external() &&
           info.external().lifecycle() ==
             ResourceProviderInfo::ExternalInfo::REUSABLE;
  }

  if (knownProviders_.contains(providerId)) {
    const auto& reg = knownProviders_.at(providerId);
    return reg.has_external_lifecycle() &&
           reg.external_lifecycle() ==
             ResourceProviderInfo::ExternalInfo::REUSABLE;
  }

  return false;
}


bool ExternalResourceCoordinator::isConsumablePool(
    const ResourceProviderID& providerId) const
{
  if (pools_.contains(providerId)) {
    const ResourceProviderInfo& info = pools_.at(providerId).info;
    return info.has_external() &&
           info.external().lifecycle() ==
             ResourceProviderInfo::ExternalInfo::CONSUMABLE;
  }

  if (knownProviders_.contains(providerId)) {
    const auto& reg = knownProviders_.at(providerId);
    return reg.has_external_lifecycle() &&
           reg.external_lifecycle() ==
             ResourceProviderInfo::ExternalInfo::CONSUMABLE;
  }

  return false;
}


bool ExternalResourceCoordinator::isKnownExternalResourceName(
    const string& resourceName) const
{
  return knownResourceNames_.contains(resourceName);
}


bool ExternalResourceCoordinator::hasConsumableResources(
    const Resources& resources) const
{
  foreach (const Resource& resource, resources) {
    if (resource.has_provider_id() && isConsumablePool(resource.provider_id())) {
      return true;
    }
  }

  return false;
}


Resources ExternalResourceCoordinator::filterNodeResources(
    const Resources& resources) const
{
  return resources.filter([this](const Resource& resource) {
    return !resource.has_provider_id() ||
           !isExternalProvider(resource.provider_id());
  });
}


Resources ExternalResourceCoordinator::filterExternalResources(
    const Resources& resources) const
{
  return resources.filter([this](const Resource& resource) {
    return resource.has_provider_id() &&
           isExternalProvider(resource.provider_id());
  });
}


bool ExternalResourceCoordinator::isExternalFilterKey(
    const FrameworkInfo& frameworkInfo,
    const string& key) const
{
  const protobuf::framework::Capabilities caps(frameworkInfo.capabilities());
  if (!caps.externalResources) {
    return false;
  }

  if (key.find('/') != string::npos) {
    return true;
  }

  if (!frameworkInfo.external_resource_names().empty()) {
    foreach (const string& allowed, frameworkInfo.external_resource_names()) {
      if (allowed == key || parseExternalSelector(allowed).resourceName == key) {
        return true;
      }
    }
    return false;
  }

  return knownResourceNames_.contains(key);
}


bool ExternalResourceCoordinator::externalRequirementsSatisfiable(
    const FrameworkInfo& frameworkInfo,
    const string& role,
    const OfferFilters::ResourceQuantities& extReqs,
    const Node* optionalNode) const
{
  vector<pair<ExternalSelector, double>> reqList;
  reqList.reserve(extReqs.quantities().size());
  foreach (const auto& qPair, extReqs.quantities()) {
    if (qPair.second.value() > 0.0) {
      reqList.emplace_back(
          parseExternalSelector(qPair.first),
          qPair.second.value());
    }
  }

  if (reqList.empty()) {
    return true;
  }

  struct CandidatePool
  {
    string name;
    hashmap<string, double> scalars;
  };

  vector<CandidatePool> candidates;
  foreachvalue (const PoolState& pool, pools_) {
    if (!pool.subscribed || pool.resourceVersion.isNone()) {
      continue;
    }
    if (optionalNode != nullptr && !nodeSatisfiesPool(optionalNode, pool)) {
      continue;
    }

    const Resources avail = computeOfferable(pool).allocatableTo(role);
    if (avail.empty()) {
      continue;
    }

    CandidatePool cand;
    cand.name = pool.info.name();
    foreach (const string& resName, avail.names()) {
      const double v =
        avail.get<Value::Scalar>(resName).getOrElse(Value::Scalar()).value();
      if (v > 0.0) {
        cand.scalars[resName] = v;
      }
    }
    if (!cand.scalars.empty()) {
      candidates.push_back(std::move(cand));
    }
  }

  std::function<bool(size_t)> matchFrom = [&](size_t idx) -> bool {
    if (idx >= reqList.size()) {
      return true;
    }

    const ExternalSelector& sel = reqList[idx].first;
    const double needed = reqList[idx].second;

    for (CandidatePool& cand : candidates) {
      if (sel.providerName.isSome() && cand.name != sel.providerName.get()) {
        continue;
      }
      if (!frameworkMatchesExternalResource(
              frameworkInfo, cand.name, sel.resourceName)) {
        continue;
      }
      if (!cand.scalars.contains(sel.resourceName)) {
        continue;
      }
      double& have = cand.scalars.at(sel.resourceName);
      if (have + 1e-9 < needed) {
        continue;
      }

      have -= needed;
      if (matchFrom(idx + 1)) {
        have += needed;
        return true;
      }
      have += needed;
    }

    return false;
  };

  return matchFrom(0);
}


bool ExternalResourceCoordinator::externalSelectorHasOfferable(
    const FrameworkInfo& frameworkInfo,
    const string& role,
    const string& selectorToken,
    const Node* optionalNode) const
{
  const ExternalSelector sel = parseExternalSelector(selectorToken);
  foreachvalue (const PoolState& pool, pools_) {
    if (!pool.subscribed || pool.resourceVersion.isNone()) {
      continue;
    }
    if (optionalNode != nullptr && !nodeSatisfiesPool(optionalNode, pool)) {
      continue;
    }
    if (sel.providerName.isSome() &&
        pool.info.name() != sel.providerName.get()) {
      continue;
    }
    if (!frameworkMatchesExternalResource(
            frameworkInfo, pool.info.name(), sel.resourceName)) {
      continue;
    }
    const double avail =
      computeOfferable(pool)
        .allocatableTo(role)
        .get<Value::Scalar>(sel.resourceName)
        .getOrElse(Value::Scalar())
        .value();
    if (avail > 0.0) {
      return true;
    }
  }
  return false;
}


bool ExternalResourceCoordinator::hasStaticPoolMatchOnNode(
    const Node* node,
    const string& selectorToken) const
{
  const ExternalSelector sel = parseExternalSelector(selectorToken);
  bool anyMatchingSubscribedPool = false;
  foreachvalue (const PoolState& pool, pools_) {
    if (!pool.subscribed || pool.resourceVersion.isNone()) {
      continue;
    }
    if (sel.providerName.isSome() &&
        pool.info.name() != sel.providerName.get()) {
      continue;
    }
    if (!pool.providerResources.names().contains(sel.resourceName)) {
      continue;
    }
    anyMatchingSubscribedPool = true;
    if (nodeSatisfiesPool(node, pool)) {
      return true;
    }
  }
  return !anyMatchingSubscribedPool;
}


FrameworkInfo ExternalResourceCoordinator::projectNodeOfferFilters(
    const FrameworkInfo& frameworkInfo) const
{
  const protobuf::framework::Capabilities caps(frameworkInfo.capabilities());
  if (!caps.externalResources || frameworkInfo.offer_filters().empty()) {
    return frameworkInfo;
  }

  FrameworkInfo projected = frameworkInfo;
  projected.clear_offer_filters();

  foreach (const auto& entry, frameworkInfo.offer_filters()) {
    const string& role = entry.first;
    const OfferFilters& origFilters = entry.second;

    if (!origFilters.has_min_allocatable_resources() ||
        origFilters.min_allocatable_resources().quantities().empty()) {
      (*projected.mutable_offer_filters())[role] = origFilters;
      continue;
    }

    OfferFilters roleOut;
    OfferFilters fallbackRoleOut;
    size_t survivingCount = 0;
    bool anySurvivingPurelyExternal = false;

    foreach (
        const OfferFilters::ResourceQuantities& rq,
        origFilters.min_allocatable_resources().quantities()) {
      OfferFilters::ResourceQuantities nodePart;
      OfferFilters::ResourceQuantities extPart;
      foreach (const auto& qPair, rq.quantities()) {
        if (isExternalFilterKey(frameworkInfo, qPair.first)) {
          (*extPart.mutable_quantities())[qPair.first] = qPair.second;
        } else {
          (*nodePart.mutable_quantities())[qPair.first] = qPair.second;
        }
      }

      if (!nodePart.quantities().empty()) {
        *fallbackRoleOut.mutable_min_allocatable_resources()->add_quantities() =
          nodePart;
      }

      if (!extPart.quantities().empty() &&
          !externalRequirementsSatisfiable(
              frameworkInfo, role, extPart, nullptr)) {
        continue;
      }

      ++survivingCount;
      if (nodePart.quantities().empty()) {
        anySurvivingPurelyExternal = true;
      } else {
        *roleOut.mutable_min_allocatable_resources()->add_quantities() =
          std::move(nodePart);
      }
    }

    if (survivingCount > 0) {
      if (!anySurvivingPurelyExternal &&
          !roleOut.min_allocatable_resources().quantities().empty()) {
        (*projected.mutable_offer_filters())[role] = std::move(roleOut);
      }
    } else if (!fallbackRoleOut.min_allocatable_resources()
                  .quantities()
                  .empty()) {
      (*projected.mutable_offer_filters())[role] = std::move(fallbackRoleOut);
    }
  }

  return projected;
}


FrameworkInfo ExternalResourceCoordinator::projectAndRecordNodeOfferFilters(
    const FrameworkInfo& frameworkInfo)
{
  FrameworkInfo projected = projectNodeOfferFilters(frameworkInfo);
  if (frameworkInfo.has_id()) {
    lastProjectedInfo_[frameworkInfo.id()] = projected;
  }
  return projected;
}


Resources ExternalResourceCoordinator::computeOfferable(
    const PoolState& pool) const
{
  if (!pool.subscribed || pool.resourceVersion.isNone()) {
    return Resources();
  }

  Resources unavailable = pool.offeredResources;
  if (pool.info.external().lifecycle() ==
        ResourceProviderInfo::ExternalInfo::REUSABLE) {
    unavailable += pool.usedResources;
  } else {
    foreachvalue (const PendingClaim& claim, pool.pendingClaims) {
      if (!claim.reflectedInUpdateState) {
        Resources unalloc = claim.resources;
        unalloc.unallocate();
        unavailable += unalloc;
      }
    }
  }

  return pool.providerResources - unavailable;
}


bool ExternalResourceCoordinator::nodeSatisfiesPool(
    const Node* node,
    const PoolState& pool) const
{
  CHECK_NOTNULL(node);

  if (!pool.info.has_external() ||
      pool.info.external().required_node_attributes().empty()) {
    return true;
  }

  const Attributes actual(node->info.attributes());
  foreach (
      const Attribute& requiredAttr,
      pool.info.external().required_node_attributes()) {
    if (!actual.contains(requiredAttr)) {
      return false;
    }
  }

  return true;
}


bool ExternalResourceCoordinator::roleExternallySatisfiable(
    const Framework& framework,
    const string& role) const
{
  if (!framework.capabilities.externalResources ||
      framework.http().isNone()) {
    return true;
  }

  if (framework.info.offer_filters().count(role) > 0) {
    const OfferFilters& filters = framework.info.offer_filters().at(role);
    if (filters.has_min_allocatable_resources() &&
        !filters.min_allocatable_resources().quantities().empty()) {
      foreach (
          const OfferFilters::ResourceQuantities& rq,
          filters.min_allocatable_resources().quantities()) {
        OfferFilters::ResourceQuantities extOnlyProto;
        foreach (const auto& qPair, rq.quantities()) {
          if (isExternalFilterKey(framework.info, qPair.first)) {
            (*extOnlyProto.mutable_quantities())[qPair.first] = qPair.second;
          }
        }

        if (extOnlyProto.quantities().empty()) {
          // Pure-compute disjunct exists: role can always accept pure compute.
          return true;
        }

        if (externalRequirementsSatisfiable(
                framework.info, role, extOnlyProto, nullptr)) {
          return true;
        }
      }

      return false;
    }
  }

  if (!framework.info.external_resource_names().empty()) {
    foreach (const string& reqName, framework.info.external_resource_names()) {
      if (!externalSelectorHasOfferable(
              framework.info, role, reqName, nullptr)) {
        return false;
      }
    }
    return true;
  }

  if (pools_.empty() && knownProviders_.empty()) {
    return true;
  }

  foreachvalue (const PoolState& pool, pools_) {
    if (!pool.subscribed || pool.resourceVersion.isNone()) {
      continue;
    }
    if (!computeOfferable(pool).allocatableTo(role).empty()) {
      return true;
    }
  }

  return false;
}


void ExternalResourceCoordinator::syncFrameworkRoleGating(
    Framework* framework,
    bool triggerWakeup)
{
  CHECK_NOTNULL(framework);

  if (!framework->capabilities.externalResources ||
      framework->http().isNone()) {
    if (lastGatedRoles_.contains(framework->id()) &&
        !lastGatedRoles_.at(framework->id()).empty()) {
      lastGatedRoles_[framework->id()] = {};
      controller_->allocator->setExternalRoleGated(framework->id(), {});
    }
    return;
  }

  const FrameworkInfo projected = projectNodeOfferFilters(framework->info);
  const bool projectedChanged =
    !lastProjectedInfo_.contains(framework->id()) ||
    !typeutils::equivalent(lastProjectedInfo_.at(framework->id()), projected);

  if (projectedChanged) {
    lastProjectedInfo_[framework->id()] = projected;
    Try<allocator::OfferConstraintsFilter> filter =
      allocator::OfferConstraintsFilter::create(
          controller_->offerConstraintsFilterOptions,
          scheduler::OfferConstraints(framework->offerConstraints()));
    if (filter.isSome()) {
      controller_->allocator->updateFramework(
          framework->id(),
          projected,
          allocator::FrameworkOptions{
              framework->suppressedRoles,
              std::move(*filter)});
    }
  }

  set<string> gated;
  foreach (const string& role, framework->roles) {
    if (!roleExternallySatisfiable(*framework, role)) {
      gated.insert(role);
    }
  }

  const bool gatingChanged = !lastGatedRoles_.contains(framework->id()) ||
                             lastGatedRoles_.at(framework->id()) != gated;
  lastGatedRoles_[framework->id()] = gated;

  bool hasActiveUngatedRole = false;
  foreach (const string& role, framework->roles) {
    if (gated.count(role) == 0 && framework->suppressedRoles.count(role) == 0) {
      hasActiveUngatedRole = true;
      break;
    }
  }

  if (gatingChanged || ((projectedChanged || triggerWakeup) && hasActiveUngatedRole)) {
    controller_->allocator->setExternalRoleGated(framework->id(), gated);
  }
}


void ExternalResourceCoordinator::syncAllFrameworksRoleGating(
    bool triggerWakeup)
{
  if (!controller_->elected() ||
      controller_->recovered.isNone() ||
      !controller_->recovered->isReady()) {
    return;
  }

  foreachvalue (Framework* framework, controller_->frameworks.registered) {
    if (framework->connected() && framework->active()) {
      syncFrameworkRoleGating(framework, triggerWakeup);
    }
  }
}


void ExternalResourceCoordinator::clearFrameworkState(
    const FrameworkID& frameworkId)
{
  lastGatedRoles_.erase(frameworkId);
  lastProjectedInfo_.erase(frameworkId);
}


void ExternalResourceCoordinator::coordinateOfferBatch(
    Framework* framework,
    const string& role,
    vector<pair<Node*, Resources>>* nodeGrants,
    vector<Offer*>* outExternalOffers)
{
  CHECK_NOTNULL(framework);
  CHECK_NOTNULL(nodeGrants);
  CHECK_NOTNULL(outExternalOffers);

  if (!framework->capabilities.externalResources ||
      framework->http().isNone() ||
      nodeGrants->empty()) {
    return;
  }

  auto anyCompatibleOfferableOnNode = [&](const Node* node) -> bool {
    foreachvalue (const PoolState& pool, pools_) {
      if (!pool.subscribed ||
          pool.resourceVersion.isNone() ||
          !nodeSatisfiesPool(node, pool)) {
        continue;
      }
      if (!computeOfferable(pool)
             .allocatableTo(role)
             .filter([framework, &pool](const Resource& r) {
               return frameworkMatchesExternalResource(
                   framework->info, pool.info.name(), r.name());
             })
             .empty()) {
        return true;
      }
    }
    return false;
  };

  const bool hasMinFilter =
    framework->info.offer_filters().count(role) > 0 &&
    framework->info.offer_filters().at(role).has_min_allocatable_resources() &&
    !framework->info.offer_filters()
       .at(role)
       .min_allocatable_resources()
       .quantities()
       .empty();

  vector<pair<Node*, Resources>> keptGrants;
  keptGrants.reserve(nodeGrants->size());

  foreach (const auto& grant, *nodeGrants) {
    Node* node = grant.first;
    const Resources& nodeOffered = grant.second;

    bool usable = false;
    bool staticAttributeFailure = false;

    if (hasMinFilter) {
      const auto& quantitiesList =
        framework->info.offer_filters()
          .at(role)
          .min_allocatable_resources()
          .quantities();

      bool anyNodeCompatibleDisjunctHasStaticPoolPath = false;

      foreach (const OfferFilters::ResourceQuantities& rq, quantitiesList) {
        OfferFilters::ResourceQuantities nodePartProto;
        OfferFilters::ResourceQuantities extPartProto;
        bool staticPoolOk = true;
        foreach (const auto& qPair, rq.quantities()) {
          if (isExternalFilterKey(framework->info, qPair.first)) {
            (*extPartProto.mutable_quantities())[qPair.first] = qPair.second;
            if (!hasStaticPoolMatchOnNode(node, qPair.first)) {
              staticPoolOk = false;
            }
          } else {
            (*nodePartProto.mutable_quantities())[qPair.first] = qPair.second;
          }
        }

        const bool nodeOk =
          nodePartProto.quantities().empty() ||
          nodeOffered.contains(ResourceQuantities(nodePartProto.quantities()));
        if (!nodeOk) {
          continue;
        }

        if (staticPoolOk) {
          anyNodeCompatibleDisjunctHasStaticPoolPath = true;
        }

        const bool extOk =
          extPartProto.quantities().empty() ||
          externalRequirementsSatisfiable(
              framework->info, role, extPartProto, node);
        if (extOk) {
          usable = true;
          break;
        }
      }

      if (!usable && !anyNodeCompatibleDisjunctHasStaticPoolPath) {
        staticAttributeFailure = true;
      }
    } else if (!framework->info.external_resource_names().empty()) {
      usable = true;
      foreach (
          const string& reqName, framework->info.external_resource_names()) {
        if (!externalSelectorHasOfferable(
                framework->info, role, reqName, node)) {
          usable = false;
          if (!hasStaticPoolMatchOnNode(node, reqName)) {
            staticAttributeFailure = true;
          }
        }
      }
    } else if (!pools_.empty() || !knownProviders_.empty()) {
      usable = anyCompatibleOfferableOnNode(node);
      if (!usable && !pools_.empty()) {
        bool anyPoolCompatible = false;
        foreachvalue (const PoolState& pool, pools_) {
          if (pool.subscribed && nodeSatisfiesPool(node, pool)) {
            anyPoolCompatible = true;
            break;
          }
        }
        staticAttributeFailure = !anyPoolCompatible;
      }
    } else {
      usable = true;
    }

    if (usable) {
      keptGrants.push_back(grant);
    } else {
      const Option<Filters> recoveryFilter =
        staticAttributeFailure ? Option<Filters>(Filters()) : None();
      controller_->allocator->recoverResources(
          framework->id(),
          node->id,
          nodeOffered,
          recoveryFilter,
          false);
    }
  }

  *nodeGrants = std::move(keptGrants);

  if (nodeGrants->empty()) {
    syncFrameworkRoleGating(framework, false);
    return;
  }

  vector<ResourceProviderID> sortedProviderIds;
  sortedProviderIds.reserve(pools_.size());
  foreachkey (const ResourceProviderID& id, pools_) {
    sortedProviderIds.push_back(id);
  }
  std::sort(
      sortedProviderIds.begin(),
      sortedProviderIds.end(),
      [](const ResourceProviderID& left, const ResourceProviderID& right) {
        return left.value() < right.value();
      });

  const Duration leaseTimeout = controller_->flags.offer_timeout.isSome()
    ? controller_->flags.offer_timeout.get()
    : DEFAULT_EXTERNAL_OFFER_TIMEOUT;

  foreach (const ResourceProviderID& providerId, sortedProviderIds) {
    PoolState& pool = pools_.at(providerId);
    if (!pool.subscribed || pool.resourceVersion.isNone()) {
      continue;
    }

    bool compatibleWithAnyKeptNode = false;
    foreach (const auto& grant, *nodeGrants) {
      if (nodeSatisfiesPool(grant.first, pool)) {
        compatibleWithAnyKeptNode = true;
        break;
      }
    }
    if (!compatibleWithAnyKeptNode) {
      continue;
    }

    const Resources offerable = computeOfferable(pool);
    const Resources matched = offerable.allocatableTo(role).filter(
        [framework, &pool](const Resource& resource) {
          return frameworkMatchesExternalResource(
              framework->info, pool.info.name(), resource.name());
        });

    if (matched.empty()) {
      continue;
    }

    Resources allocatedSlice = matched;
    allocatedSlice.allocate(role);

    Offer* extOffer = new Offer();
    extOffer->mutable_id()->MergeFrom(controller_->newOfferId());
    extOffer->mutable_framework_id()->MergeFrom(framework->id());
    extOffer->mutable_resources()->MergeFrom(allocatedSlice);
    extOffer->mutable_allocation_info()->set_role(role);

    if (pool.info.has_external() &&
        !pool.info.external().required_node_attributes().empty()) {
      extOffer->mutable_attributes()->CopyFrom(
          pool.info.external().required_node_attributes());
    }
    if (!pool.info.name().empty()) {
      Attribute* nameAttr = extOffer->add_attributes();
      nameAttr->set_name("medios.erp.provider_name");
      nameAttr->set_type(Value::TEXT);
      nameAttr->mutable_text()->set_value(pool.info.name());
    }

    controller_->offers[extOffer->id()] = extOffer;
    offerProviders_.put(extOffer->id(), providerId);
    pool.offers.put(extOffer->id(), extOffer);
    pool.offerEpochs.put(extOffer->id(), pool.accountingEpoch);
    pool.offeredResources += matched;

    framework->addOffer(extOffer);

    controller_->offerTimers[extOffer->id()] = delay(
        leaseTimeout,
        controller_->self(),
        &Controller::offerTimeout,
        extOffer->id());

    outExternalOffers->push_back(extOffer);
  }

  syncAllFrameworksRoleGating(false);
}


void ExternalResourceCoordinator::recordCoOfferedGrant(
    const vector<OfferID>& grantOfferIds)
{
  if (grantOfferIds.size() <= 1u) {
    return;
  }

  const uint64_t grantId = nextGrantId_++;
  grantOffers_.put(grantId, grantOfferIds);

  const Duration leaseTimeout = controller_->flags.offer_timeout.isSome()
    ? controller_->flags.offer_timeout.get()
    : DEFAULT_EXTERNAL_OFFER_TIMEOUT;

  foreach (const OfferID& offerId, grantOfferIds) {
    offerGrantIds_.put(offerId, grantId);
    Offer* offer = controller_->getOffer(offerId);
    if (offer != nullptr && offer->has_node_id()) {
      coOfferedNodeOffers_.insert(offerId);
      if (!controller_->offerTimers.contains(offerId)) {
        controller_->offerTimers[offerId] = delay(
            leaseTimeout,
            controller_->self(),
            &Controller::offerTimeout,
            offerId);
      }
    }
  }
}


bool ExternalResourceCoordinator::isCoOfferedNodeOffer(
    const OfferID& offerId) const
{
  return coOfferedNodeOffers_.contains(offerId);
}


vector<OfferID> ExternalResourceCoordinator::takeCoOfferedSiblings(
    const OfferID& offerId)
{
  vector<OfferID> siblings;
  if (!offerGrantIds_.contains(offerId)) {
    return siblings;
  }

  const uint64_t grantId = offerGrantIds_.at(offerId);
  if (grantOffers_.contains(grantId)) {
    foreach (const OfferID& memberId, grantOffers_.at(grantId)) {
      offerGrantIds_.erase(memberId);
      if (memberId != offerId) {
        siblings.push_back(memberId);
      }
    }
    grantOffers_.erase(grantId);
  } else {
    offerGrantIds_.erase(offerId);
  }

  return siblings;
}


void ExternalResourceCoordinator::recoverOfferResources(const Offer* offer)
{
  CHECK_NOTNULL(offer);

  coOfferedNodeOffers_.erase(offer->id());
  if (offerGrantIds_.contains(offer->id())) {
    const uint64_t grantId = offerGrantIds_.at(offer->id());
    offerGrantIds_.erase(offer->id());
    if (grantOffers_.contains(grantId)) {
      vector<OfferID>& members = grantOffers_.at(grantId);
      members.erase(
          std::remove(members.begin(), members.end(), offer->id()),
          members.end());
      if (members.empty()) {
        grantOffers_.erase(grantId);
      }
    }
  }

  if (!offerProviders_.contains(offer->id())) {
    return;
  }

  const ResourceProviderID providerId = offerProviders_.at(offer->id());
  offerProviders_.erase(offer->id());

  if (pools_.contains(providerId)) {
    PoolState& pool = pools_.at(providerId);
    Resources unallocated = offer->resources();
    unallocated.unallocate();
    pool.offeredResources -= unallocated;
    pool.offers.erase(offer->id());
    pool.offerEpochs.erase(offer->id());
  }
}


void ExternalResourceCoordinator::rescindIncompatibleOffers(
    Framework* framework,
    const FrameworkInfo& newInfo)
{
  CHECK_NOTNULL(framework);
  const protobuf::framework::Capabilities newCaps(newInfo.capabilities());

  vector<OfferID> toRescind;
  foreach (Offer* offer, framework->offers) {
    if (offer->has_node_id()) {
      continue;
    }

    if (!newCaps.externalResources) {
      toRescind.push_back(offer->id());
      continue;
    }

    const string poolName =
      (offerProviders_.contains(offer->id()) &&
       pools_.contains(offerProviders_.at(offer->id())))
        ? pools_.at(offerProviders_.at(offer->id())).info.name()
        : string("");

    foreach (const Resource& resource, offer->resources()) {
      if (!frameworkMatchesExternalResource(
              newInfo, poolName, resource.name())) {
        toRescind.push_back(offer->id());
        break;
      }
    }
  }

  foreach (const OfferID& offerId, toRescind) {
    Offer* offer = controller_->getOffer(offerId);
    if (offer != nullptr) {
      controller_->rescindOffer(offer);
    }
  }
}


Option<Error> ExternalResourceCoordinator::validateOffer(
    const Offer* offer) const
{
  CHECK_NOTNULL(offer);

  if (!offerProviders_.contains(offer->id())) {
    return Error(
        "External offer " + stringify(offer->id()) + " is no longer valid");
  }

  const ResourceProviderID& providerId = offerProviders_.at(offer->id());
  if (!pools_.contains(providerId)) {
    return Error(
        "External resource provider " + stringify(providerId) +
        " is not known");
  }

  const PoolState& pool = pools_.at(providerId);
  if (!pool.subscribed) {
    return Error(
        "External resource provider " + stringify(providerId) +
        " is disconnected");
  }

  if (pool.offerEpochs.contains(offer->id()) &&
      pool.offerEpochs.at(offer->id()) != pool.accountingEpoch) {
    return Error(
        "External offer " + stringify(offer->id()) +
        " belongs to a superseded accounting epoch");
  }

  return None();
}


Option<Error> ExternalResourceCoordinator::validateOfferNodeEligibility(
    const Offer* offer,
    const Node* node) const
{
  CHECK_NOTNULL(offer);
  CHECK_NOTNULL(node);

  if (!offerProviders_.contains(offer->id())) {
    return Error(
        "External offer " + stringify(offer->id()) + " is no longer valid");
  }

  const ResourceProviderID& providerId = offerProviders_.at(offer->id());
  const PoolState& pool = pools_.at(providerId);

  if (!nodeSatisfiesPool(node, pool)) {
    return Error(
        "Node " + stringify(node->id) +
        " does not satisfy required_node_attributes of external pool " +
        stringify(providerId));
  }

  return None();
}


Option<Error> ExternalResourceCoordinator::validateTask(
    const TaskInfo& task) const
{
  if (task.has_executor()) {
    foreach (const Resource& resource, task.executor().resources()) {
      if (resource.has_provider_id() &&
          isExternalProvider(resource.provider_id())) {
        return Error(
            "External provider resources must be declared on TaskInfo rather "
            "than ExecutorInfo");
      }
    }
  }

  foreach (const Resource& resource, task.resources()) {
    if (!resource.has_provider_id() ||
        !isExternalProvider(resource.provider_id())) {
      continue;
    }

    const ResourceProviderID& providerId = resource.provider_id();
    if (!pools_.contains(providerId) || !pools_.at(providerId).subscribed) {
      return Error(
          "External resource provider " + stringify(providerId) +
          " is not subscribed");
    }

    const PoolState& pool = pools_.at(providerId);
    if (pool.info.has_external() &&
        pool.info.external().requires_node_publish()) {
      return Error(
          "External resource provider " + stringify(providerId) +
          " requires node publication which is not supported");
    }
  }

  return None();
}


void ExternalResourceCoordinator::populateNoPrepProviderIds(
    RepeatedPtrField<ResourceProviderID>* out) const
{
  CHECK_NOTNULL(out);

  foreachpair (
      const ResourceProviderID& providerId,
      const PoolState& pool,
      pools_) {
    if (pool.info.has_external() &&
        !pool.info.external().requires_node_publish()) {
      out->Add()->CopyFrom(providerId);
    }
  }

  foreachpair (
      const ResourceProviderID& providerId,
      const medios::resource_provider::registry::ResourceProvider& reg,
      knownProviders_) {
    if (!pools_.contains(providerId) &&
        (!reg.has_requires_node_publish() || !reg.requires_node_publish())) {
      out->Add()->CopyFrom(providerId);
    }
  }
}


void ExternalResourceCoordinator::allocateReusable(const Resources& resources)
{
  foreach (const Resource& resource, resources) {
    if (resource.has_provider_id() &&
        isReusablePool(resource.provider_id()) &&
        pools_.contains(resource.provider_id())) {
      Resource unalloc = resource;
      unalloc.clear_allocation_info();
      pools_.at(resource.provider_id()).usedResources += unalloc;
    }
  }
}


void ExternalResourceCoordinator::recoverReusable(const Resources& resources)
{
  bool anyRecovered = false;
  foreach (const Resource& resource, resources) {
    if (resource.has_provider_id() &&
        isReusablePool(resource.provider_id()) &&
        pools_.contains(resource.provider_id())) {
      Resource unalloc = resource;
      unalloc.clear_allocation_info();
      pools_.at(resource.provider_id()).usedResources -= unalloc;
      anyRecovered = true;
    }
  }

  if (anyRecovered) {
    syncAllFrameworksRoleGating(true);
  }
}


void ExternalResourceCoordinator::reconstructUsedFromNode(const Node* node)
{
  CHECK_NOTNULL(node);

  foreachvalue (const auto& fwTasks, node->tasks) {
    foreachvalue (const Task* task, fwTasks) {
      if (!protobuf::isTerminalState(task->state()) &&
          task->state() != TASK_UNREACHABLE) {
        allocateReusable(task->resources());
      }
    }
  }
}


bool ExternalResourceCoordinator::hasPendingTask(
    const FrameworkID& frameworkId,
    const TaskID& taskId) const
{
  foreachvalue (const PendingLaunch& launch, pendingLaunches_) {
    if (!launch.aborted &&
        launch.frameworkId == frameworkId &&
        launch.task.task_id() == taskId) {
      return true;
    }
  }

  return false;
}


bool ExternalResourceCoordinator::hasPendingLaunchesOnNode(
    const NodeID& nodeId) const
{
  foreachvalue (const PendingLaunch& launch, pendingLaunches_) {
    if (!launch.aborted && launch.nodeId == nodeId) {
      return true;
    }
  }

  return false;
}


void ExternalResourceCoordinator::handleMessage(
    const Future<ResourceProviderMessage>& message)
{
  if (!message.isReady()) {
    if (message.isFailed()) {
      LOG(ERROR) << "External resource provider stream failed: "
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
      knownProviders_.put(providerId, regEntry);

      PoolState& pool = pools_[providerId];
      pool.info = info;
      pool.subscribed = true;
      if (info.external().has_accounting_epoch()) {
        pool.accountingEpoch = info.external().accounting_epoch();
      }

      pool.opsToReconcileOnNextUpdateState.clear();
      foreachpair (
          const UUID& opUuid,
          const PendingClaim& claim,
          pool.pendingClaims) {
        if (!claim.reflectedInUpdateState) {
          pool.opsToReconcileOnNextUpdateState.insert(opUuid);
        }
      }
      foreachpair (
          const UUID& opUuid,
          const Operation* op,
          pool.internalOperations) {
        if (!protobuf::isTerminalState(op->latest_status().state())) {
          pool.opsToReconcileOnNextUpdateState.insert(opUuid);
        }
      }

      if (info.external().lifecycle() ==
            ResourceProviderInfo::ExternalInfo::REUSABLE) {
        pool.usedResources = Resources();
        foreachvalue (const Node* node, controller_->nodes.registered) {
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
                pool.usedResources += taskExt;
              }
            }
          }
        }
        foreachvalue (const PendingLaunch& pending, pendingLaunches_) {
          if (!pending.aborted) {
            Resources heldExt = pending.reusableExternalConsumed.filter(
                [&providerId](const Resource& r) {
                  return r.has_provider_id() && r.provider_id() == providerId;
                });
            heldExt.unallocate();
            pool.usedResources += heldExt;
          }
        }
      }

      LOG(INFO) << "Subscribed external resource pool " << providerId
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

      if (!pools_.contains(providerId)) {
        LOG(WARNING) << "Ignoring UPDATE_STATE for unknown external pool "
                     << providerId;
        break;
      }

      PoolState& pool = pools_.at(providerId);

      const Option<string> previousEpoch = pool.accountingEpoch;
      if (update.accountingEpoch.isSome()) {
        pool.accountingEpoch = update.accountingEpoch;
      }

      // Epoch rollover on this pool rescinds only this pool's offers (`P5`).
      if (previousEpoch != pool.accountingEpoch) {
        foreachvalue (Offer* offer, utils::copy(pool.offers)) {
          controller_->rescindOffer(offer);
        }
      }

      Resources unallocatedTotal = update.totalResources;
      unallocatedTotal.unallocate();

      foreach (const string& name, unallocatedTotal.names()) {
        knownResourceNames_.insert(name);
      }

      pool.providerResources = unallocatedTotal;
      pool.resourceVersion = update.resourceVersion;

      foreachpair (
          const UUID& opUuid,
          const Operation& operation,
          update.operations) {
        pool.opsToReconcileOnNextUpdateState.erase(opUuid);

        if (!operation.has_latest_status() ||
            !protobuf::isTerminalState(operation.latest_status().state())) {
          continue;
        }

        const Option<UUID> statusUuid = operation.latest_status().has_uuid()
          ? Option<UUID>(operation.latest_status().uuid())
          : None();

        if (pool.internalOperations.contains(opUuid)) {
          if (statusUuid.isSome() && manager_.get() != nullptr) {
            AcknowledgeOperationStatusMessage ack;
            ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
            ack.mutable_operation_uuid()->CopyFrom(opUuid);
            ack.mutable_resource_provider_id()->CopyFrom(providerId);
            manager_->acknowledgeOperationStatus(ack);
          }
          delete pool.internalOperations.at(opUuid);
          pool.internalOperations.erase(opUuid);
          continue;
        }

        if (pool.pendingClaims.contains(opUuid)) {
          PendingClaim& claim = pool.pendingClaims.at(opUuid);
          claim.reflectedInUpdateState = true;
          if (statusUuid.isSome()) {
            claim.pendingAckStatusUuid = statusUuid;
          }
        }

        if (opToLaunchId_.contains(opUuid)) {
          onClaimStatus(
              providerId,
              opUuid,
              operation.latest_status(),
              statusUuid);
        } else if (pool.pendingClaims.contains(opUuid)) {
          if (operation.latest_status().state() != OPERATION_FINISHED) {
            if (statusUuid.isSome() && manager_.get() != nullptr) {
              AcknowledgeOperationStatusMessage ack;
              ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
              ack.mutable_operation_uuid()->CopyFrom(opUuid);
              ack.mutable_resource_provider_id()->CopyFrom(providerId);
              manager_->acknowledgeOperationStatus(ack);
            }
            pool.pendingClaims.erase(opUuid);
          } else {
            maybeAcknowledgeClaim(providerId, opUuid);
          }
        } else {
          // Replayed terminal operation from a prior controller leader (`P6`):
          // retain the reservation at the provider, record diagnostic context
          // in bounded `unverified_external_claims` (`D5-1`), and acknowledge.
          // An operation in `acknowledgedClaimOps` is this controller's own
          // claim reported again before the provider processed the
          // acknowledgement; it is acknowledged again but not recorded.
          if (operation.info().type() == Offer::Operation::RESERVE_CONSUMABLE &&
              operation.latest_status().state() == OPERATION_FINISHED &&
              !pool.acknowledgedClaimOps.contains(opUuid) &&
              !recordedUnverifiedOps_.contains(opUuid)) {
            recordedUnverifiedOps_.insert(opUuid);

            const auto& resOp = operation.info().reserve_consumable();
            UnverifiedClaimRecord record;
            record.providerId = providerId;
            record.poolName = pool.info.name();
            Try<id::UUID> parsedUuid = id::UUID::fromBytes(opUuid.value());
            record.operationUuid = parsedUuid.isSome()
              ? parsedUuid->toString()
              : stringify(opUuid);
            if (operation.has_framework_id()) {
              record.frameworkId = operation.framework_id();
            }
            record.claimId = resOp.claim_id();
            if (resOp.has_accounting_epoch()) {
              record.accountingEpoch = resOp.accounting_epoch();
            }
            record.resources = Resources(resOp.resources());

            if (unverifiedClaims_.size() >= MAX_UNVERIFIED_EXTERNAL_CLAIMS) {
              unverifiedClaims_.pop_front();
            }
            unverifiedClaims_.push_back(std::move(record));

            LOG(WARNING)
              << "Retained unverified prior-leader external consumable claim '"
              << resOp.claim_id() << "' on pool " << providerId << " ("
              << pool.info.name() << "); exposed under controller /state "
              << "unverified_external_claims";
          }

          if (statusUuid.isSome() && manager_.get() != nullptr) {
            AcknowledgeOperationStatusMessage ack;
            ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
            ack.mutable_operation_uuid()->CopyFrom(opUuid);
            ack.mutable_resource_provider_id()->CopyFrom(providerId);
            manager_->acknowledgeOperationStatus(ack);
          }
        }
      }

      foreach (const UUID& ackedUuid, utils::copy(pool.acknowledgedClaimOps)) {
        if (!update.operations.contains(ackedUuid)) {
          pool.acknowledgedClaimOps.erase(ackedUuid);
        }
      }

      if (!pool.opsToReconcileOnNextUpdateState.empty() &&
          manager_.get() != nullptr) {
        ReconcileOperationsMessage reconcileMsg;
        foreach (
            const UUID& missingUuid,
            pool.opsToReconcileOnNextUpdateState) {
          ReconcileOperationsMessage::Operation* op =
            reconcileMsg.add_operations();
          op->mutable_operation_uuid()->CopyFrom(missingUuid);
          op->mutable_resource_provider_id()->CopyFrom(providerId);
        }
        pool.opsToReconcileOnNextUpdateState.clear();
        manager_->reconcileOperations(reconcileMsg);
      }

      Resources committedOrPending = pool.usedResources;
      foreachvalue (const PendingClaim& claim, pool.pendingClaims) {
        if (!claim.reflectedInUpdateState) {
          Resources unalloc = claim.resources;
          unalloc.unallocate();
          committedOrPending += unalloc;
        }
      }

      if (!pool.providerResources.contains(
              committedOrPending + pool.offeredResources)) {
        foreachvalue (Offer* offer, utils::copy(pool.offers)) {
          controller_->rescindOffer(offer);
        }
      }

      syncAllFrameworksRoleGating(true);
      break;
    }

    case ResourceProviderMessage::Type::UPDATE_OPERATION_STATUS: {
      CHECK_SOME(message->updateOperationStatus);
      const UpdateOperationStatusMessage& update =
        message->updateOperationStatus->update;

      if (!update.has_operation_uuid() ||
          !update.status().has_resource_provider_id()) {
        break;
      }

      const UUID& opUuid = update.operation_uuid();
      const ResourceProviderID& providerId =
        update.status().resource_provider_id();
      const Option<UUID> statusUuid = update.status().has_uuid()
        ? Option<UUID>(update.status().uuid())
        : None();

      if (!pools_.contains(providerId)) {
        break;
      }

      PoolState& pool = pools_.at(providerId);
      pool.opsToReconcileOnNextUpdateState.erase(opUuid);

      if (pool.internalOperations.contains(opUuid)) {
        if (statusUuid.isSome() && manager_.get() != nullptr) {
          AcknowledgeOperationStatusMessage ack;
          ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
          ack.mutable_operation_uuid()->CopyFrom(opUuid);
          ack.mutable_resource_provider_id()->CopyFrom(providerId);
          manager_->acknowledgeOperationStatus(ack);
        }
        if (protobuf::isTerminalState(update.status().state())) {
          delete pool.internalOperations.at(opUuid);
          pool.internalOperations.erase(opUuid);
        }
        break;
      }

      if (pool.pendingClaims.contains(opUuid) ||
          opToLaunchId_.contains(opUuid)) {
        if (pool.pendingClaims.contains(opUuid) && statusUuid.isSome()) {
          pool.pendingClaims.at(opUuid).pendingAckStatusUuid = statusUuid;
        }

        if (opToLaunchId_.contains(opUuid)) {
          onClaimStatus(providerId, opUuid, update.status(), statusUuid);
        } else if (protobuf::isTerminalState(update.status().state())) {
          if (update.status().state() != OPERATION_FINISHED) {
            if (statusUuid.isSome() && manager_.get() != nullptr) {
              AcknowledgeOperationStatusMessage ack;
              ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
              ack.mutable_operation_uuid()->CopyFrom(opUuid);
              ack.mutable_resource_provider_id()->CopyFrom(providerId);
              manager_->acknowledgeOperationStatus(ack);
            }
            pool.pendingClaims.erase(opUuid);
            syncAllFrameworksRoleGating(true);
          } else {
            maybeAcknowledgeClaim(providerId, opUuid);
          }
        }
        break;
      }

      if (statusUuid.isSome() && manager_.get() != nullptr) {
        AcknowledgeOperationStatusMessage ack;
        ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
        ack.mutable_operation_uuid()->CopyFrom(opUuid);
        ack.mutable_resource_provider_id()->CopyFrom(providerId);
        manager_->acknowledgeOperationStatus(ack);
      }
      break;
    }

    case ResourceProviderMessage::Type::DISCONNECT: {
      CHECK_SOME(message->disconnect);
      const ResourceProviderID& providerId =
        message->disconnect->resourceProviderId;

      if (pools_.contains(providerId)) {
        PoolState& pool = pools_.at(providerId);
        pool.subscribed = false;

        foreachvalue (Offer* offer, utils::copy(pool.offers)) {
          controller_->rescindOffer(offer);
        }
        syncAllFrameworksRoleGating(true);
      }
      break;
    }

    case ResourceProviderMessage::Type::REMOVE: {
      CHECK_SOME(message->remove);
      const ResourceProviderID& providerId =
        message->remove->resourceProviderId;

      if (pools_.contains(providerId)) {
        PoolState& pool = pools_.at(providerId);
        foreachvalue (Offer* offer, utils::copy(pool.offers)) {
          controller_->rescindOffer(offer);
        }
        pools_.erase(providerId);
      }
      knownProviders_.erase(providerId);
      syncAllFrameworksRoleGating(true);
      break;
    }
  }

  if (manager_.get() != nullptr) {
    manager_->messages().get()
      .onAny(defer(
          controller_->self(),
          [this](const Future<ResourceProviderMessage>& msg) {
            handleMessage(msg);
          }));
  }
}


namespace {

string pendingExecutorKey(
    const FrameworkID& frameworkId,
    const NodeID& nodeId,
    const ExecutorID& executorId)
{
  const string& fw = frameworkId.value();
  const string& nd = nodeId.value();
  const string& ex = executorId.value();
  return stringify(fw.size()) + ":" + fw + ":" +
         stringify(nd.size()) + ":" + nd + ":" + ex;
}

} // namespace {


bool ExternalResourceCoordinator::hasPendingExecutor(
    const FrameworkID& frameworkId,
    const NodeID& nodeId,
    const ExecutorID& executorId) const
{
  return pendingExecutors_.contains(
      pendingExecutorKey(frameworkId, nodeId, executorId));
}


void ExternalResourceCoordinator::onExecutorDispatched(
    const FrameworkID& frameworkId,
    const NodeID& nodeId,
    const ExecutorID& executorId)
{
  const string key = pendingExecutorKey(frameworkId, nodeId, executorId);
  if (!pendingExecutors_.contains(key)) {
    return;
  }

  PendingExecutorHold hold = std::move(pendingExecutors_.at(key));
  pendingExecutors_.erase(key);

  if (controller_->nodes.registered.contains(nodeId) &&
      !hold.heldNodeResources.empty()) {
    controller_->allocator->recoverResources(
        frameworkId,
        nodeId,
        hold.heldNodeResources,
        None(),
        true);
  }
}


void ExternalResourceCoordinator::startPendingLaunch(
    Framework* framework,
    Node* node,
    const TaskInfo& task,
    bool holdsPendingExecutor,
    const Resources& heldExecutorNodeResources,
    const Resources& nodeConsumed,
    const Resources& reusableExternalConsumed)
{
  CHECK_NOTNULL(framework);
  CHECK_NOTNULL(node);
  CHECK_NOTNULL(manager_.get());

  if (holdsPendingExecutor && task.has_executor()) {
    const string key = pendingExecutorKey(
        framework->id(), node->id, task.executor().executor_id());
    if (pendingExecutors_.contains(key)) {
      pendingExecutors_.at(key).refCount++;
    } else {
      PendingExecutorHold hold;
      hold.frameworkId = framework->id();
      hold.nodeId = node->id;
      hold.executorId = task.executor().executor_id();
      hold.heldNodeResources = heldExecutorNodeResources;
      hold.refCount = 1;
      pendingExecutors_.put(key, std::move(hold));
    }
  }

  hashmap<ResourceProviderID, Resources> slicesByProvider;
  foreach (const Resource& resource, task.resources()) {
    if (resource.has_provider_id() && isConsumablePool(resource.provider_id())) {
      slicesByProvider[resource.provider_id()] += resource;
    }
  }
  CHECK(!slicesByProvider.empty());

  vector<ResourceProviderID> orderedIds;
  orderedIds.reserve(slicesByProvider.size());
  foreachkey (const ResourceProviderID& id, slicesByProvider) {
    orderedIds.push_back(id);
  }
  std::sort(
      orderedIds.begin(),
      orderedIds.end(),
      [this](const ResourceProviderID& left, const ResourceProviderID& right) {
        const string leftName =
          pools_.contains(left) ? pools_.at(left).info.name() : string("");
        const string rightName =
          pools_.contains(right) ? pools_.at(right).info.name() : string("");
        if (leftName != rightName) {
          return leftName < rightName;
        }
        return left.value() < right.value();
      });

  const uint64_t launchId = nextLaunchId_++;

  // `Framework::id()` returns by value; copy so `fwVal` outlives the temporary.
  const string fwVal = framework->id().value();
  const string& taskVal = task.task_id().value();

  PendingLaunch launch;
  launch.launchId = launchId;
  launch.frameworkId = framework->id();
  launch.nodeId = node->id;
  launch.task = task;
  launch.claimId =
    stringify(fwVal.size()) + ":" + fwVal + ":" +
    stringify(taskVal.size()) + ":" + taskVal + ":" +
    id::UUID::random().toString();
  launch.holdsPendingExecutor = holdsPendingExecutor;
  launch.nodeConsumed = nodeConsumed;
  launch.reusableExternalConsumed = reusableExternalConsumed;

  foreach (const ResourceProviderID& providerId, orderedIds) {
    RequiredPoolSlice slice;
    slice.providerId = providerId;
    slice.resources = slicesByProvider.at(providerId);
    if (pools_.contains(providerId)) {
      slice.targetEpoch = pools_.at(providerId).accountingEpoch;
    }
    launch.consumableSlices.push_back(std::move(slice));
  }

  pendingLaunches_.put(launchId, std::move(launch));
  issueNextConsumableClaim(launchId);
}


void ExternalResourceCoordinator::issueNextConsumableClaim(uint64_t launchId)
{
  if (!pendingLaunches_.contains(launchId)) {
    return;
  }

  PendingLaunch& launch = pendingLaunches_.at(launchId);
  CHECK_LT(launch.nextSliceIndex, launch.consumableSlices.size());

  RequiredPoolSlice& slice = launch.consumableSlices[launch.nextSliceIndex];
  const ResourceProviderID& providerId = slice.providerId;

  if (launch.aborted ||
      !pools_.contains(providerId) ||
      !pools_.at(providerId).subscribed ||
      pools_.at(providerId).resourceVersion.isNone()) {
    for (size_t i = 0; i < launch.nextSliceIndex; ++i) {
      const RequiredPoolSlice& prev = launch.consumableSlices[i];
      if (prev.committed) {
        if (prev.operationUuid.isSome() &&
            pools_.contains(prev.providerId) &&
            pools_.at(prev.providerId)
              .pendingClaims.contains(prev.operationUuid.get())) {
          pools_.at(prev.providerId)
            .pendingClaims.at(prev.operationUuid.get())
            .launchResolved = true;
          maybeAcknowledgeClaim(prev.providerId, prev.operationUuid.get());
        }
        sendReleaseConsumable(
            prev.providerId,
            launch.frameworkId,
            prev.resources,
            launch.claimId,
            prev.committedEpoch);
      }
    }

    const bool wasAborted = launch.aborted;
    rollbackHeldComputeAndReusable(&launch);

    Framework* framework = controller_->getFramework(launch.frameworkId);
    if (!wasAborted && framework != nullptr) {
      const TaskState failState =
        framework->capabilities.partitionAware ? TASK_DROPPED : TASK_LOST;
      const StatusUpdate& update = protobuf::createStatusUpdate(
          framework->id(),
          launch.nodeId,
          launch.task.task_id(),
          failState,
          TaskStatus::SOURCE_CONTROLLER,
          None(),
          "External consumable pool disconnected before reservation",
          TaskStatus::REASON_RESOURCES_UNKNOWN);

      if (framework->capabilities.partitionAware) {
        controller_->metrics->tasks_dropped++;
      } else {
        controller_->metrics->tasks_lost++;
      }
      controller_->metrics->incrementTasksStates(
          failState,
          TaskStatus::SOURCE_CONTROLLER,
          TaskStatus::REASON_RESOURCES_UNKNOWN);

      controller_->forward(update, UPID(), framework);
    }

    pendingLaunches_.erase(launchId);
    syncAllFrameworksRoleGating(true);
    return;
  }

  PoolState& pool = pools_.at(providerId);
  const UUID opUuid = protobuf::createUUID();

  Offer::Operation reserveOp;
  reserveOp.set_type(Offer::Operation::RESERVE_CONSUMABLE);
  Offer::Operation::ReserveConsumable* reserve =
    reserveOp.mutable_reserve_consumable();
  foreach (const Resource& r, slice.resources) {
    reserve->add_resources()->CopyFrom(r);
  }
  reserve->set_claim_id(launch.claimId);
  if (slice.targetEpoch.isSome()) {
    reserve->set_accounting_epoch(slice.targetEpoch.get());
  }

  slice.operationUuid = opUuid;
  slice.committedEpoch = slice.targetEpoch;
  opToLaunchId_.put(opUuid, launchId);

  PendingClaim claim;
  claim.operationUuid = opUuid;
  claim.launchId = launchId;
  claim.providerId = providerId;
  claim.frameworkId = launch.frameworkId;
  claim.claimId = launch.claimId;
  claim.accountingEpoch = slice.targetEpoch;
  claim.resources = slice.resources;
  pool.pendingClaims.put(opUuid, std::move(claim));

  syncAllFrameworksRoleGating(false);

  ApplyOperationMessage applyMsg;
  applyMsg.mutable_framework_id()->CopyFrom(launch.frameworkId);
  applyMsg.mutable_operation_info()->CopyFrom(reserveOp);
  applyMsg.mutable_operation_uuid()->CopyFrom(opUuid);
  applyMsg.mutable_resource_version_uuid()
    ->mutable_resource_provider_id()
    ->CopyFrom(providerId);
  applyMsg.mutable_resource_version_uuid()->mutable_uuid()->CopyFrom(
      pool.resourceVersion.get());

  manager_->applyOperation(applyMsg);
}


void ExternalResourceCoordinator::onClaimStatus(
    const ResourceProviderID& providerId,
    const UUID& operationUuid,
    const OperationStatus& status,
    const Option<UUID>& statusUuid)
{
  const bool resolved =
    protobuf::isTerminalState(status.state()) ||
    status.state() == OPERATION_UNKNOWN;

  if (!resolved || !opToLaunchId_.contains(operationUuid)) {
    return;
  }

  const uint64_t launchId = opToLaunchId_.at(operationUuid);
  opToLaunchId_.erase(operationUuid);

  if (!pendingLaunches_.contains(launchId)) {
    return;
  }

  PendingLaunch& launch = pendingLaunches_.at(launchId);
  CHECK_LT(launch.nextSliceIndex, launch.consumableSlices.size());

  RequiredPoolSlice& currentSlice =
    launch.consumableSlices[launch.nextSliceIndex];
  CHECK_EQ(providerId, currentSlice.providerId);

  if (status.state() != OPERATION_FINISHED) {
    if (pools_.contains(providerId) &&
        pools_.at(providerId).pendingClaims.contains(operationUuid)) {
      if (statusUuid.isSome() && manager_.get() != nullptr) {
        AcknowledgeOperationStatusMessage ack;
        ack.mutable_status_uuid()->CopyFrom(statusUuid.get());
        ack.mutable_operation_uuid()->CopyFrom(operationUuid);
        ack.mutable_resource_provider_id()->CopyFrom(providerId);
        manager_->acknowledgeOperationStatus(ack);
      }
      pools_.at(providerId).pendingClaims.erase(operationUuid);
    }

    for (size_t i = 0; i < launch.nextSliceIndex; ++i) {
      const RequiredPoolSlice& prev = launch.consumableSlices[i];
      if (prev.committed) {
        if (prev.operationUuid.isSome() &&
            pools_.contains(prev.providerId) &&
            pools_.at(prev.providerId)
              .pendingClaims.contains(prev.operationUuid.get())) {
          pools_.at(prev.providerId)
            .pendingClaims.at(prev.operationUuid.get())
            .launchResolved = true;
          maybeAcknowledgeClaim(prev.providerId, prev.operationUuid.get());
        }
        sendReleaseConsumable(
            prev.providerId,
            launch.frameworkId,
            prev.resources,
            launch.claimId,
            prev.committedEpoch);
      }
    }

    const bool wasAborted = launch.aborted;
    rollbackHeldComputeAndReusable(&launch);

    Framework* framework = controller_->getFramework(launch.frameworkId);
    if (!wasAborted && framework != nullptr) {
      const TaskState failState =
        framework->capabilities.partitionAware ? TASK_DROPPED : TASK_LOST;
      const string reasonMsg = status.has_message()
        ? status.message()
        : "External consumable reservation rejected";

      const StatusUpdate& update = protobuf::createStatusUpdate(
          framework->id(),
          launch.nodeId,
          launch.task.task_id(),
          failState,
          TaskStatus::SOURCE_CONTROLLER,
          None(),
          reasonMsg,
          TaskStatus::REASON_RESOURCES_UNKNOWN);

      if (framework->capabilities.partitionAware) {
        controller_->metrics->tasks_dropped++;
      } else {
        controller_->metrics->tasks_lost++;
      }
      controller_->metrics->incrementTasksStates(
          failState,
          TaskStatus::SOURCE_CONTROLLER,
          TaskStatus::REASON_RESOURCES_UNKNOWN);

      controller_->forward(update, UPID(), framework);
    }

    pendingLaunches_.erase(launchId);
    syncAllFrameworksRoleGating(true);
    return;
  }

  currentSlice.committed = true;
  ++launch.nextSliceIndex;

  Framework* framework = controller_->getFramework(launch.frameworkId);
  Node* node = controller_->nodes.registered.get(launch.nodeId);
  const bool nodeUsable =
    node != nullptr &&
    node->connected &&
    !controller_->nodes.draining.contains(node->id);
  const bool frameworkUsable =
    framework != nullptr && framework->active();

  if (launch.aborted || !nodeUsable || !frameworkUsable) {
    if (!launch.aborted) {
      rollbackHeldComputeAndReusable(&launch);

      if (framework != nullptr) {
        const TaskState dropState =
          framework->capabilities.partitionAware ? TASK_DROPPED : TASK_LOST;
        const TaskStatus::Reason reason = node == nullptr
          ? TaskStatus::REASON_NODE_REMOVED
          : TaskStatus::REASON_NODE_DISCONNECTED;
        const StatusUpdate& update = protobuf::createStatusUpdate(
            framework->id(),
            launch.nodeId,
            launch.task.task_id(),
            dropState,
            TaskStatus::SOURCE_CONTROLLER,
            None(),
            "Target node or framework became unavailable before task dispatch",
            reason);

        if (framework->capabilities.partitionAware) {
          controller_->metrics->tasks_dropped++;
        } else {
          controller_->metrics->tasks_lost++;
        }
        controller_->metrics->incrementTasksStates(
            dropState, TaskStatus::SOURCE_CONTROLLER, reason);

        controller_->forward(update, UPID(), framework);
      }
    }

    for (size_t i = 0; i < launch.nextSliceIndex; ++i) {
      const RequiredPoolSlice& s = launch.consumableSlices[i];
      if (s.committed) {
        if (s.operationUuid.isSome() &&
            pools_.contains(s.providerId) &&
            pools_.at(s.providerId)
              .pendingClaims.contains(s.operationUuid.get())) {
          PendingClaim& c =
            pools_.at(s.providerId).pendingClaims.at(s.operationUuid.get());
          c.launchResolved = true;
          if (s.operationUuid.get() == operationUuid && statusUuid.isSome()) {
            c.pendingAckStatusUuid = statusUuid;
          }
          maybeAcknowledgeClaim(s.providerId, s.operationUuid.get());
        }
        sendReleaseConsumable(
            s.providerId,
            launch.frameworkId,
            s.resources,
            launch.claimId,
            s.committedEpoch);
      }
    }

    pendingLaunches_.erase(launchId);
    syncAllFrameworksRoleGating(true);
    return;
  }

  if (pools_.contains(providerId) &&
      pools_.at(providerId).pendingClaims.contains(operationUuid) &&
      statusUuid.isSome()) {
    pools_.at(providerId)
      .pendingClaims.at(operationUuid)
      .pendingAckStatusUuid = statusUuid;
  }

  if (launch.nextSliceIndex < launch.consumableSlices.size()) {
    issueNextConsumableClaim(launchId);
    return;
  }

  TaskInfo launchTask = launch.task;
  ensureLabel(&launchTask, "medios.erp.claim_id", launch.claimId);
  ensureCommandEnv(&launchTask, "MEDIOS_ERP_CLAIM_ID", launch.claimId);
  if (launch.consumableSlices.size() == 1u &&
      launch.consumableSlices[0].committedEpoch.isSome()) {
    const string& committedEpoch =
      launch.consumableSlices[0].committedEpoch.get();
    ensureLabel(&launchTask, "medios.erp.accounting_epoch", committedEpoch);
    ensureCommandEnv(&launchTask, "MEDIOS_ERP_ACCOUNTING_EPOCH", committedEpoch);
  }

  bool dispatchLaunchExecutor = true;
  if (launch.task.has_executor()) {
    const ExecutorID& executorId = launch.task.executor().executor_id();
    dispatchLaunchExecutor = controller_->isLaunchExecutor(
        executorId, framework, node);
    if (dispatchLaunchExecutor) {
      controller_->addExecutor(launch.task.executor(), framework, node);
      pendingExecutors_.erase(
          pendingExecutorKey(launch.frameworkId, launch.nodeId, executorId));
    }
  }
  launch.holdsPendingExecutor = false;

  controller_->addTask(launchTask, framework, node);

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
  populateNoPrepProviderIds(message.mutable_external_no_prep_provider_ids());

  message.set_pid(framework->pid().getOrElse(UPID()));
  message.mutable_task()->MergeFrom(launchTask);
  message.set_launch_executor(dispatchLaunchExecutor);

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

  controller_->send(node->pid, message);
  launch.dispatched = true;

  foreach (const RequiredPoolSlice& s, launch.consumableSlices) {
    if (s.operationUuid.isSome() &&
        pools_.contains(s.providerId) &&
        pools_.at(s.providerId)
          .pendingClaims.contains(s.operationUuid.get())) {
      pools_.at(s.providerId)
        .pendingClaims.at(s.operationUuid.get())
        .launchResolved = true;
      maybeAcknowledgeClaim(s.providerId, s.operationUuid.get());
    }
  }

  pendingLaunches_.erase(launchId);
}


void ExternalResourceCoordinator::maybeAcknowledgeClaim(
    const ResourceProviderID& providerId,
    const UUID& operationUuid)
{
  if (!pools_.contains(providerId)) {
    return;
  }

  PoolState& pool = pools_.at(providerId);
  if (!pool.pendingClaims.contains(operationUuid)) {
    return;
  }

  const PendingClaim& claim = pool.pendingClaims.at(operationUuid);
  if (!claim.reflectedInUpdateState || !claim.launchResolved) {
    return;
  }

  if (claim.pendingAckStatusUuid.isSome() && manager_.get() != nullptr) {
    AcknowledgeOperationStatusMessage ack;
    ack.mutable_status_uuid()->CopyFrom(claim.pendingAckStatusUuid.get());
    ack.mutable_operation_uuid()->CopyFrom(operationUuid);
    ack.mutable_resource_provider_id()->CopyFrom(providerId);
    manager_->acknowledgeOperationStatus(ack);
  }

  pool.acknowledgedClaimOps.insert(operationUuid);
  pool.pendingClaims.erase(operationUuid);
}


void ExternalResourceCoordinator::sendReleaseConsumable(
    const ResourceProviderID& providerId,
    const FrameworkID& frameworkId,
    const Resources& resources,
    const string& claimId,
    const Option<string>& accountingEpoch)
{
  if (!pools_.contains(providerId) || manager_.get() == nullptr) {
    return;
  }

  PoolState& pool = pools_.at(providerId);
  if (pool.resourceVersion.isNone() || resources.empty()) {
    return;
  }

  Offer::Operation releaseOp;
  releaseOp.set_type(Offer::Operation::RELEASE_CONSUMABLE);
  Offer::Operation::ReleaseConsumable* release =
    releaseOp.mutable_release_consumable();
  foreach (const Resource& r, resources) {
    release->add_resources()->CopyFrom(r);
  }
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
  pool.internalOperations.put(opUuid, opRecord);

  ApplyOperationMessage applyMsg;
  applyMsg.mutable_framework_id()->CopyFrom(frameworkId);
  applyMsg.mutable_operation_info()->CopyFrom(releaseOp);
  applyMsg.mutable_operation_uuid()->CopyFrom(opUuid);
  applyMsg.mutable_resource_version_uuid()
    ->mutable_resource_provider_id()
    ->CopyFrom(providerId);
  applyMsg.mutable_resource_version_uuid()->mutable_uuid()->CopyFrom(
      pool.resourceVersion.get());

  manager_->applyOperation(applyMsg);
}


void ExternalResourceCoordinator::rollbackHeldComputeAndReusable(
    PendingLaunch* launch)
{
  CHECK_NOTNULL(launch);

  if (!launch->reusableExternalConsumed.empty()) {
    recoverReusable(launch->reusableExternalConsumed);
    launch->reusableExternalConsumed = Resources();
  }

  Node* node = controller_->nodes.registered.get(launch->nodeId);
  if (node != nullptr) {
    if (!launch->nodeConsumed.empty()) {
      controller_->allocator->recoverResources(
          launch->frameworkId,
          launch->nodeId,
          launch->nodeConsumed,
          None(),
          true);
      launch->nodeConsumed = Resources();
    }
  }

  if (launch->holdsPendingExecutor && launch->task.has_executor()) {
    launch->holdsPendingExecutor = false;
    releasePendingExecutorHold(
        node,
        launch->frameworkId,
        launch->nodeId,
        launch->task.executor().executor_id());
  }

  if (node != nullptr) {
    controller_->checkAndTransitionDrainingNode(node);
  }
}


void ExternalResourceCoordinator::releasePendingExecutorHold(
    Node* node,
    const FrameworkID& frameworkId,
    const NodeID& nodeId,
    const ExecutorID& executorId)
{
  const string key = pendingExecutorKey(frameworkId, nodeId, executorId);
  if (!pendingExecutors_.contains(key)) {
    return;
  }

  PendingExecutorHold& hold = pendingExecutors_.at(key);
  if (hold.refCount > 1) {
    hold.refCount--;
    return;
  }

  Resources toRecover = std::move(hold.heldNodeResources);
  pendingExecutors_.erase(key);

  if (node != nullptr && !toRecover.empty()) {
    controller_->allocator->recoverResources(
        frameworkId,
        nodeId,
        toRecover,
        None(),
        true);
  }
}


bool ExternalResourceCoordinator::tryKillPendingLaunch(
    Framework* framework,
    const TaskID& taskId,
    const Option<NodeID>& nodeId)
{
  CHECK_NOTNULL(framework);

  foreachvalue (PendingLaunch& launch, pendingLaunches_) {
    if (launch.aborted ||
        launch.frameworkId != framework->id() ||
        launch.task.task_id() != taskId) {
      continue;
    }

    if (nodeId.isSome() && nodeId.get() != launch.nodeId) {
      LOG(WARNING) << "Cannot kill pending task " << taskId << " of node "
                   << nodeId.get() << " of framework " << *framework
                   << " because it belongs to different node "
                   << launch.nodeId;
      return true;
    }

    launch.aborted = true;
    rollbackHeldComputeAndReusable(&launch);

    const StatusUpdate& update = protobuf::createStatusUpdate(
        framework->id(),
        launch.nodeId,
        taskId,
        TASK_KILLED,
        TaskStatus::SOURCE_CONTROLLER,
        None(),
        "Task killed before external consumable reservation completed");

    controller_->metrics->tasks_killed++;
    controller_->forward(update, UPID(), framework);
    return true;
  }

  return false;
}


void ExternalResourceCoordinator::abortPendingLaunchesForNode(
    const NodeID& nodeId,
    TaskStatus::Reason reason,
    const string& message)
{
  foreachvalue (PendingLaunch& launch, pendingLaunches_) {
    if (launch.aborted || launch.nodeId != nodeId) {
      continue;
    }

    launch.aborted = true;
    rollbackHeldComputeAndReusable(&launch);

    Framework* framework = controller_->getFramework(launch.frameworkId);
    if (framework != nullptr) {
      const TaskState dropState =
        framework->capabilities.partitionAware ? TASK_DROPPED : TASK_LOST;
      const StatusUpdate& update = protobuf::createStatusUpdate(
          framework->id(),
          launch.nodeId,
          launch.task.task_id(),
          dropState,
          TaskStatus::SOURCE_CONTROLLER,
          None(),
          message,
          reason);

      if (framework->capabilities.partitionAware) {
        controller_->metrics->tasks_dropped++;
      } else {
        controller_->metrics->tasks_lost++;
      }
      controller_->metrics->incrementTasksStates(
          dropState, TaskStatus::SOURCE_CONTROLLER, reason);

      controller_->forward(update, UPID(), framework);
    }
  }
}


void ExternalResourceCoordinator::abortPendingLaunchesForFramework(
    Framework* framework)
{
  CHECK_NOTNULL(framework);

  foreachvalue (PendingLaunch& launch, pendingLaunches_) {
    if (launch.aborted || launch.frameworkId != framework->id()) {
      continue;
    }

    launch.aborted = true;
    rollbackHeldComputeAndReusable(&launch);
  }
}


bool ExternalResourceCoordinator::tryReconcileOperation(
    const medios::scheduler::Call::ReconcileOperations::Operation& operation,
    OperationStatus* outStatus) const
{
  CHECK_NOTNULL(outStatus);

  if (operation.has_node_id() || !operation.has_resource_provider_id()) {
    return false;
  }

  const ResourceProviderID& providerId = operation.resource_provider_id();
  if (!isExternalProvider(providerId)) {
    return false;
  }

  if (pools_.contains(providerId) && pools_.at(providerId).subscribed) {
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
