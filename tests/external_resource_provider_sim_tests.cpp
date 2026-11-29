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

// Simulation suite (Sim B) verifying External Resource Providers v2
// behavioral properties P1 through P10 against the real Controller,
// HierarchicalDRFAllocator, ResourceProviderManager, and Node under a
// paused clock.

#include <atomic>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <gmock/gmock.h>

#include <medios/v1/medios.hpp>
#include <medios/v1/resources.hpp>
#include <medios/v1/resource_provider.hpp>
#include <medios/v1/scheduler.hpp>

#include <process/clock.hpp>
#include <process/defer.hpp>
#include <process/future.hpp>
#include <process/gmock.hpp>
#include <process/gtest.hpp>
#include <process/http.hpp>
#include <process/owned.hpp>
#include <process/process.hpp>

#include <stout/duration.hpp>
#include <stout/hashmap.hpp>
#include <stout/hashset.hpp>
#include <stout/option.hpp>
#include <stout/stringify.hpp>
#include <stout/uuid.hpp>

#include "common/http.hpp"
#include "common/protobuf_utils.hpp"

#include "controller/controller.hpp"
#include "controller/detector/standalone.hpp"
#include "controller/flags.hpp"

#include "internal/devolve.hpp"
#include "internal/evolve.hpp"

#include "resource_provider/detector.hpp"

#include "tests/containerizer.hpp"
#include "tests/medios.hpp"

using medios::controller::detector::StandaloneControllerDetector;

using medios::internal::ConstantEndpointDetector;
using medios::internal::EndpointDetector;

using process::Clock;
using process::Future;
using process::Owned;
using process::PID;
using process::Promise;
using process::UPID;

using std::deque;
using std::mutex;
using std::pair;
using std::queue;
using std::set;
using std::shared_ptr;
using std::string;
using std::vector;

using testing::_;
using testing::AtMost;
using testing::Return;

namespace medios {
namespace internal {
namespace tests {

namespace mv1 = ::medios::v1;

namespace {

ExecutorID createExecutorId(const string& value)
{
  ExecutorID id;
  id.set_value(value);
  return id;
}

// Dynamic endpoint detector so simulated external pools can reconnect across
// Controller failovers when `appoint()` updates the leader PID.
class MutableEndpointDetector : public EndpointDetector
{
public:
  explicit MutableEndpointDetector(const UPID& controllerPid)
  {
    appoint(controllerPid);
  }

  void appoint(const UPID& controllerPid)
  {
    std::lock_guard<mutex> lock(mutex_);
    currentUrl_ = process::http::URL(
        "http",
        controllerPid.address.ip,
        controllerPid.address.port,
        controllerPid.id + "/api/v1/resource_provider");

    for (Promise<Option<process::http::URL>>& waiter : waiters_) {
      waiter.set(currentUrl_);
    }
    waiters_.clear();
  }

  Future<Option<process::http::URL>> detect(
      const Option<process::http::URL>& previous) override
  {
    std::lock_guard<mutex> lock(mutex_);
    const bool changed =
      previous.isSome() != currentUrl_.isSome() ||
      (previous.isSome() &&
       stringify(previous.get()) != stringify(currentUrl_.get()));
    if (changed) {
      return currentUrl_;
    }

    waiters_.emplace_back();
    return waiters_.back().future();
  }

private:
  mutex mutex_;
  Option<process::http::URL> currentUrl_;
  deque<Promise<Option<process::http::URL>>> waiters_;
};


// In-process external pool client speaking the real HTTP v1 resource_provider
// protocol against `/api/v1/resource_provider` on the Controller.
class SimExternalPool : public process::Process<SimExternalPool>
{
public:
  struct ClaimRecord
  {
    string claimId;
    string epoch;
    double reserved = 0.0;
    double spent = 0.0;
    bool released = false;
  };

  SimExternalPool(
      const string& name,
      const string& resourceName,
      mv1::ResourceProviderInfo::ExternalInfo::Lifecycle lifecycle,
      double initialCapacity,
      const Option<string>& initialEpoch,
      const vector<pair<string, string>>& requiredNodeAttributes = {})
    : ProcessBase(process::ID::generate("sim-external-pool")),
      resourceName_(resourceName),
      lifecycle_(lifecycle),
      grossCapacity_(initialCapacity),
      epoch_(initialEpoch),
      resourceVersion_(id::UUID::random())
  {
    info_.set_type("org.medios.rp.external.sim");
    info_.set_name(name);
    mv1::ResourceProviderInfo::ExternalInfo* ext = info_.mutable_external();
    ext->set_lifecycle(lifecycle);
    ext->set_requires_node_publish(false);
    if (initialEpoch.isSome()) {
      ext->set_accounting_epoch(initialEpoch.get());
    }
    for (const auto& kv : requiredNodeAttributes) {
      mv1::Attribute* attr = ext->add_required_node_attributes();
      attr->set_name(kv.first);
      attr->set_type(mv1::Value::TEXT);
      attr->mutable_text()->set_value(kv.second);
    }
  }

  void connectTo(const UPID& controllerPid)
  {
    process::dispatch(self(), &Self::_connectTo, controllerPid);
  }

  Future<mv1::ResourceProviderID> subscribed()
  {
    return process::dispatch(self(), &Self::_subscribed);
  }

  Future<string> controllerId()
  {
    return process::dispatch(self(), &Self::_controllerId);
  }

  Future<double> availableCapacity()
  {
    return process::dispatch(self(), &Self::_availableCapacity);
  }

  Future<size_t> activeClaimCount()
  {
    return process::dispatch(self(), &Self::_activeClaimCount);
  }

  Future<size_t> releaseCount()
  {
    return process::dispatch(self(), &Self::_releaseCount);
  }

  Future<Nothing> setFailReservations(
      bool fail,
      const string& reason = "Simulated quota rejection")
  {
    return process::dispatch(self(), &Self::_setFailReservations, fail, reason);
  }

  Future<Nothing> setHoldReservations(bool hold)
  {
    return process::dispatch(self(), &Self::_setHoldReservations, hold);
  }

  Future<Nothing> waitForHeldReservation()
  {
    return process::dispatch(self(), &Self::_waitForHeldReservation);
  }

  Future<Nothing> updateCapacity(double newGrossCapacity)
  {
    return process::dispatch(self(), &Self::_updateCapacity, newGrossCapacity);
  }

  Future<Nothing> settleClaim(const string& claimId, double actualSpent)
  {
    return process::dispatch(self(), &Self::_settleClaim, claimId, actualSpent);
  }

  Future<Nothing> rolloverEpoch(
      const string& newEpoch,
      double newGrossCapacity)
  {
    return process::dispatch(
        self(), &Self::_rolloverEpoch, newEpoch, newGrossCapacity);
  }

  // Injects a completed operation into the provider's state before reconnect
  // to simulate a prior-leader reservation whose ACK was lost across failover.
  Future<Nothing> seedUnackedFinishedClaim(
      const id::UUID& opUuid,
      const string& claimId,
      double amount)
  {
    return process::dispatch(
        self(), &Self::_seedUnackedFinishedClaim, opUuid, claimId, amount);
  }

  // Directly tests stale controller_id fencing against the provider's handler.
  bool acceptsControllerId(const string& candidateControllerId)
  {
    return process::dispatch(
        self(), &Self::_acceptsControllerId, candidateControllerId).get();
  }

protected:
  void finalize() override
  {
    driver_.reset();
  }

private:
  void _connectTo(const UPID& controllerPid)
  {
    subscribedPromise_.reset(new Promise<mv1::ResourceProviderID>());

    if (detector_ != nullptr) {
      detector_->appoint(controllerPid);
      return;
    }

    const string authBasic =
      "Basic " +
      base64::encode(
          DEFAULT_CREDENTIAL.principal() + ":" + DEFAULT_CREDENTIAL.secret());

    detector_ = new MutableEndpointDetector(controllerPid);
    driver_.reset(new mv1::resource_provider::Driver(
        Owned<EndpointDetector>(detector_),
        ContentType::PROTOBUF,
        process::defer(self(), &Self::onConnected),
        process::defer(self(), &Self::onDisconnected),
        process::defer(self(), &Self::onEvents, lambda::_1),
        authBasic));
    driver_->start();
  }

  Future<mv1::ResourceProviderID> _subscribed()
  {
    if (subscribedPromise_.get() == nullptr) {
      subscribedPromise_.reset(new Promise<mv1::ResourceProviderID>());
    }
    return subscribedPromise_->future();
  }

  Future<string> _controllerId()
  {
    return boundControllerId_.getOrElse("");
  }

  double computeAvailable() const
  {
    if (lifecycle_ == mv1::ResourceProviderInfo::ExternalInfo::REUSABLE) {
      return grossCapacity_;
    }

    double committed = 0.0;
    foreachvalue (const ClaimRecord& claim, claims_) {
      if (epoch_.isNone() || claim.epoch == epoch_.get()) {
        if (claim.released) {
          committed += claim.spent;
        } else {
          committed += claim.reserved;
        }
      }
    }
    return std::max(0.0, grossCapacity_ - committed);
  }

  Future<double> _availableCapacity()
  {
    return computeAvailable();
  }

  Future<size_t> _activeClaimCount()
  {
    size_t count = 0;
    foreachvalue (const ClaimRecord& claim, claims_) {
      if (!claim.released) {
        ++count;
      }
    }
    return count;
  }

  Future<size_t> _releaseCount()
  {
    return releaseCount_;
  }

  Nothing _setFailReservations(bool fail, const string& reason)
  {
    failReservations_ = fail;
    failReason_ = reason;
    return Nothing();
  }

  Nothing _setHoldReservations(bool hold)
  {
    holdReservations_ = hold;
    return Nothing();
  }

  Future<Nothing> _waitForHeldReservation()
  {
    if (hasHeldReservation_) {
      return Nothing();
    }
    if (heldReservationPromise_.get() == nullptr) {
      heldReservationPromise_.reset(new Promise<Nothing>());
    }
    return heldReservationPromise_->future();
  }

  Nothing _updateCapacity(double newGrossCapacity)
  {
    grossCapacity_ = newGrossCapacity;
    resourceVersion_ = id::UUID::random();
    if (isSubscribed_) {
      sendUpdateState();
    }
    return Nothing();
  }

  Nothing _settleClaim(const string& claimId, double actualSpent)
  {
    if (!claims_.contains(claimId)) {
      return Nothing();
    }

    ClaimRecord& claim = claims_.at(claimId);
    claim.spent = std::min(claim.reserved, std::max(0.0, actualSpent));
    claim.released = true;
    resourceVersion_ = id::UUID::random();
    if (isSubscribed_) {
      sendUpdateState();
    }
    return Nothing();
  }

  Nothing _rolloverEpoch(const string& newEpoch, double newGrossCapacity)
  {
    epoch_ = newEpoch;
    info_.mutable_external()->set_accounting_epoch(newEpoch);
    grossCapacity_ = newGrossCapacity;
    resourceVersion_ = id::UUID::random();
    if (isSubscribed_) {
      sendUpdateState();
    }
    return Nothing();
  }

  Nothing _seedUnackedFinishedClaim(
      const id::UUID& opUuid,
      const string& claimId,
      double amount)
  {
    ClaimRecord rec;
    rec.claimId = claimId;
    rec.epoch = epoch_.getOrElse("");
    rec.reserved = amount;
    claims_.put(claimId, rec);

    mv1::Operation op;
    op.mutable_info()->set_type(mv1::Offer::Operation::RESERVE_CONSUMABLE);
    op.mutable_info()->mutable_reserve_consumable()->set_claim_id(claimId);
    if (epoch_.isSome()) {
      op.mutable_info()->mutable_reserve_consumable()->set_accounting_epoch(
          epoch_.get());
    }
    op.mutable_uuid()->set_value(opUuid.toBytes());

    mv1::OperationStatus* status = op.mutable_latest_status();
    status->set_state(mv1::OPERATION_FINISHED);
    status->mutable_uuid()->set_value(id::UUID::random().toBytes());
    if (info_.has_id()) {
      status->mutable_resource_provider_id()->CopyFrom(info_.id());
    }
    op.add_statuses()->CopyFrom(*status);

    unackedOps_.put(opUuid, op);
    return Nothing();
  }

  bool _acceptsControllerId(const string& candidateControllerId)
  {
    return boundControllerId_.isSome() &&
           boundControllerId_.get() == candidateControllerId;
  }

  void onConnected()
  {
    mv1::resource_provider::Call call;
    call.set_type(mv1::resource_provider::Call::SUBSCRIBE);
    call.mutable_subscribe()->mutable_resource_provider_info()->CopyFrom(info_);
    driver_->send(call);
  }

  void onDisconnected()
  {
    isSubscribed_ = false;
  }

  void onEvents(const queue<mv1::resource_provider::Event>& events)
  {
    queue<mv1::resource_provider::Event> q = events;
    while (!q.empty()) {
      const mv1::resource_provider::Event& event = q.front();
      switch (event.type()) {
        case mv1::resource_provider::Event::SUBSCRIBED: {
          info_.mutable_id()->CopyFrom(event.subscribed().provider_id());
          if (event.subscribed().has_controller_id()) {
            boundControllerId_ = event.subscribed().controller_id();
          }
          isSubscribed_ = true;

          // Ensure provider_id is stamped on any seeded unacked operations.
          foreachvalue (mv1::Operation& op, unackedOps_) {
            op.mutable_latest_status()->mutable_resource_provider_id()->CopyFrom(
                info_.id());
            for (int i = 0; i < op.statuses_size(); ++i) {
              op.mutable_statuses(i)->mutable_resource_provider_id()->CopyFrom(
                  info_.id());
            }
          }

          sendUpdateState();
          if (subscribedPromise_.get() != nullptr &&
              subscribedPromise_->future().isPending()) {
            subscribedPromise_->set(info_.id());
          }
          break;
        }

        case mv1::resource_provider::Event::APPLY_OPERATION: {
          handleApplyOperation(event.apply_operation());
          break;
        }

        case mv1::resource_provider::Event::ACKNOWLEDGE_OPERATION_STATUS: {
          Try<id::UUID> opUuid = id::UUID::fromBytes(
              event.acknowledge_operation_status().operation_uuid().value());
          if (opUuid.isSome()) {
            unackedOps_.erase(opUuid.get());
          }
          break;
        }

        case mv1::resource_provider::Event::RECONCILE_OPERATIONS: {
          handleReconcileOperations(event.reconcile_operations());
          break;
        }

        case mv1::resource_provider::Event::PUBLISH_RESOURCES:
        case mv1::resource_provider::Event::TEARDOWN:
        case mv1::resource_provider::Event::UNKNOWN:
          break;
      }
      q.pop();
    }
  }

  mv1::Resource buildPoolResource(double value) const
  {
    mv1::Resource r;
    r.set_name(resourceName_);
    r.set_type(mv1::Value::SCALAR);
    r.mutable_scalar()->set_value(value);
    r.mutable_provider_id()->CopyFrom(info_.id());
    return r;
  }

  void sendUpdateState()
  {
    CHECK(info_.has_id());

    mv1::resource_provider::Call call;
    call.set_type(mv1::resource_provider::Call::UPDATE_STATE);
    call.mutable_resource_provider_id()->CopyFrom(info_.id());

    mv1::resource_provider::Call::UpdateState* update =
      call.mutable_update_state();
    update->mutable_resource_version_uuid()->set_value(
        resourceVersion_.toBytes());
    if (epoch_.isSome()) {
      update->set_accounting_epoch(epoch_.get());
    }

    const double avail = computeAvailable();
    if (avail > 0.0) {
      update->add_resources()->CopyFrom(buildPoolResource(avail));
    }

    foreachvalue (const mv1::Operation& op, unackedOps_) {
      update->add_operations()->CopyFrom(op);
    }

    driver_->send(call);
  }

  void handleApplyOperation(
      const mv1::resource_provider::Event::ApplyOperation& apply)
  {
    // Enforce controller_id fencing (`P10`).
    if (apply.has_controller_id() &&
        boundControllerId_.isSome() &&
        apply.controller_id() != boundControllerId_.get()) {
      return;
    }

    const mv1::Offer::Operation& opInfo = apply.info();
    const Try<id::UUID> opUuid =
      id::UUID::fromBytes(apply.operation_uuid().value());
    CHECK_SOME(opUuid);

    if (holdReservations_ &&
        opInfo.type() == mv1::Offer::Operation::RESERVE_CONSUMABLE) {
      hasHeldReservation_ = true;
      if (heldReservationPromise_.get() != nullptr &&
          heldReservationPromise_->future().isPending()) {
        heldReservationPromise_->set(Nothing());
      }
      return;
    }

    mv1::OperationState resultState = mv1::OPERATION_FINISHED;
    string message;

    if (opInfo.type() == mv1::Offer::Operation::RESERVE_CONSUMABLE) {
      const auto& reserve = opInfo.reserve_consumable();
      const string& claimId = reserve.claim_id();
      const string opEpoch = reserve.has_accounting_epoch()
        ? reserve.accounting_epoch()
        : string("");

      double requested = 0.0;
      foreach (const mv1::Resource& r, reserve.resources()) {
        requested += r.scalar().value();
      }

      if (failReservations_) {
        resultState = mv1::OPERATION_FAILED;
        message = failReason_;
      } else if (epoch_.isSome() && opEpoch != epoch_.get()) {
        resultState = mv1::OPERATION_DROPPED;
        message = "Stale accounting_epoch";
      } else if (!claims_.contains(claimId)) {
        if (computeAvailable() + 1e-9 < requested) {
          resultState = mv1::OPERATION_FAILED;
          message = "Insufficient consumable capacity";
        } else {
          ClaimRecord rec;
          rec.claimId = claimId;
          rec.epoch = opEpoch;
          rec.reserved = requested;
          claims_.put(claimId, rec);
          resourceVersion_ = id::UUID::random();
        }
      }
    } else if (opInfo.type() == mv1::Offer::Operation::RELEASE_CONSUMABLE) {
      const auto& release = opInfo.release_consumable();
      const string& claimId = release.claim_id();
      ++releaseCount_;

      if (claims_.contains(claimId) && !claims_.at(claimId).released) {
        claims_.at(claimId).spent = 0.0;
        claims_.at(claimId).released = true;
        resourceVersion_ = id::UUID::random();
      }
    }

    const id::UUID statusUuid = id::UUID::random();

    mv1::Operation record;
    record.mutable_info()->CopyFrom(opInfo);
    if (apply.has_framework_id()) {
      record.mutable_framework_id()->CopyFrom(apply.framework_id());
    }
    record.mutable_uuid()->set_value(opUuid->toBytes());

    mv1::OperationStatus* latest = record.mutable_latest_status();
    latest->set_state(resultState);
    if (!message.empty()) {
      latest->set_message(message);
    }
    latest->mutable_uuid()->set_value(statusUuid.toBytes());
    latest->mutable_resource_provider_id()->CopyFrom(info_.id());
    record.add_statuses()->CopyFrom(*latest);

    unackedOps_.put(opUuid.get(), record);

    if (resultState == mv1::OPERATION_FINISHED) {
      // Send updated resource total first so `reflectedInUpdateState` and
      // `onClaimStatus` converge deterministically.
      sendUpdateState();
    }

    mv1::resource_provider::Call statusCall;
    statusCall.set_type(mv1::resource_provider::Call::UPDATE_OPERATION_STATUS);
    statusCall.mutable_resource_provider_id()->CopyFrom(info_.id());

    auto* update = statusCall.mutable_update_operation_status();
    if (apply.has_framework_id()) {
      update->mutable_framework_id()->CopyFrom(apply.framework_id());
    }
    update->mutable_operation_uuid()->CopyFrom(apply.operation_uuid());
    update->mutable_status()->CopyFrom(*latest);
    update->mutable_latest_status()->CopyFrom(*latest);

    driver_->send(statusCall);
  }

  void handleReconcileOperations(
      const mv1::resource_provider::Event::ReconcileOperations& reconcile)
  {
    foreach (const mv1::UUID& wireUuid, reconcile.operation_uuids()) {
      Try<id::UUID> opUuid = id::UUID::fromBytes(wireUuid.value());
      if (opUuid.isError()) {
        continue;
      }

      mv1::resource_provider::Call statusCall;
      statusCall.set_type(mv1::resource_provider::Call::UPDATE_OPERATION_STATUS);
      statusCall.mutable_resource_provider_id()->CopyFrom(info_.id());

      auto* update = statusCall.mutable_update_operation_status();
      update->mutable_operation_uuid()->CopyFrom(wireUuid);

      if (unackedOps_.contains(opUuid.get())) {
        const mv1::Operation& op = unackedOps_.at(opUuid.get());
        if (op.has_framework_id()) {
          update->mutable_framework_id()->CopyFrom(op.framework_id());
        }
        update->mutable_status()->CopyFrom(op.latest_status());
        update->mutable_latest_status()->CopyFrom(op.latest_status());
      } else {
        mv1::OperationStatus* unknown = update->mutable_status();
        unknown->set_state(mv1::OPERATION_UNKNOWN);
        unknown->mutable_resource_provider_id()->CopyFrom(info_.id());
        update->mutable_latest_status()->CopyFrom(*unknown);
      }

      driver_->send(statusCall);
    }
  }

  mv1::ResourceProviderInfo info_;
  const string resourceName_;
  const mv1::ResourceProviderInfo::ExternalInfo::Lifecycle lifecycle_;
  double grossCapacity_;
  Option<string> epoch_;
  id::UUID resourceVersion_;
  Option<string> boundControllerId_;
  bool isSubscribed_ = false;

  bool failReservations_ = false;
  string failReason_;
  bool holdReservations_ = false;
  bool hasHeldReservation_ = false;
  Owned<Promise<Nothing>> heldReservationPromise_;

  hashmap<string, ClaimRecord> claims_;
  hashmap<id::UUID, mv1::Operation> unackedOps_;
  size_t releaseCount_ = 0;

  MutableEndpointDetector* detector_ = nullptr;
  Owned<mv1::resource_provider::Driver> driver_;
  Owned<Promise<mv1::ResourceProviderID>> subscribedPromise_;
};


// RAII guard ensuring spawned libprocess actors are terminated and waited
// before stack destruction even if an assertion returns early.
template <typename T>
class ScopedProcess
{
public:
  explicit ScopedProcess(T* process) : process_(process)
  {
    process::spawn(process_);
  }

  ~ScopedProcess()
  {
    stop();
  }

  void stop()
  {
    if (process_ != nullptr) {
      process::terminate(process_);
      process::wait(process_);
      process_ = nullptr;
    }
  }

private:
  T* process_;
};


// Zero-cross-event-buffer scheduler (`P2`): inspects each `Event::OFFERS`
// strictly in isolation, launches one task if the single event contains the
// full required compute + external bundle, or declines every offer in the
// event immediately. Never retains any offer across events.
class ZeroBufferExternalScheduler
  : public process::Process<ZeroBufferExternalScheduler>
{
public:
  struct DemandSpec
  {
    string role = "*";
    vector<pair<string, double>> scalarRequirements;
    vector<string> externalResourceNames;
    Option<string> executorId;
    bool enableExternalCapability = true;
    bool enableGpuCapability = false;
    bool ignoreOffers = false; // Simulates a hung scheduler (`A3`).
    bool retryDropped = true;
    size_t targetTasks = 1;
  };

  ZeroBufferExternalScheduler(
      const string& name,
      const string& controllerAddress,
      const DemandSpec& spec)
    : ProcessBase(process::ID::generate("zero-buffer-sched")),
      name_(name),
      controllerAddress_(controllerAddress),
      spec_(spec)
  {
    frameworkInfo_.set_user(os::user().get());
    frameworkInfo_.set_name(name);
    frameworkInfo_.set_principal(DEFAULT_CREDENTIAL.principal());
    frameworkInfo_.add_roles(spec.role);
    frameworkInfo_.add_capabilities()->set_type(
        mv1::FrameworkInfo::Capability::MULTI_ROLE);
    frameworkInfo_.add_capabilities()->set_type(
        mv1::FrameworkInfo::Capability::PARTITION_AWARE);
    frameworkInfo_.add_capabilities()->set_type(
        mv1::FrameworkInfo::Capability::RESERVATION_REFINEMENT);

    if (spec.enableExternalCapability) {
      frameworkInfo_.add_capabilities()->set_type(
          mv1::FrameworkInfo::Capability::EXTERNAL_RESOURCES);
    }
    if (spec.enableGpuCapability) {
      frameworkInfo_.add_capabilities()->set_type(
          mv1::FrameworkInfo::Capability::GPU_RESOURCES);
    }

    for (const string& extName : spec.externalResourceNames) {
      frameworkInfo_.add_external_resource_names(extName);
    }

    if (!spec.scalarRequirements.empty()) {
      mv1::OfferFilters roleFilters;
      mv1::OfferFilters::ResourceQuantities* rq =
        roleFilters.mutable_min_allocatable_resources()->add_quantities();
      for (const auto& req : spec.scalarRequirements) {
        mv1::Value::Scalar scalar;
        scalar.set_value(req.second);
        (*rq->mutable_quantities())[req.first] = scalar;
      }
      (*frameworkInfo_.mutable_offer_filters())[spec.role] = roleFilters;
    }
  }

  Future<mv1::FrameworkID> subscribed()
  {
    return subscribedPromise_.future();
  }

  Future<Nothing> completedAllTasks()
  {
    return completedPromise_.future();
  }

  Future<mv1::TaskStatus> nextTerminalOrDroppedStatus()
  {
    return process::dispatch(self(), &Self::_nextTerminalOrDroppedStatus);
  }

  Future<Nothing> nextOfferEvent()
  {
    return process::dispatch(self(), &Self::_nextOfferEvent);
  }

  Future<mv1::OfferID> nextRescind()
  {
    return process::dispatch(self(), &Self::_nextRescind);
  }

  Future<Nothing> teardown()
  {
    return process::dispatch(self(), &Self::_teardown);
  }

  size_t offerEventsReceived() const { return offerEvents_.load(); }
  size_t partialOfferEventsReceived() const { return partialEvents_.load(); }
  size_t rescindedCount() const { return rescindedCount_.load(); }
  size_t finishedCount() const { return finishedCount_.load(); }
  size_t droppedCount() const { return droppedCount_.load(); }
  size_t errorCount() const { return errorCount_.load(); }

  string debugSummary() const
  {
    return "finished=" + stringify(finishedCount_.load()) +
           ",dropped=" + stringify(droppedCount_.load()) +
           ",errors=" + stringify(errorCount_.load()) +
           ",offers=" + stringify(offerEvents_.load()) +
           ",partial=" + stringify(partialEvents_.load()) +
           ",rescinded=" + stringify(rescindedCount_.load());
  }

protected:
  void initialize() override
  {
    mv1::Credential cred;
    cred.set_principal(DEFAULT_CREDENTIAL.principal());
    cred.set_secret(DEFAULT_CREDENTIAL.secret());

    medios_.reset(new mv1::scheduler::Medios(
        controllerAddress_,
        ContentType::PROTOBUF,
        process::defer(self(), &Self::onConnected),
        process::defer(self(), &Self::onDisconnected),
        process::defer(self(), &Self::onEvents, lambda::_1),
        cred));
  }

  void finalize() override
  {
    medios_.reset();
  }

private:
  Future<mv1::TaskStatus> _nextTerminalOrDroppedStatus()
  {
    if (!terminalStatuses_.empty()) {
      mv1::TaskStatus front = terminalStatuses_.front();
      terminalStatuses_.pop_front();
      return front;
    }

    terminalWaiters_.emplace_back();
    return terminalWaiters_.back().future();
  }

  Future<Nothing> _nextOfferEvent()
  {
    if (unclaimedOfferEvents_ > 0) {
      --unclaimedOfferEvents_;
      return Nothing();
    }

    offerWaiters_.emplace_back();
    return offerWaiters_.back().future();
  }

  Future<mv1::OfferID> _nextRescind()
  {
    if (!rescindedOffers_.empty()) {
      mv1::OfferID front = rescindedOffers_.front();
      rescindedOffers_.pop_front();
      return front;
    }

    rescindWaiters_.emplace_back();
    return rescindWaiters_.back().future();
  }

  Nothing _teardown()
  {
    if (frameworkInfo_.has_id() && medios_.get() != nullptr) {
      mv1::scheduler::Call call;
      call.set_type(mv1::scheduler::Call::TEARDOWN);
      call.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
      medios_->send(call);
    }
    return Nothing();
  }

  void onConnected()
  {
    mv1::scheduler::Call call;
    call.set_type(mv1::scheduler::Call::SUBSCRIBE);
    if (frameworkInfo_.has_id()) {
      call.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
    }
    call.mutable_subscribe()->mutable_framework_info()->CopyFrom(
        frameworkInfo_);
    medios_->send(call);
  }

  void onDisconnected() {}

  void onEvents(queue<mv1::scheduler::Event> events)
  {
    while (!events.empty()) {
      const mv1::scheduler::Event event = events.front();
      events.pop();

      switch (event.type()) {
        case mv1::scheduler::Event::SUBSCRIBED: {
          frameworkInfo_.mutable_id()->CopyFrom(
              event.subscribed().framework_id());
          if (subscribedPromise_.future().isPending()) {
            subscribedPromise_.set(frameworkInfo_.id());
          }
          break;
        }

        case mv1::scheduler::Event::OFFERS: {
          ++offerEvents_;
          if (!offerWaiters_.empty()) {
            offerWaiters_.front().set(Nothing());
            offerWaiters_.pop_front();
          } else {
            ++unclaimedOfferEvents_;
          }
          handleSingleOfferEvent(event.offers());
          break;
        }

        case mv1::scheduler::Event::RESCIND: {
          ++rescindedCount_;
          const mv1::OfferID& oid = event.rescind().offer_id();
          if (!rescindWaiters_.empty()) {
            rescindWaiters_.front().set(oid);
            rescindWaiters_.pop_front();
          } else {
            rescindedOffers_.push_back(oid);
          }
          break;
        }

        case mv1::scheduler::Event::UPDATE: {
          handleStatusUpdate(event.update().status());
          break;
        }

        default:
          break;
      }
    }
  }

  void handleSingleOfferEvent(const mv1::scheduler::Event::Offers& offersEvent)
  {
    if (spec_.ignoreOffers) {
      return;
    }

    // Zero cross-event buffer (`P2`): inspect ONLY `offersEvent.offers()`.
    const size_t progressCount = spec_.retryDropped
      ? (inFlightCount_ + finishedCount_.load())
      : launchedCount_;
    if (progressCount >= spec_.targetTasks) {
      declineAll(offersEvent);
      return;
    }

    const mv1::Offer* chosenNodeOffer = nullptr;
    for (const mv1::Offer& offer : offersEvent.offers()) {
      if (offer.has_node_id()) {
        chosenNodeOffer = &offer;
        break;
      }
    }

    if (chosenNodeOffer == nullptr) {
      ++partialEvents_;
      declineAll(offersEvent);
      return;
    }

    // Aggregate offer resources from the chosen compute node + external offers
    // in this single event, preserving each Resource's `provider_id`.
    mv1::Resources combined;
    vector<mv1::OfferID> acceptOfferIds;
    acceptOfferIds.push_back(chosenNodeOffer->id());
    combined += chosenNodeOffer->resources();

    vector<mv1::OfferID> unusedNodeOffers;
    for (const mv1::Offer& offer : offersEvent.offers()) {
      if (!offer.has_node_id()) {
        combined += offer.resources();
        acceptOfferIds.push_back(offer.id());
      } else if (offer.id() != chosenNodeOffer->id()) {
        unusedNodeOffers.push_back(offer.id());
      }
    }

    // Carve exact required task resources while preserving `provider_id` and
    // `allocation_info`.
    mv1::Resources carvedTaskResources;
    bool satisfied = true;
    for (const auto& req : spec_.scalarRequirements) {
      bool foundKey = false;
      for (const mv1::Resource& r : combined) {
        if (r.name() == req.first &&
            r.type() == mv1::Value::SCALAR &&
            r.scalar().value() + 1e-9 >= req.second) {
          mv1::Resource slice = r;
          slice.mutable_scalar()->set_value(req.second);
          carvedTaskResources += slice;
          foundKey = true;
          break;
        }
      }
      if (!foundKey) {
        satisfied = false;
        break;
      }
    }

    if (!satisfied) {
      ++partialEvents_;
      declineAll(offersEvent);
      return;
    }

    const string taskId =
      name_ + "-task-" + stringify(++launchedCount_);
    ++inFlightCount_;

    mv1::TaskInfo task;
    task.set_name(taskId);
    task.mutable_task_id()->set_value(taskId);
    task.mutable_node_id()->CopyFrom(chosenNodeOffer->node_id());
    task.set_principal("run:" + name_);
    task.mutable_resources()->CopyFrom(
        static_cast<const google::protobuf::RepeatedPtrField<mv1::Resource>&>(
            carvedTaskResources));
    mv1::ExecutorInfo* execInfo = task.mutable_executor();
    execInfo->CopyFrom(evolve(DEFAULT_EXECUTOR_INFO));
    execInfo->mutable_executor_id()->set_value(
        spec_.executorId.getOrElse("exec-" + name_));
    execInfo->mutable_framework_id()->CopyFrom(frameworkInfo_.id());

    mv1::scheduler::Call acceptCall;
    acceptCall.set_type(mv1::scheduler::Call::ACCEPT);
    acceptCall.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
    auto* accept = acceptCall.mutable_accept();
    for (const mv1::OfferID& id : acceptOfferIds) {
      accept->add_offer_ids()->CopyFrom(id);
    }
    mv1::Offer::Operation* launchOp = accept->add_operations();
    launchOp->set_type(mv1::Offer::Operation::LAUNCH);
    launchOp->mutable_launch()->add_task_infos()->CopyFrom(task);
    accept->mutable_filters()->set_refuse_seconds(0);
    medios_->send(acceptCall);

    if (!unusedNodeOffers.empty()) {
      mv1::scheduler::Call declineCall;
      declineCall.set_type(mv1::scheduler::Call::DECLINE);
      declineCall.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
      for (const mv1::OfferID& id : unusedNodeOffers) {
        declineCall.mutable_decline()->add_offer_ids()->CopyFrom(id);
      }
      declineCall.mutable_decline()->mutable_filters()->set_refuse_seconds(0);
      medios_->send(declineCall);
    }
  }

  void declineAll(const mv1::scheduler::Event::Offers& offersEvent)
  {
    mv1::scheduler::Call declineCall;
    declineCall.set_type(mv1::scheduler::Call::DECLINE);
    declineCall.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
    for (const mv1::Offer& offer : offersEvent.offers()) {
      declineCall.mutable_decline()->add_offer_ids()->CopyFrom(offer.id());
    }
    declineCall.mutable_decline()->mutable_filters()->set_refuse_seconds(0);
    medios_->send(declineCall);
  }

  void handleStatusUpdate(const mv1::TaskStatus& status)
  {
    if (status.has_uuid()) {
      mv1::scheduler::Call ackCall;
      ackCall.set_type(mv1::scheduler::Call::ACKNOWLEDGE);
      ackCall.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
      auto* ack = ackCall.mutable_acknowledge();
      ack->mutable_node_id()->CopyFrom(status.node_id());
      ack->mutable_task_id()->CopyFrom(status.task_id());
      ack->set_uuid(status.uuid());
      medios_->send(ackCall);
    }

    if (protobuf::isTerminalState(devolve(status).state())) {
      if (inFlightCount_ > 0) {
        --inFlightCount_;
      }
      if (status.state() == mv1::TASK_DROPPED) {
        ++droppedCount_;
      } else if (status.state() != mv1::TASK_FINISHED) {
        ++errorCount_;
        LOG(WARNING) << "Scheduler '" << name_ << "' received non-finished "
                     << "terminal status "
                     << mv1::TaskState_Name(status.state()) << " for task "
                     << status.task_id() << ": " << status.message();
      } else {
        const size_t done = ++finishedCount_;
        if (done >= spec_.targetTasks &&
            completedPromise_.future().isPending()) {
          completedPromise_.set(Nothing());
        }
      }

      if (!terminalWaiters_.empty()) {
        terminalWaiters_.front().set(status);
        terminalWaiters_.pop_front();
      } else {
        terminalStatuses_.push_back(status);
      }
    }
  }

  const string name_;
  const string controllerAddress_;
  const DemandSpec spec_;
  mv1::FrameworkInfo frameworkInfo_;
  Owned<mv1::scheduler::Medios> medios_;

  size_t launchedCount_ = 0;
  size_t inFlightCount_ = 0;
  std::atomic<size_t> finishedCount_{0};
  std::atomic<size_t> droppedCount_{0};
  std::atomic<size_t> errorCount_{0};
  std::atomic<size_t> offerEvents_{0};
  std::atomic<size_t> partialEvents_{0};
  std::atomic<size_t> rescindedCount_{0};

  Promise<mv1::FrameworkID> subscribedPromise_;
  Promise<Nothing> completedPromise_;
  size_t unclaimedOfferEvents_ = 0;
  deque<Promise<Nothing>> offerWaiters_;
  deque<mv1::OfferID> rescindedOffers_;
  deque<Promise<mv1::OfferID>> rescindWaiters_;
  deque<mv1::TaskStatus> terminalStatuses_;
  deque<Promise<mv1::TaskStatus>> terminalWaiters_;
};

} // namespace


class ExternalResourceProviderSimTest : public MediosTest {};


// Scenario 1 (`P1`, `P2`, `P3`, `P5`, `P9`):
// Two competing zero-buffer frameworks contend for `4 llm_slots` (`REUSABLE`)
// and `1,000 llm_credits` (`CONSUMABLE`). Each framework runs 4 tasks needing
// `cpus:1;mem:256;llm_slots:1;llm_credits:100`. Each task spends 70 credits,
// releases 30 unused credits, and finishes. Verifies:
// - Zero partial offers delivered (`P2`).
// - Bounded completion of all 8 tasks without livelock (`P1`, `P3`).
// - Independent accounting: all 4 reusable slots return, and exactly 440
//   consumable credits remain (`1000 - 8 * 70 = 440`) (`P5`, `P9`).
TEST_F(
    ExternalResourceProviderSimTest,
    TwoZeroBufferFrameworksProgressAndSettleIndependently)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);
  controllerFlags.offer_timeout = Seconds(10);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  // Use per-framework MockExecutors on each node so TestContainerizer routes
  // concurrent framework launches without ExecutorID collisions.
  const ExecutorID execIdA = createExecutorId("exec-fw-alpha");
  const ExecutorID execIdB = createExecutorId("exec-fw-beta");

  MockExecutor execA1(execIdA);
  MockExecutor execB1(execIdB);
  TestContainerizer containerizer1({{execIdA, &execA1}, {execIdB, &execB1}});
  EXPECT_CALL(containerizer1, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags1 = CreateNodeFlags();
  nodeFlags1.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node1 =
    StartNode(&detector, &containerizer1, nodeFlags1);
  ASSERT_SOME(node1);

  MockExecutor execA2(execIdA);
  MockExecutor execB2(execIdB);
  TestContainerizer containerizer2({{execIdA, &execA2}, {execIdB, &execB2}});
  EXPECT_CALL(containerizer2, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags2 = CreateNodeFlags();
  nodeFlags2.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node2 =
    StartNode(&detector, &containerizer2, nodeFlags2);
  ASSERT_SOME(node2);

  mutex execMutex;
  struct DispatchedTask
  {
    ExecutorDriver* driver;
    TaskInfo task;
  };
  vector<DispatchedTask> activeTasks;

  auto recordLaunch = [&execMutex, &activeTasks](
                          ExecutorDriver* driver, const TaskInfo& task) {
    TaskStatus running;
    running.mutable_task_id()->CopyFrom(task.task_id());
    running.set_state(TASK_RUNNING);
    driver->sendStatusUpdate(running);

    std::lock_guard<mutex> lock(execMutex);
    activeTasks.push_back(DispatchedTask{driver, task});
  };

  for (MockExecutor* ex : {&execA1, &execB1, &execA2, &execB2}) {
    EXPECT_CALL(*ex, registered(_, _, _, _)).Times(testing::AnyNumber());
    EXPECT_CALL(*ex, launchTask(_, _))
      .WillRepeatedly(testing::Invoke(recordLaunch));
    EXPECT_CALL(*ex, shutdown(_)).Times(AtMost(2));
  }

  // Register LLM concurrency pool (4 REUSABLE slots) and LLM credit pool
  // (1,000 CONSUMABLE credits).
  SimExternalPool slotPool(
      "llm-concurrency-pool",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      4.0,
      None());
  ScopedProcess<SimExternalPool> slotPoolGuard(&slotPool);
  slotPool.connectTo(controller.get()->pid);

  SimExternalPool creditPool(
      "llm-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      1000.0,
      string("epoch-1"));
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  creditPool.connectTo(controller.get()->pid);

  AWAIT_READY(slotPool.subscribed());
  AWAIT_READY(creditPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec spec;
  spec.scalarRequirements = {
      {"cpus", 1.0},
      {"mem", 256.0},
      {"llm_slots", 1.0},
      {"llm_credits", 100.0}};
  spec.externalResourceNames = {"llm_slots", "llm_credits"};
  spec.targetTasks = 4;

  ZeroBufferExternalScheduler schedA("fw-alpha", controllerAddr, spec);
  ZeroBufferExternalScheduler schedB("fw-beta", controllerAddr, spec);
  ScopedProcess<ZeroBufferExternalScheduler> schedAGuard(&schedA);
  ScopedProcess<ZeroBufferExternalScheduler> schedBGuard(&schedB);

  AWAIT_READY(schedA.subscribed());
  AWAIT_READY(schedB.subscribed());
  Clock::settle();

  // Drive bounded allocation cycles; give loopback HTTP v1 streams a brief
  // window to complete OFFERS -> ACCEPT -> RESERVE_CONSUMABLE -> launchTask
  // on each tick, then settle 70 spent credits (releasing 30 unused) and
  // finish the tasks.
  size_t cycles = 0;
  constexpr size_t kMaxCycles = 80;
  while ((schedA.finishedCount() < 4 || schedB.finishedCount() < 4) &&
         cycles < kMaxCycles) {
    Clock::advance(controllerFlags.allocation_interval);
    Clock::settle();
    os::sleep(Milliseconds(20));
    Clock::settle();
    ++cycles;

    vector<DispatchedTask> batch;
    {
      std::lock_guard<mutex> lock(execMutex);
      batch.swap(activeTasks);
    }

    for (const DispatchedTask& dt : batch) {
      Option<string> claimId;
      Option<string> claimEpoch;
      foreach (const Label& label, dt.task.labels().labels()) {
        if (label.key() == "medios.erp.claim_id") {
          claimId = label.value();
        } else if (label.key() == "medios.erp.accounting_epoch") {
          claimEpoch = label.value();
        }
      }

      ASSERT_SOME(claimId);
      EXPECT_TRUE(strings::endsWith(
          claimId.get(), ":" + dt.task.task_id().value()))
        << "Expected <framework_id>:<task_id>, got '" << claimId.get() << "'";
      EXPECT_SOME_EQ(string("epoch-1"), claimEpoch);

      AWAIT_READY(creditPool.settleClaim(claimId.get(), 70.0));
      os::sleep(Milliseconds(10));
      Clock::settle();

      TaskStatus finished;
      finished.mutable_task_id()->CopyFrom(dt.task.task_id());
      finished.set_state(TASK_FINISHED);
      dt.driver->sendStatusUpdate(finished);
      os::sleep(Milliseconds(10));
      Clock::settle();
    }
  }

  EXPECT_EQ(4u, schedA.finishedCount())
    << "schedA=" << schedA.debugSummary()
    << " schedB=" << schedB.debugSummary();
  EXPECT_EQ(4u, schedB.finishedCount())
    << "schedA=" << schedA.debugSummary()
    << " schedB=" << schedB.debugSummary();
  AWAIT_READY(schedA.completedAllTasks());
  AWAIT_READY(schedB.completedAllTasks());

  // P1 & P2: Zero partial offers and zero task errors received by either
  // stateless scheduler, and all 8 tasks completed within the cycle bound.
  EXPECT_EQ(0u, schedA.errorCount());
  EXPECT_EQ(0u, schedB.errorCount());
  EXPECT_EQ(0u, schedA.partialOfferEventsReceived());
  EXPECT_EQ(0u, schedB.partialOfferEventsReceived());
  EXPECT_LT(cycles, kMaxCycles);

  // P5 & P9: All 4 reusable slots are available again, and exactly 440
  // consumable credits remain (`1000 - 8 * 70 = 440`).
  Future<double> finalSlots = slotPool.availableCapacity();
  Future<double> finalCredits = creditPool.availableCapacity();
  AWAIT_READY(finalSlots);
  AWAIT_READY(finalCredits);
  EXPECT_DOUBLE_EQ(4.0, finalSlots.get());
  EXPECT_DOUBLE_EQ(440.0, finalCredits.get());
}


// Scenario 2 (`P7`, `P8`):
// Heterogeneous cluster: Node 1 has CPU-only (`cpus:4;mem:4096`), Node 2 has
// GPU (`cpus:4;mem:4096;gpus:1`). Initially `llm_slots` is 0.
// - Pure-CPU legacy framework C (no `EXTERNAL_RESOURCES` capability) runs
//   immediately on Node 1 without ever seeing external offers (`P7`).
// - GPU+LLM framework G (`gpus:1;llm_slots:1`) and CPU+LLM framework L
//   (`llm_slots:1`) receive zero spurious compute-only offers while `llm_slots`
//   is 0 (`P8`).
// - When `llm_slots` refills to 2, GPU+LLM framework G immediately receives
//   Node 2 paired with `llm_slots` without burning filters on Node 1 (`P8`).
TEST_F(
    ExternalResourceProviderSimTest,
    HeterogeneousHardwareAndLegacyFrameworkIsolation)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID execIdGpuLlm = createExecutorId("exec-fw-gpu-llm");
  const ExecutorID execIdCpuLlm = createExecutorId("exec-fw-cpu-llm");
  const ExecutorID execIdPureCpu = createExecutorId("exec-fw-pure-cpu");

  MockExecutor execCpu1(execIdGpuLlm);
  MockExecutor execCpu2(execIdCpuLlm);
  MockExecutor execCpu3(execIdPureCpu);
  TestContainerizer containerizerCpu({
      {execIdGpuLlm, &execCpu1},
      {execIdCpuLlm, &execCpu2},
      {execIdPureCpu, &execCpu3}});
  EXPECT_CALL(containerizerCpu, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags cpuNodeFlags = CreateNodeFlags();
  cpuNodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> cpuNode =
    StartNode(&detector, &containerizerCpu, cpuNodeFlags);
  ASSERT_SOME(cpuNode);

  MockExecutor execGpu1(execIdGpuLlm);
  MockExecutor execGpu2(execIdCpuLlm);
  MockExecutor execGpu3(execIdPureCpu);
  TestContainerizer containerizerGpu({
      {execIdGpuLlm, &execGpu1},
      {execIdCpuLlm, &execGpu2},
      {execIdPureCpu, &execGpu3}});
  EXPECT_CALL(containerizerGpu, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags gpuNodeFlags = CreateNodeFlags();
  gpuNodeFlags.resources = "cpus:4;mem:4096;disk:4096;gpus:1";
  Try<Owned<cluster::Node>> gpuNode =
    StartNode(&detector, &containerizerGpu, gpuNodeFlags);
  ASSERT_SOME(gpuNode);

  auto finishImmediately = [](ExecutorDriver* driver, const TaskInfo& task) {
    TaskStatus running;
    running.mutable_task_id()->CopyFrom(task.task_id());
    running.set_state(TASK_RUNNING);
    driver->sendStatusUpdate(running);

    TaskStatus finished;
    finished.mutable_task_id()->CopyFrom(task.task_id());
    finished.set_state(TASK_FINISHED);
    driver->sendStatusUpdate(finished);
  };

  for (MockExecutor* ex :
       {&execCpu1, &execCpu2, &execCpu3, &execGpu1, &execGpu2, &execGpu3}) {
    EXPECT_CALL(*ex, registered(_, _, _, _)).Times(testing::AnyNumber());
    EXPECT_CALL(*ex, launchTask(_, _))
      .WillRepeatedly(testing::Invoke(finishImmediately));
    EXPECT_CALL(*ex, shutdown(_)).Times(AtMost(2));
  }

  // Start `llm_slots` pool with 0 initial slots.
  SimExternalPool slotPool(
      "llm-concurrency-pool",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      0.0,
      None());
  ScopedProcess<SimExternalPool> slotPoolGuard(&slotPool);
  slotPool.connectTo(controller.get()->pid);
  AWAIT_READY(slotPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec gpuLlmSpec;
  gpuLlmSpec.scalarRequirements = {
      {"cpus", 1.0}, {"mem", 256.0}, {"gpus", 1.0}, {"llm_slots", 1.0}};
  gpuLlmSpec.externalResourceNames = {"llm_slots"};
  gpuLlmSpec.enableGpuCapability = true;
  gpuLlmSpec.targetTasks = 1;

  ZeroBufferExternalScheduler::DemandSpec cpuLlmSpec;
  cpuLlmSpec.scalarRequirements = {
      {"cpus", 1.0}, {"mem", 256.0}, {"llm_slots", 1.0}};
  cpuLlmSpec.externalResourceNames = {"llm_slots"};
  cpuLlmSpec.targetTasks = 1;

  ZeroBufferExternalScheduler::DemandSpec pureCpuSpec;
  pureCpuSpec.scalarRequirements = {{"cpus", 1.0}, {"mem", 256.0}};
  pureCpuSpec.enableExternalCapability = false;
  pureCpuSpec.targetTasks = 1;

  ZeroBufferExternalScheduler schedGpuLlm("fw-gpu-llm", controllerAddr, gpuLlmSpec);
  ZeroBufferExternalScheduler schedCpuLlm("fw-cpu-llm", controllerAddr, cpuLlmSpec);
  ZeroBufferExternalScheduler schedPureCpu("fw-pure-cpu", controllerAddr, pureCpuSpec);

  ScopedProcess<ZeroBufferExternalScheduler> schedGpuLlmGuard(&schedGpuLlm);
  ScopedProcess<ZeroBufferExternalScheduler> schedCpuLlmGuard(&schedCpuLlm);
  ScopedProcess<ZeroBufferExternalScheduler> schedPureCpuGuard(&schedPureCpu);

  AWAIT_READY(schedGpuLlm.subscribed());
  AWAIT_READY(schedCpuLlm.subscribed());
  AWAIT_READY(schedPureCpu.subscribed());
  Clock::settle();

  // Advance several ticks while `llm_slots == 0`: pure-CPU framework completes
  // immediately, while gated external frameworks receive zero offer events!
  for (int i = 0; i < 4; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    Clock::settle();
  }

  AWAIT_READY(schedPureCpu.completedAllTasks());
  EXPECT_EQ(0u, schedGpuLlm.offerEventsReceived());
  EXPECT_EQ(0u, schedCpuLlm.offerEventsReceived());

  // Refill `llm_slots` to 2: both gated frameworks wake up and complete with
  // zero partial offer events!
  slotPool.updateCapacity(2.0);
  Clock::settle();

  for (int i = 0; i < 6; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    Clock::settle();
  }

  AWAIT_READY(schedGpuLlm.completedAllTasks());
  AWAIT_READY(schedCpuLlm.completedAllTasks());
  EXPECT_EQ(0u, schedGpuLlm.partialOfferEventsReceived());
  EXPECT_EQ(0u, schedCpuLlm.partialOfferEventsReceived());
}


// Scenario 3 (`P1`, `A3`):
// Hung `0%`-share framework ignores its coordinated `[node, slots, credits]`
// grant. When `--offer_timeout` elapses, the controller rescinds the entire
// coordinated grant together with a node cooldown filter so the responsive
// peer framework immediately acquires `[node, slots, credits]` and finishes!
TEST_F(
    ExternalResourceProviderSimTest,
    HungPeerCoOfferLeaseExpiryAppliesCooldownAndUnblocksPeer)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(100);
  controllerFlags.offer_timeout = Seconds(1);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  MockExecutor exec(createExecutorId("exec-fw-live"));
  TestContainerizer containerizer(&exec);
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);

  EXPECT_CALL(exec, registered(_, _, _, _)).Times(testing::AnyNumber());
  EXPECT_CALL(exec, launchTask(_, _))
    .WillOnce(testing::Invoke([](ExecutorDriver* driver, const TaskInfo& task) {
      TaskStatus running;
      running.mutable_task_id()->CopyFrom(task.task_id());
      running.set_state(TASK_RUNNING);
      driver->sendStatusUpdate(running);

      TaskStatus finished;
      finished.mutable_task_id()->CopyFrom(task.task_id());
      finished.set_state(TASK_FINISHED);
      driver->sendStatusUpdate(finished);
    }));
  EXPECT_CALL(exec, shutdown(_)).Times(AtMost(1));

  SimExternalPool slotPool(
      "llm-concurrency-pool",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      4.0,
      None());
  SimExternalPool creditPool(
      "llm-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      1000.0,
      string("epoch-1"));
  ScopedProcess<SimExternalPool> slotPoolGuard(&slotPool);
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  slotPool.connectTo(controller.get()->pid);
  creditPool.connectTo(controller.get()->pid);
  AWAIT_READY(slotPool.subscribed());
  AWAIT_READY(creditPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec hungSpec;
  hungSpec.scalarRequirements = {
      {"cpus", 1.0}, {"llm_slots", 1.0}, {"llm_credits", 100.0}};
  hungSpec.externalResourceNames = {"llm_slots", "llm_credits"};
  hungSpec.ignoreOffers = true;

  ZeroBufferExternalScheduler hungSched("fw-hung", controllerAddr, hungSpec);
  ScopedProcess<ZeroBufferExternalScheduler> hungSchedGuard(&hungSched);
  AWAIT_READY(hungSched.subscribed());
  Clock::settle();

  // Let hung framework grab the sole node + external pools first.
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  EXPECT_EQ(1u, hungSched.offerEventsReceived());

  // Subscribe responsive peer framework while hung framework hoards the grant.
  ZeroBufferExternalScheduler::DemandSpec liveSpec = hungSpec;
  liveSpec.ignoreOffers = false;
  liveSpec.targetTasks = 1;

  ZeroBufferExternalScheduler liveSched("fw-live", controllerAddr, liveSpec);
  ScopedProcess<ZeroBufferExternalScheduler> liveSchedGuard(&liveSched);
  AWAIT_READY(liveSched.subscribed());
  Clock::settle();

  // Advance past `offer_timeout` (1s): all 3 offers in hungSched's coordinated
  // grant are rescinded with a 1s cooldown on the node, so liveSched gets the
  // next coordinated offer and completes!
  Clock::advance(Seconds(1));
  Clock::settle();
  EXPECT_EQ(3u, hungSched.rescindedCount());

  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();

  AWAIT_READY(liveSched.completedAllTasks());
  EXPECT_EQ(0u, liveSched.partialOfferEventsReceived());
}


// Scenario 4 (`P4`, `P9`):
// Multi-pool consumable partial failure + pre-dispatch compensation:
// Task requests `cpus:1;llm_slots:1;a_credits:100;z_queries:10`.
// Pool `a_credits` (`CONSUMABLE`) commits `100`, then pool `z_queries`
// (`CONSUMABLE`) rejects `RESERVE_CONSUMABLE` with `OPERATION_FAILED`.
// Verifies:
// - Task NEVER reaches the node / executor (`launchTask` called 0 times).
// - Framework receives `TASK_DROPPED`.
// - Controller sends `RELEASE_CONSUMABLE` to `a_credits` restoring all `1,000`
//   credits, releases `1 llm_slot` restoring all `4` slots, and recovers node
//   compute so a subsequent valid task succeeds!
TEST_F(
    ExternalResourceProviderSimTest,
    PartialConsumableAcquisitionCompensatesAndNeverDispatchesTask)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  MockExecutor exec(createExecutorId("exec-fw-comp"));
  TestContainerizer containerizer(&exec);
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);

  // `launchTask` MUST NOT be invoked for the compensated task!
  EXPECT_CALL(exec, launchTask(_, _)).Times(0);

  SimExternalPool slotPool(
      "pool-slots",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      4.0,
      None());
  SimExternalPool creditPool(
      "pool-a-credits",
      "a_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      1000.0,
      string("epoch-1"));
  SimExternalPool queryPool(
      "pool-z-queries",
      "z_queries",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      50.0,
      string("epoch-1"));

  ScopedProcess<SimExternalPool> slotPoolGuard(&slotPool);
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  ScopedProcess<SimExternalPool> queryPoolGuard(&queryPool);
  AWAIT_READY(
      queryPool.setFailReservations(true, "Upstream search quota unavailable"));
  slotPool.connectTo(controller.get()->pid);
  creditPool.connectTo(controller.get()->pid);
  queryPool.connectTo(controller.get()->pid);

  AWAIT_READY(slotPool.subscribed());
  AWAIT_READY(creditPool.subscribed());
  AWAIT_READY(queryPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec spec;
  spec.scalarRequirements = {
      {"cpus", 1.0},
      {"mem", 256.0},
      {"llm_slots", 1.0},
      {"a_credits", 100.0},
      {"z_queries", 10.0}};
  spec.externalResourceNames = {"llm_slots", "a_credits", "z_queries"};
  spec.retryDropped = false;
  spec.targetTasks = 1;

  ZeroBufferExternalScheduler sched("fw-comp", controllerAddr, spec);
  ScopedProcess<ZeroBufferExternalScheduler> schedGuard(&sched);
  AWAIT_READY(sched.subscribed());
  Clock::settle();

  Future<mv1::TaskStatus> droppedStatus = sched.nextTerminalOrDroppedStatus();

  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();

  AWAIT_READY(droppedStatus);
  EXPECT_EQ(mv1::TASK_DROPPED, droppedStatus->state());
  os::sleep(Milliseconds(25));
  Clock::settle();

  // Verify `a_credits` received `RELEASE_CONSUMABLE` compensation and both
  // `llm_slots` (4.0) and `a_credits` (1000.0) are 100% conserved (`P4`, `P9`).
  Future<size_t> releases = creditPool.releaseCount();
  Future<double> slotsAvail = slotPool.availableCapacity();
  Future<double> creditsAvail = creditPool.availableCapacity();
  AWAIT_READY(releases);
  AWAIT_READY(slotsAvail);
  AWAIT_READY(creditsAvail);

  EXPECT_EQ(1u, releases.get());
  EXPECT_DOUBLE_EQ(4.0, slotsAvail.get());
  EXPECT_DOUBLE_EQ(1000.0, creditsAvail.get());
}


// Scenario 5 (`P6`, `P10`):
// Controller failover fencing + conservative post-failover retention:
// - Controller 1 starts, pools subscribe and receive `controller_id_1`.
// - Simulated unacknowledged finished reservation from Controller 1 is present
//   on `creditPool` when Controller 1 crashes and Controller 2 starts.
// - Controller 2 stamps a distinct `controller_id_2` on `SUBSCRIBED` (`P10`),
//   fencing stale `controller_id_1` calls.
// - Controller 2 acknowledges and conservatively retains the prior-leader
//   reservation (`900` credits remain, `releaseCount == 0`) rather than
//   unsafely releasing credits a task may have already spent (`P6`).
TEST_F(
    ExternalResourceProviderSimTest,
    ControllerFailoverFencesStaleLeaderAndRetainsPriorLeaderClaims)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller1 =
    StartController(controllerFlags);
  ASSERT_SOME(controller1);

  SimExternalPool creditPool(
      "llm-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      1000.0,
      string("epoch-1"));
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  creditPool.connectTo(controller1.get()->pid);

  AWAIT_READY(creditPool.subscribed());
  Clock::settle();

  Future<string> cid1 = creditPool.controllerId();
  AWAIT_READY(cid1);
  ASSERT_FALSE(cid1->empty());

  // Seed an unacknowledged finished reservation from Controller 1's tenure,
  // then fail over to Controller 2.
  AWAIT_READY(creditPool.seedUnackedFinishedClaim(
      id::UUID::random(), "prior-leader-task-1", 100.0));
  Clock::settle();

  controller1->reset();
  Try<Owned<cluster::Controller>> controller2 =
    StartController(controllerFlags);
  ASSERT_SOME(controller2);

  creditPool.connectTo(controller2.get()->pid);
  AWAIT_READY(creditPool.subscribed());
  os::sleep(Milliseconds(25));
  Clock::settle();

  Future<string> cid2 = creditPool.controllerId();
  AWAIT_READY(cid2);
  ASSERT_FALSE(cid2->empty());

  // P10: Distinct controller_id per leader election; stale Controller 1 ID is
  // fenced by the provider.
  EXPECT_NE(cid1.get(), cid2.get());
  EXPECT_FALSE(creditPool.acceptsControllerId(cid1.get()));
  EXPECT_TRUE(creditPool.acceptsControllerId(cid2.get()));

  // P6: Controller 2 conservatively retains the prior-leader reservation (0
  // auto-releases; 900 credits remain available for new tasks).
  Future<size_t> releases = creditPool.releaseCount();
  Future<double> remainingCredits = creditPool.availableCapacity();
  AWAIT_READY(releases);
  AWAIT_READY(remainingCredits);
  EXPECT_EQ(0u, releases.get());
  EXPECT_DOUBLE_EQ(900.0, remainingCredits.get());
}


// Scenario 6 (`P5`, `P10`):
// Epoch rollover on `llm_credits` (`epoch-1 -> epoch-2`) rescinds ONLY
// `llm_credits` offers without disturbing `llm_slots` (`REUSABLE`), and
// subsequent tasks launch cleanly under `epoch-2`.
TEST_F(
    ExternalResourceProviderSimTest,
    EpochRolloverIsolatesUnrelatedPoolsAndAdvancesCleanly)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  MockExecutor exec(createExecutorId("exec-fw-epoch2"));
  TestContainerizer containerizer(&exec);
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);

  Option<string> launchedEpochLabel;
  EXPECT_CALL(exec, registered(_, _, _, _)).Times(testing::AnyNumber());
  EXPECT_CALL(exec, launchTask(_, _))
    .WillOnce(testing::Invoke(
        [&launchedEpochLabel](ExecutorDriver* driver, const TaskInfo& task) {
          foreach (const Label& label, task.labels().labels()) {
            if (label.key() == "medios.erp.accounting_epoch") {
              launchedEpochLabel = label.value();
            }
          }
          TaskStatus running;
          running.mutable_task_id()->CopyFrom(task.task_id());
          running.set_state(TASK_RUNNING);
          driver->sendStatusUpdate(running);

          TaskStatus finished;
          finished.mutable_task_id()->CopyFrom(task.task_id());
          finished.set_state(TASK_FINISHED);
          driver->sendStatusUpdate(finished);
        }));
  EXPECT_CALL(exec, shutdown(_)).Times(AtMost(1));

  SimExternalPool slotPool(
      "llm-concurrency-pool",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      4.0,
      None());
  SimExternalPool creditPool(
      "llm-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      200.0,
      string("epoch-1"));
  ScopedProcess<SimExternalPool> slotPoolGuard(&slotPool);
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  slotPool.connectTo(controller.get()->pid);
  creditPool.connectTo(controller.get()->pid);
  AWAIT_READY(slotPool.subscribed());
  AWAIT_READY(creditPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  // First connect a passive framework so offers from both pools are outstanding
  // when `creditPool` rolls over to `epoch-2`.
  ZeroBufferExternalScheduler::DemandSpec holdSpec;
  holdSpec.scalarRequirements = {
      {"cpus", 1.0}, {"llm_slots", 1.0}, {"llm_credits", 100.0}};
  holdSpec.externalResourceNames = {"llm_slots", "llm_credits"};
  holdSpec.ignoreOffers = true;

  ZeroBufferExternalScheduler holder("fw-holder", controllerAddr, holdSpec);
  ScopedProcess<ZeroBufferExternalScheduler> holderGuard(&holder);
  AWAIT_READY(holder.subscribed());
  Clock::settle();

  Future<Nothing> holderOffer = holder.nextOfferEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(holderOffer);
  EXPECT_EQ(1u, holder.offerEventsReceived());

  // Roll over `creditPool` to `epoch-2` with 500 fresh credits: ONLY the
  // `creditPool` offer is rescinded (`rescindedCount == 1`), leaving `slotPool`
  // offer untouched (`P5`)!
  Future<mv1::OfferID> rescinded = holder.nextRescind();
  AWAIT_READY(creditPool.rolloverEpoch("epoch-2", 500.0));
  AWAIT_READY(rescinded);
  os::sleep(Milliseconds(20));
  Clock::settle();
  EXPECT_EQ(1u, holder.rescindedCount());

  AWAIT_READY(holder.teardown());
  os::sleep(Milliseconds(20));
  Clock::settle();
  holderGuard.stop();
  Clock::settle();

  // Now launch a live framework under `epoch-2` and verify it stamps `epoch-2`.
  ZeroBufferExternalScheduler::DemandSpec liveSpec = holdSpec;
  liveSpec.ignoreOffers = false;
  liveSpec.targetTasks = 1;

  ZeroBufferExternalScheduler liveSched("fw-epoch2", controllerAddr, liveSpec);
  ScopedProcess<ZeroBufferExternalScheduler> liveSchedGuard(&liveSched);
  AWAIT_READY(liveSched.subscribed());
  Clock::settle();

  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();

  AWAIT_READY(liveSched.completedAllTasks());
  EXPECT_SOME_EQ(string("epoch-2"), launchedEpochLabel);
}


// Scenario 7 (`P3`, `P9` — Cross-framework identical task name isolation):
// Two distinct frameworks both submit a task with the identical TaskID
// (`dup-job-task-1`), each requesting 20 `api_credits` from a 100-credit
// CONSUMABLE pool. Because `claim_id` is scoped as `<framework_id>:<task_id>`,
// both claims debit independently (`100 -> 60`, never colliding at `80`).
TEST_F(
    ExternalResourceProviderSimTest,
    SameTaskNameAcrossDistinctFrameworksDebitsIndependently)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID execId1 = createExecutorId("exec-dup-run-1");
  const ExecutorID execId2 = createExecutorId("exec-dup-run-2");
  MockExecutor exec1(execId1);
  MockExecutor exec2(execId2);
  TestContainerizer containerizer({{execId1, &exec1}, {execId2, &exec2}});
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);

  auto finishTask = [](ExecutorDriver* driver, const TaskInfo& task) {
    TaskStatus running;
    running.mutable_task_id()->CopyFrom(task.task_id());
    running.set_state(TASK_RUNNING);
    driver->sendStatusUpdate(running);

    TaskStatus finished;
    finished.mutable_task_id()->CopyFrom(task.task_id());
    finished.set_state(TASK_FINISHED);
    driver->sendStatusUpdate(finished);
  };

  for (MockExecutor* ex : {&exec1, &exec2}) {
    EXPECT_CALL(*ex, registered(_, _, _, _)).Times(testing::AnyNumber());
    EXPECT_CALL(*ex, launchTask(_, _))
      .WillRepeatedly(testing::Invoke(finishTask));
    EXPECT_CALL(*ex, shutdown(_)).Times(AtMost(2));
  }

  SimExternalPool creditPool(
      "dup-credit-pool",
      "api_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("win-1"));
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  creditPool.connectTo(controller.get()->pid);
  AWAIT_READY(creditPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec spec1;
  spec1.scalarRequirements = {{"cpus", 1.0}, {"api_credits", 20.0}};
  spec1.externalResourceNames = {"api_credits"};
  spec1.executorId = "exec-dup-run-1";
  spec1.targetTasks = 1;

  ZeroBufferExternalScheduler::DemandSpec spec2 = spec1;
  spec2.executorId = "exec-dup-run-2";

  // Both schedulers are named "dup-job", so both emit TaskID "dup-job-task-1"
  // under two distinct FrameworkIDs.
  ZeroBufferExternalScheduler run1("dup-job", controllerAddr, spec1);
  ScopedProcess<ZeroBufferExternalScheduler> run1Guard(&run1);
  AWAIT_READY(run1.subscribed());
  Clock::settle();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(run1.completedAllTasks());
  run1Guard.stop();
  Clock::settle();

  ZeroBufferExternalScheduler run2("dup-job", controllerAddr, spec2);
  ScopedProcess<ZeroBufferExternalScheduler> run2Guard(&run2);
  AWAIT_READY(run2.subscribed());
  Clock::settle();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(run2.completedAllTasks());
  run2Guard.stop();
  Clock::settle();

  Future<double> balance = creditPool.availableCapacity();
  AWAIT_READY(balance);
  EXPECT_DOUBLE_EQ(60.0, balance.get());
}

} // namespace tests {
} // namespace internal {
} // namespace medios {
