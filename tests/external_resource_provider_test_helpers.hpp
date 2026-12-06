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

#ifndef __TESTS_EXTERNAL_RESOURCE_PROVIDER_TEST_HELPERS_HPP__
#define __TESTS_EXTERNAL_RESOURCE_PROVIDER_TEST_HELPERS_HPP__

#include <atomic>
#include <deque>
#include <map>
#include <mutex>
#include <queue>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include <medios/v1/medios.hpp>
#include <medios/v1/resources.hpp>
#include <medios/v1/resource_provider.hpp>
#include <medios/v1/scheduler.hpp>

#include <process/clock.hpp>
#include <process/defer.hpp>
#include <process/dispatch.hpp>
#include <process/future.hpp>
#include <process/http.hpp>
#include <process/id.hpp>
#include <process/owned.hpp>
#include <process/process.hpp>

#include <stout/base64.hpp>
#include <stout/check.hpp>
#include <stout/duration.hpp>
#include <stout/foreach.hpp>
#include <stout/hashmap.hpp>
#include <stout/json.hpp>
#include <stout/none.hpp>
#include <stout/nothing.hpp>
#include <stout/option.hpp>
#include <stout/os.hpp>
#include <stout/stringify.hpp>
#include <stout/uuid.hpp>

#include "common/protobuf_utils.hpp"
#include "internal/devolve.hpp"
#include "internal/evolve.hpp"
#include "resource_provider/detector.hpp"
#include "resource_provider/external_ledger.hpp"
#include "tests/medios.hpp"

namespace medios {
namespace internal {
namespace tests {
namespace erp_test {

namespace mv1 = ::medios::v1;

using medios::internal::EndpointDetector;
using medios::resource_provider::ExternalConsumableLedger;

inline ExecutorID createExecId(const std::string& value)
{
  ExecutorID id;
  id.set_value(value);
  return id;
}

inline process::http::Headers basicAuthHeaders()
{
  return process::http::Headers{
    {"Authorization",
     "Basic " + base64::encode(
                    DEFAULT_CREDENTIAL.principal() + ":" +
                    DEFAULT_CREDENTIAL.secret())}};
}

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

// Dynamic endpoint detector so simulated external pools can reconnect across
// Controller failovers when `appoint()` updates the leader PID.
class MutableEndpointDetector : public EndpointDetector
{
public:
  explicit MutableEndpointDetector(const process::UPID& controllerPid)
  {
    appoint(controllerPid);
  }

  void appoint(const process::UPID& controllerPid)
  {
    std::lock_guard<std::mutex> lock(mutex_);
    currentUrl_ = process::http::URL(
        "http",
        controllerPid.address.ip,
        controllerPid.address.port,
        controllerPid.id + "/api/v1/resource_provider");

    for (process::Promise<Option<process::http::URL>>& waiter : waiters_) {
      waiter.set(currentUrl_);
    }
    waiters_.clear();
  }

  process::Future<Option<process::http::URL>> detect(
      const Option<process::http::URL>& previous) override
  {
    std::lock_guard<std::mutex> lock(mutex_);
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
  std::mutex mutex_;
  Option<process::http::URL> currentUrl_;
  std::deque<process::Promise<Option<process::http::URL>>> waiters_;
};

// In-process HTTP v1 external pool client speaking `/api/v1/resource_provider`
// and sharing `ExternalConsumableLedger` directly with `medios-external-provider`.
class SimExternalPool : public process::Process<SimExternalPool>
{
public:
  SimExternalPool(
      const std::string& name,
      const std::string& resourceName,
      mv1::ResourceProviderInfo::ExternalInfo::Lifecycle lifecycle,
      double initialCapacity,
      const Option<std::string>& initialEpoch,
      const std::vector<std::pair<std::string, std::string>>&
        requiredNodeAttributes = {})
    : ProcessBase(process::ID::generate("sim-external-pool")),
      resourceName_(resourceName),
      lifecycle_(lifecycle),
      ledger_(initialCapacity, initialEpoch),
      resourceVersion_(id::UUID::random())
  {
    info_.set_type("org.medios.rp.external." + resourceName);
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

  void connectTo(const process::UPID& controllerPid)
  {
    process::dispatch(self(), &Self::_connectTo, controllerPid);
  }

  process::Future<mv1::ResourceProviderID> subscribed()
  {
    return process::dispatch(self(), &Self::_subscribed);
  }

  process::Future<std::string> controllerId()
  {
    return process::dispatch(self(), &Self::_controllerId);
  }

  process::Future<double> availableCapacity()
  {
    return process::dispatch(self(), &Self::_availableCapacity);
  }

  process::Future<double> epochAvailableCapacity(
      const std::string& queryEpoch,
      double gross)
  {
    return process::dispatch(
        self(), &Self::_epochAvailableCapacity, queryEpoch, gross);
  }

  process::Future<size_t> releaseCount()
  {
    return process::dispatch(self(), &Self::_releaseCount);
  }

  process::Future<size_t> unackedOpCount()
  {
    return process::dispatch(self(), &Self::_unackedOpCount);
  }

  process::Future<std::vector<mv1::resource_provider::Event::ApplyOperation>>
  applyHistory()
  {
    return process::dispatch(self(), &Self::_applyHistory);
  }

  process::Future<Nothing> setFailReservations(
      bool fail,
      const std::string& reason = "Simulated quota rejection")
  {
    return process::dispatch(self(), &Self::_setFailReservations, fail, reason);
  }

  process::Future<Nothing> setHoldApply(bool hold)
  {
    return process::dispatch(self(), &Self::_setHoldApply, hold);
  }

  process::Future<Nothing> setIgnoreAcks(bool ignore)
  {
    return process::dispatch(self(), &Self::_setIgnoreAcks, ignore);
  }

  process::Future<mv1::resource_provider::Event::ApplyOperation>
  waitForHeldApply()
  {
    return process::dispatch(self(), &Self::_waitForHeldApply);
  }

  process::Future<mv1::OperationState> processNextHeldApply()
  {
    return process::dispatch(self(), &Self::_processNextHeldApply);
  }

  process::Future<mv1::OperationState> replayApplyEvent(
      const mv1::resource_provider::Event::ApplyOperation& apply)
  {
    return process::dispatch(self(), &Self::_replayApplyEvent, apply);
  }

  process::Future<Nothing> updateCapacity(double newGrossCapacity)
  {
    return process::dispatch(self(), &Self::_updateCapacity, newGrossCapacity);
  }

  process::Future<ExternalConsumableLedger::SettleOutcome> settleClaimWithStatus(
      const std::string& claimId,
      double actualSpent,
      const Option<std::string>& targetEpoch = None())
  {
    return process::dispatch(
        self(), &Self::_settleClaimWithStatus, claimId, actualSpent, targetEpoch);
  }

  process::Future<Nothing> settleClaim(
      const std::string& claimId,
      double actualSpent)
  {
    return settleClaimWithStatus(claimId, actualSpent)
      .then([](const ExternalConsumableLedger::SettleOutcome&) {
        return Nothing();
      });
  }

  process::Future<Nothing> rolloverEpoch(
      const std::string& newEpoch,
      double newGrossCapacity,
      bool sendToController = true)
  {
    return process::dispatch(
        self(),
        &Self::_rolloverEpoch,
        newEpoch,
        newGrossCapacity,
        sendToController);
  }

  process::Future<Nothing> seedUnackedFinishedClaim(
      const id::UUID& opUuid,
      const std::string& claimId,
      double amount,
      const Option<std::string>& frameworkId = None())
  {
    return process::dispatch(
        self(),
        &Self::_seedUnackedFinishedClaim,
        opUuid,
        claimId,
        amount,
        frameworkId);
  }

  process::Future<Nothing> sendUnknownOperationStatus(const mv1::UUID& opUuid)
  {
    return process::dispatch(
        self(), &Self::_sendUnknownOperationStatus, opUuid);
  }

  bool acceptsControllerId(const std::string& candidateControllerId)
  {
    return process::dispatch(
               self(), &Self::_acceptsControllerId, candidateControllerId)
      .get();
  }

protected:
  void finalize() override
  {
    driver_.reset();
  }

private:
  void _connectTo(const process::UPID& controllerPid)
  {
    subscribedPromise_.reset(new process::Promise<mv1::ResourceProviderID>());
    if (detector_ != nullptr) {
      detector_->appoint(controllerPid);
      return;
    }

    const std::string authBasic =
      "Basic " +
      base64::encode(
          DEFAULT_CREDENTIAL.principal() + ":" + DEFAULT_CREDENTIAL.secret());

    detector_ = new MutableEndpointDetector(controllerPid);
    driver_.reset(new mv1::resource_provider::Driver(
        process::Owned<EndpointDetector>(detector_),
        ContentType::PROTOBUF,
        process::defer(self(), &Self::onConnected),
        process::defer(self(), &Self::onDisconnected),
        process::defer(self(), &Self::onEvents, lambda::_1),
        authBasic));
    driver_->start();
  }

  process::Future<mv1::ResourceProviderID> _subscribed()
  {
    if (subscribedPromise_.get() == nullptr) {
      subscribedPromise_.reset(
          new process::Promise<mv1::ResourceProviderID>());
    }
    return subscribedPromise_->future();
  }

  process::Future<std::string> _controllerId()
  {
    return boundControllerId_.getOrElse("");
  }

  double computeAvailable() const
  {
    if (lifecycle_ == mv1::ResourceProviderInfo::ExternalInfo::REUSABLE) {
      return ledger_.grossCapacity();
    }
    return ledger_.available();
  }

  process::Future<double> _availableCapacity()
  {
    return computeAvailable();
  }

  process::Future<double> _epochAvailableCapacity(
      const std::string& queryEpoch,
      double gross)
  {
    if (lifecycle_ == mv1::ResourceProviderInfo::ExternalInfo::REUSABLE) {
      return gross;
    }
    double committed = 0.0;
    for (const auto& kv : ledger_.claims()) {
      if (kv.second.epoch == queryEpoch) {
        committed += kv.second.released ? kv.second.spent : kv.second.reserved;
      }
    }
    return std::max(0.0, gross - committed);
  }

  process::Future<size_t> _releaseCount() { return releaseCount_; }
  process::Future<size_t> _unackedOpCount() { return unackedOps_.size(); }

  process::Future<std::vector<mv1::resource_provider::Event::ApplyOperation>>
  _applyHistory()
  {
    return applyHistory_;
  }

  Nothing _setFailReservations(bool fail, const std::string& reason)
  {
    failReservations_ = fail;
    failReason_ = reason;
    return Nothing();
  }

  Nothing _setHoldApply(bool hold)
  {
    holdApply_ = hold;
    return Nothing();
  }

  Nothing _setIgnoreAcks(bool ignore)
  {
    ignoreAcks_ = ignore;
    return Nothing();
  }

  process::Future<mv1::resource_provider::Event::ApplyOperation>
  _waitForHeldApply()
  {
    if (!heldApplies_.empty()) {
      return heldApplies_.front();
    }
    heldWaiters_.emplace_back();
    return heldWaiters_.back().future();
  }

  process::Future<mv1::OperationState> _processNextHeldApply()
  {
    CHECK(!heldApplies_.empty());
    mv1::resource_provider::Event::ApplyOperation apply = heldApplies_.front();
    heldApplies_.pop_front();
    return executeApply(apply);
  }

  process::Future<mv1::OperationState> _replayApplyEvent(
      const mv1::resource_provider::Event::ApplyOperation& apply)
  {
    return executeApply(apply);
  }

  Nothing _updateCapacity(double newGrossCapacity)
  {
    ledger_.setGrossCapacity(newGrossCapacity);
    resourceVersion_ = id::UUID::random();
    if (isSubscribed_) {
      sendUpdateState();
    }
    return Nothing();
  }

  ExternalConsumableLedger::SettleOutcome _settleClaimWithStatus(
      const std::string& claimId,
      double actualSpent,
      const Option<std::string>& targetEpoch)
  {
    ExternalConsumableLedger::SettleOutcome outcome =
      ledger_.settle(claimId, actualSpent, targetEpoch);
    if (outcome.status == ExternalConsumableLedger::SettleStatus::OK_NEW) {
      resourceVersion_ = id::UUID::random();
      if (isSubscribed_) {
        sendUpdateState();
      }
    }
    return outcome;
  }

  Nothing _rolloverEpoch(
      const std::string& newEpoch,
      double newGrossCapacity,
      bool sendToController)
  {
    ledger_.rollover(newEpoch, newGrossCapacity);
    info_.mutable_external()->set_accounting_epoch(newEpoch);
    resourceVersion_ = id::UUID::random();
    if (sendToController && isSubscribed_) {
      sendUpdateState();
    }
    return Nothing();
  }

  Nothing _seedUnackedFinishedClaim(
      const id::UUID& opUuid,
      const std::string& claimId,
      double amount,
      const Option<std::string>& frameworkId)
  {
    const std::string ep = ledger_.epoch().getOrElse("");
    ledger_.reserve(claimId, ep, amount);

    mv1::Operation op;
    if (frameworkId.isSome()) {
      op.mutable_framework_id()->set_value(frameworkId.get());
    }
    op.mutable_info()->set_type(mv1::Offer::Operation::RESERVE_CONSUMABLE);
    auto* res = op.mutable_info()->mutable_reserve_consumable();
    res->set_claim_id(claimId);
    if (ledger_.epoch().isSome()) {
      res->set_accounting_epoch(ledger_.epoch().get());
    }
    mv1::Resource* slice = res->add_resources();
    slice->set_name(resourceName_);
    slice->set_type(mv1::Value::SCALAR);
    slice->mutable_scalar()->set_value(amount);
    if (info_.has_id()) {
      slice->mutable_provider_id()->CopyFrom(info_.id());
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

  Nothing _sendUnknownOperationStatus(const mv1::UUID& opUuid)
  {
    mv1::resource_provider::Call call;
    call.set_type(mv1::resource_provider::Call::UPDATE_OPERATION_STATUS);
    call.mutable_resource_provider_id()->CopyFrom(info_.id());
    auto* update = call.mutable_update_operation_status();
    update->mutable_operation_uuid()->CopyFrom(opUuid);

    mv1::OperationStatus* unknown = update->mutable_status();
    unknown->set_state(mv1::OPERATION_UNKNOWN);
    unknown->mutable_resource_provider_id()->CopyFrom(info_.id());
    update->mutable_latest_status()->CopyFrom(*unknown);

    driver_->send(call);
    return Nothing();
  }

  bool _acceptsControllerId(const std::string& candidateControllerId)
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

  void onEvents(const std::queue<mv1::resource_provider::Event>& events)
  {
    std::queue<mv1::resource_provider::Event> q = events;
    while (!q.empty()) {
      const mv1::resource_provider::Event& event = q.front();
      switch (event.type()) {
        case mv1::resource_provider::Event::SUBSCRIBED: {
          info_.mutable_id()->CopyFrom(event.subscribed().provider_id());
          if (event.subscribed().has_controller_id()) {
            boundControllerId_ = event.subscribed().controller_id();
          }
          isSubscribed_ = true;

          foreachvalue (mv1::Operation& op, unackedOps_) {
            op.mutable_latest_status()->mutable_resource_provider_id()->CopyFrom(
                info_.id());
            for (int i = 0; i < op.statuses_size(); ++i) {
              op.mutable_statuses(i)->mutable_resource_provider_id()->CopyFrom(
                  info_.id());
            }
            if (op.info().type() == mv1::Offer::Operation::RESERVE_CONSUMABLE) {
              auto* res = op.mutable_info()->mutable_reserve_consumable();
              for (int i = 0; i < res->resources_size(); ++i) {
                res->mutable_resources(i)->mutable_provider_id()->CopyFrom(
                    info_.id());
              }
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
          applyHistory_.push_back(event.apply_operation());
          if (holdApply_) {
            heldApplies_.push_back(event.apply_operation());
            while (!heldWaiters_.empty()) {
              heldWaiters_.front().set(event.apply_operation());
              heldWaiters_.pop_front();
            }
          } else {
            executeApply(event.apply_operation());
          }
          break;
        }

        case mv1::resource_provider::Event::ACKNOWLEDGE_OPERATION_STATUS: {
          if (!ignoreAcks_) {
            Try<id::UUID> opUuid = id::UUID::fromBytes(
                event.acknowledge_operation_status().operation_uuid().value());
            if (opUuid.isSome()) {
              unackedOps_.erase(opUuid.get());
            }
          }
          break;
        }

        case mv1::resource_provider::Event::RECONCILE_OPERATIONS: {
          handleReconcileOperations(event.reconcile_operations());
          break;
        }

        default:
          break;
      }
      q.pop();
    }
  }

  mv1::OperationState executeApply(
      const mv1::resource_provider::Event::ApplyOperation& apply)
  {
    if (apply.has_controller_id() &&
        boundControllerId_.isSome() &&
        apply.controller_id() != boundControllerId_.get()) {
      return mv1::OPERATION_UNKNOWN;
    }

    const mv1::Offer::Operation& opInfo = apply.info();
    const Try<id::UUID> opUuid =
      id::UUID::fromBytes(apply.operation_uuid().value());
    CHECK_SOME(opUuid);

    mv1::OperationState resultState = mv1::OPERATION_FINISHED;
    std::string message;

    if (opInfo.type() == mv1::Offer::Operation::RESERVE_CONSUMABLE) {
      const auto& reserve = opInfo.reserve_consumable();
      const std::string& claimId = reserve.claim_id();
      const std::string opEpoch = reserve.has_accounting_epoch()
        ? reserve.accounting_epoch()
        : std::string("");

      double requested = 0.0;
      foreach (const mv1::Resource& r, reserve.resources()) {
        requested += r.scalar().value();
      }

      if (failReservations_) {
        resultState = mv1::OPERATION_FAILED;
        message = failReason_;
      } else {
        ExternalConsumableLedger::ReserveOutcome outcome =
          ledger_.reserve(claimId, opEpoch, requested);
        switch (outcome.status) {
          case ExternalConsumableLedger::ReserveStatus::COMMITTED_NEW:
            resourceVersion_ = id::UUID::random();
            break;
          case ExternalConsumableLedger::ReserveStatus::COMMITTED_IDEMPOTENT:
            break;
          case ExternalConsumableLedger::ReserveStatus::DROPPED_EPOCH_MISMATCH:
            resultState = mv1::OPERATION_DROPPED;
            message = outcome.message;
            break;
          case ExternalConsumableLedger::ReserveStatus::FAILED_INSUFFICIENT:
            resultState = mv1::OPERATION_FAILED;
            message = outcome.message;
            break;
        }
      }
    } else if (opInfo.type() == mv1::Offer::Operation::RELEASE_CONSUMABLE) {
      const auto& release = opInfo.release_consumable();
      ++releaseCount_;
      const Option<std::string> opEpoch = release.has_accounting_epoch()
        ? Option<std::string>(release.accounting_epoch())
        : None();
      if (ledger_.release(release.claim_id(), opEpoch)) {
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

    if (isSubscribed_) {
      if (resultState == mv1::OPERATION_FINISHED) {
        sendUpdateState();
      }

      mv1::resource_provider::Call statusCall;
      statusCall.set_type(
          mv1::resource_provider::Call::UPDATE_OPERATION_STATUS);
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

    return resultState;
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
      statusCall.set_type(
          mv1::resource_provider::Call::UPDATE_OPERATION_STATUS);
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

  void sendUpdateState()
  {
    CHECK(info_.has_id());

    mv1::resource_provider::Call call;
    call.set_type(mv1::resource_provider::Call::UPDATE_STATE);
    call.mutable_resource_provider_id()->CopyFrom(info_.id());

    auto* update = call.mutable_update_state();
    update->mutable_resource_version_uuid()->set_value(
        resourceVersion_.toBytes());
    if (ledger_.epoch().isSome()) {
      update->set_accounting_epoch(ledger_.epoch().get());
    }

    const double avail = computeAvailable();
    if (avail > 0.0) {
      mv1::Resource* r = update->add_resources();
      r->set_name(resourceName_);
      r->set_type(mv1::Value::SCALAR);
      r->mutable_scalar()->set_value(avail);
      r->mutable_provider_id()->CopyFrom(info_.id());
    }

    foreachvalue (const mv1::Operation& op, unackedOps_) {
      update->add_operations()->CopyFrom(op);
    }

    driver_->send(call);
  }

  mv1::ResourceProviderInfo info_;
  const std::string resourceName_;
  const mv1::ResourceProviderInfo::ExternalInfo::Lifecycle lifecycle_;
  ExternalConsumableLedger ledger_;
  id::UUID resourceVersion_;
  Option<std::string> boundControllerId_;
  bool isSubscribed_ = false;

  bool failReservations_ = false;
  std::string failReason_;
  bool holdApply_ = false;
  bool ignoreAcks_ = false;

  std::deque<mv1::resource_provider::Event::ApplyOperation> heldApplies_;
  std::deque<process::Promise<mv1::resource_provider::Event::ApplyOperation>>
    heldWaiters_;
  std::vector<mv1::resource_provider::Event::ApplyOperation> applyHistory_;
  hashmap<id::UUID, mv1::Operation> unackedOps_;
  size_t releaseCount_ = 0;

  MutableEndpointDetector* detector_ = nullptr;
  process::Owned<mv1::resource_provider::Driver> driver_;
  process::Owned<process::Promise<mv1::ResourceProviderID>> subscribedPromise_;
};

// Zero-cross-event-buffer scheduler (`P2`): inspects each `Event::OFFERS`
// strictly in isolation, launches one task if the single event contains the
// full required compute + external bundle, or declines every offer in the
// event immediately.
class ZeroBufferExternalScheduler
  : public process::Process<ZeroBufferExternalScheduler>
{
public:
  struct DemandSpec
  {
    std::string role = "*";
    std::vector<std::pair<std::string, double>> scalarRequirements;
    std::vector<std::string> externalResourceNames;
    Option<std::string> executorId;
    bool enableExternalCapability = true;
    bool enableGpuCapability = false;
    bool ignoreOffers = false;
    bool retryDropped = true;
    size_t targetTasks = 1;
  };

  ZeroBufferExternalScheduler(
      const std::string& name,
      const std::string& controllerAddress,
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

    for (const std::string& extName : spec.externalResourceNames) {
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

  process::Future<mv1::FrameworkID> subscribed()
  {
    return subscribedPromise_.future();
  }

  process::Future<Nothing> completedAllTasks()
  {
    return completedPromise_.future();
  }

  process::Future<mv1::TaskStatus> nextTerminalOrDroppedStatus()
  {
    return process::dispatch(self(), &Self::_nextTerminalOrDroppedStatus);
  }

  process::Future<Nothing> nextOfferEvent()
  {
    return process::dispatch(self(), &Self::_nextOfferEvent);
  }

  process::Future<mv1::OfferID> nextRescind()
  {
    return process::dispatch(self(), &Self::_nextRescind);
  }

  process::Future<Nothing> teardown()
  {
    return process::dispatch(self(), &Self::_teardown);
  }

  size_t offerEventsReceived() const { return offerEvents_.load(); }
  size_t partialOfferEventsReceived() const { return partialEvents_.load(); }
  size_t rescindedCount() const { return rescindedCount_.load(); }
  size_t finishedCount() const { return finishedCount_.load(); }
  size_t droppedCount() const { return droppedCount_.load(); }
  size_t errorCount() const { return errorCount_.load(); }

  std::string debugSummary() const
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
  process::Future<mv1::TaskStatus> _nextTerminalOrDroppedStatus()
  {
    if (!terminalStatuses_.empty()) {
      mv1::TaskStatus front = terminalStatuses_.front();
      terminalStatuses_.pop_front();
      return front;
    }
    terminalWaiters_.emplace_back();
    return terminalWaiters_.back().future();
  }

  process::Future<Nothing> _nextOfferEvent()
  {
    if (unclaimedOfferEvents_ > 0) {
      --unclaimedOfferEvents_;
      return Nothing();
    }
    offerWaiters_.emplace_back();
    return offerWaiters_.back().future();
  }

  process::Future<mv1::OfferID> _nextRescind()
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

  void onEvents(std::queue<mv1::scheduler::Event> events)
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

    const size_t progressCount = spec_.retryDropped
      ? (inFlightCount_ + finishedCount_.load())
      : launchedCount_;
    if (progressCount >= spec_.targetTasks) {
      declineAll(offersEvent, true);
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

    mv1::Resources combined;
    std::vector<mv1::OfferID> acceptOfferIds;
    acceptOfferIds.push_back(chosenNodeOffer->id());
    combined += chosenNodeOffer->resources();

    std::vector<mv1::OfferID> unusedNodeOffers;
    for (const mv1::Offer& offer : offersEvent.offers()) {
      if (!offer.has_node_id()) {
        combined += offer.resources();
        acceptOfferIds.push_back(offer.id());
      } else if (offer.id() != chosenNodeOffer->id()) {
        unusedNodeOffers.push_back(offer.id());
      }
    }

    mv1::Resources carvedTaskResources;
    bool satisfied = true;
    for (const auto& req : spec_.scalarRequirements) {
      const size_t slash = req.first.find('/');
      const std::string resName = slash == std::string::npos
        ? req.first
        : req.first.substr(slash + 1);
      bool foundKey = false;
      for (const mv1::Resource& r : combined) {
        if (r.name() == resName &&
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

    const std::string taskId = name_ + "-task-" + stringify(++launchedCount_);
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

  void declineAll(
      const mv1::scheduler::Event::Offers& offersEvent,
      bool targetCompleted = false)
  {
    mv1::scheduler::Call declineCall;
    declineCall.set_type(mv1::scheduler::Call::DECLINE);
    declineCall.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
    for (const mv1::Offer& offer : offersEvent.offers()) {
      declineCall.mutable_decline()->add_offer_ids()->CopyFrom(offer.id());
    }
    if (!targetCompleted) {
      declineCall.mutable_decline()->mutable_filters()->set_refuse_seconds(0);
    }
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

  const std::string name_;
  const std::string controllerAddress_;
  const DemandSpec spec_;
  mv1::FrameworkInfo frameworkInfo_;
  process::Owned<mv1::scheduler::Medios> medios_;

  size_t launchedCount_ = 0;
  size_t inFlightCount_ = 0;
  std::atomic<size_t> finishedCount_{0};
  std::atomic<size_t> droppedCount_{0};
  std::atomic<size_t> errorCount_{0};
  std::atomic<size_t> offerEvents_{0};
  std::atomic<size_t> partialEvents_{0};
  std::atomic<size_t> rescindedCount_{0};

  process::Promise<mv1::FrameworkID> subscribedPromise_;
  process::Promise<Nothing> completedPromise_;
  size_t unclaimedOfferEvents_ = 0;
  std::deque<process::Promise<Nothing>> offerWaiters_;
  std::deque<mv1::OfferID> rescindedOffers_;
  std::deque<process::Promise<mv1::OfferID>> rescindWaiters_;
  std::deque<mv1::TaskStatus> terminalStatuses_;
  std::deque<process::Promise<mv1::TaskStatus>> terminalWaiters_;
};

// Programmable HTTP v1 scheduler supporting disjunctive `OfferFilters`,
// explicit `FrameworkID`s, manual `Event::OFFERS` inspection, and `TaskID`
// reuse across terminal task completions.
class ProgrammableExternalScheduler
  : public process::Process<ProgrammableExternalScheduler>
{
public:
  struct Config
  {
    std::string name = "fw";
    std::string role = "*";
    Option<std::string> explicitFrameworkId;
    Option<std::string> executorId;
    bool enableExternal = true;
    bool enableGpu = false;
    std::vector<std::string> externalResourceNames;
    std::vector<std::map<std::string, double>> minAllocatableDisjuncts;
    bool autoHandleOffers = false;
    std::vector<std::tuple<std::string, Option<std::string>, double>>
      taskSliceReqs;
    double refuseSeconds = 0.0;
    size_t maxTasks = 1;
    Option<std::string> fixedTaskId;
  };

  ProgrammableExternalScheduler(
      const std::string& controllerAddress,
      const Config& cfg)
    : ProcessBase(process::ID::generate("prog-ext-sched")),
      controllerAddress_(controllerAddress),
      cfg_(cfg)
  {
    frameworkInfo_.set_user(os::user().get());
    frameworkInfo_.set_name(cfg.name);
    frameworkInfo_.set_principal(DEFAULT_CREDENTIAL.principal());
    if (cfg.explicitFrameworkId.isSome()) {
      frameworkInfo_.mutable_id()->set_value(cfg.explicitFrameworkId.get());
    }
    frameworkInfo_.add_roles(cfg.role);
    frameworkInfo_.add_capabilities()->set_type(
        mv1::FrameworkInfo::Capability::MULTI_ROLE);
    frameworkInfo_.add_capabilities()->set_type(
        mv1::FrameworkInfo::Capability::PARTITION_AWARE);
    frameworkInfo_.add_capabilities()->set_type(
        mv1::FrameworkInfo::Capability::RESERVATION_REFINEMENT);
    if (cfg.enableExternal) {
      frameworkInfo_.add_capabilities()->set_type(
          mv1::FrameworkInfo::Capability::EXTERNAL_RESOURCES);
    }
    if (cfg.enableGpu) {
      frameworkInfo_.add_capabilities()->set_type(
          mv1::FrameworkInfo::Capability::GPU_RESOURCES);
    }

    for (const std::string& extName : cfg.externalResourceNames) {
      frameworkInfo_.add_external_resource_names(extName);
    }

    if (!cfg.minAllocatableDisjuncts.empty()) {
      mv1::OfferFilters filters;
      for (const auto& disjunct : cfg.minAllocatableDisjuncts) {
        auto* rq =
          filters.mutable_min_allocatable_resources()->add_quantities();
        for (const auto& kv : disjunct) {
          mv1::Value::Scalar s;
          s.set_value(kv.second);
          (*rq->mutable_quantities())[kv.first] = s;
        }
      }
      (*frameworkInfo_.mutable_offer_filters())[cfg.role] = filters;
    }
  }

  process::Future<mv1::FrameworkID> subscribed()
  {
    return subscribedPromise_.future();
  }

  process::Future<mv1::scheduler::Event::Offers> nextOffersEvent()
  {
    return process::dispatch(self(), &Self::_nextOffersEvent);
  }

  process::Future<mv1::OfferID> nextRescind()
  {
    return process::dispatch(self(), &Self::_nextRescind);
  }

  process::Future<mv1::TaskStatus> nextStatus()
  {
    return process::dispatch(self(), &Self::_nextStatus);
  }

  process::Future<Nothing> sendAcceptTask(
      const std::vector<mv1::OfferID>& offerIds,
      const mv1::NodeID& nodeId,
      const std::string& taskId,
      const mv1::Resources& taskResources,
      double refuseSeconds = 0.0)
  {
    return process::dispatch(
        self(),
        &Self::_sendAcceptTask,
        offerIds,
        nodeId,
        taskId,
        taskResources,
        refuseSeconds);
  }

  process::Future<Nothing> sendAcceptTaskWithExecutor(
      const std::vector<mv1::OfferID>& offerIds,
      const mv1::NodeID& nodeId,
      const std::string& taskId,
      const mv1::Resources& taskResources,
      const std::string& executorId,
      const mv1::Resources& executorResources,
      double refuseSeconds = 0.0)
  {
    return process::dispatch(
        self(),
        &Self::_sendAcceptTaskWithExecutor,
        offerIds,
        nodeId,
        taskId,
        taskResources,
        executorId,
        executorResources,
        refuseSeconds);
  }

  process::Future<Nothing> sendDecline(
      const std::vector<mv1::OfferID>& offerIds,
      double refuseSeconds = 0.0)
  {
    return process::dispatch(
        self(), &Self::_sendDecline, offerIds, refuseSeconds);
  }

  process::Future<Nothing> setMaxTasks(size_t maxTasks)
  {
    return process::dispatch(self(), &Self::_setMaxTasks, maxTasks);
  }

  process::Future<Nothing> sendSuppress()
  {
    return process::dispatch(self(), &Self::_sendSuppress);
  }

  process::Future<Nothing> sendRevive()
  {
    return process::dispatch(self(), &Self::_sendRevive);
  }

  size_t offerEventsCount() const { return offerEventsCount_.load(); }
  size_t tasksLaunchedCount() const { return launchedCount_.load(); }
  size_t tasksRunningCount() const { return runningCount_.load(); }
  size_t rescindsCount() const { return rescindsCount_.load(); }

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
  process::Future<mv1::scheduler::Event::Offers> _nextOffersEvent()
  {
    if (!unclaimedOffers_.empty()) {
      auto front = unclaimedOffers_.front();
      unclaimedOffers_.pop_front();
      return front;
    }
    offerWaiters_.emplace_back();
    return offerWaiters_.back().future();
  }

  process::Future<mv1::OfferID> _nextRescind()
  {
    if (!unclaimedRescinds_.empty()) {
      auto front = unclaimedRescinds_.front();
      unclaimedRescinds_.pop_front();
      return front;
    }
    rescindWaiters_.emplace_back();
    return rescindWaiters_.back().future();
  }

  process::Future<mv1::TaskStatus> _nextStatus()
  {
    if (!unclaimedStatuses_.empty()) {
      auto front = unclaimedStatuses_.front();
      unclaimedStatuses_.pop_front();
      return front;
    }
    statusWaiters_.emplace_back();
    return statusWaiters_.back().future();
  }

  Nothing _sendAcceptTask(
      const std::vector<mv1::OfferID>& offerIds,
      const mv1::NodeID& nodeId,
      const std::string& taskId,
      const mv1::Resources& taskResources,
      double refuseSeconds)
  {
    mv1::TaskInfo task;
    task.set_name(taskId);
    task.mutable_task_id()->set_value(taskId);
    task.mutable_node_id()->CopyFrom(nodeId);
    task.set_principal("run:" + cfg_.name);
    task.mutable_resources()->CopyFrom(
        static_cast<const google::protobuf::RepeatedPtrField<mv1::Resource>&>(
            taskResources));

    mv1::ExecutorInfo* execInfo = task.mutable_executor();
    execInfo->CopyFrom(evolve(DEFAULT_EXECUTOR_INFO));
    execInfo->mutable_executor_id()->set_value(
        cfg_.executorId.getOrElse("exec-" + cfg_.name));
    execInfo->mutable_framework_id()->CopyFrom(frameworkInfo_.id());

    mv1::scheduler::Call call;
    call.set_type(mv1::scheduler::Call::ACCEPT);
    call.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
    auto* accept = call.mutable_accept();
    for (const mv1::OfferID& id : offerIds) {
      accept->add_offer_ids()->CopyFrom(id);
    }
    mv1::Offer::Operation* op = accept->add_operations();
    op->set_type(mv1::Offer::Operation::LAUNCH);
    op->mutable_launch()->add_task_infos()->CopyFrom(task);
    call.mutable_accept()->mutable_filters()->set_refuse_seconds(refuseSeconds);
    ++launchedCount_;
    medios_->send(call);
    return Nothing();
  }

  Nothing _sendAcceptTaskWithExecutor(
      const std::vector<mv1::OfferID>& offerIds,
      const mv1::NodeID& nodeId,
      const std::string& taskId,
      const mv1::Resources& taskResources,
      const std::string& executorId,
      const mv1::Resources& executorResources,
      double refuseSeconds)
  {
    mv1::TaskInfo task;
    task.set_name(taskId);
    task.mutable_task_id()->set_value(taskId);
    task.mutable_node_id()->CopyFrom(nodeId);
    task.set_principal("run:" + cfg_.name);
    task.mutable_resources()->CopyFrom(
        static_cast<const google::protobuf::RepeatedPtrField<mv1::Resource>&>(
            taskResources));

    mv1::ExecutorInfo* execInfo = task.mutable_executor();
    execInfo->CopyFrom(evolve(DEFAULT_EXECUTOR_INFO));
    execInfo->mutable_executor_id()->set_value(executorId);
    execInfo->mutable_framework_id()->CopyFrom(frameworkInfo_.id());
    execInfo->mutable_resources()->CopyFrom(
        static_cast<const google::protobuf::RepeatedPtrField<mv1::Resource>&>(
            executorResources));

    mv1::scheduler::Call call;
    call.set_type(mv1::scheduler::Call::ACCEPT);
    call.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
    auto* accept = call.mutable_accept();
    for (const mv1::OfferID& id : offerIds) {
      accept->add_offer_ids()->CopyFrom(id);
    }
    mv1::Offer::Operation* op = accept->add_operations();
    op->set_type(mv1::Offer::Operation::LAUNCH);
    op->mutable_launch()->add_task_infos()->CopyFrom(task);
    accept->mutable_filters()->set_refuse_seconds(refuseSeconds);
    ++launchedCount_;
    medios_->send(call);
    return Nothing();
  }

  Nothing _sendDecline(
      const std::vector<mv1::OfferID>& offerIds,
      double refuseSeconds)
  {
    if (offerIds.empty()) {
      return Nothing();
    }
    mv1::scheduler::Call call;
    call.set_type(mv1::scheduler::Call::DECLINE);
    call.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
    for (const mv1::OfferID& id : offerIds) {
      call.mutable_decline()->add_offer_ids()->CopyFrom(id);
    }
    call.mutable_decline()->mutable_filters()->set_refuse_seconds(refuseSeconds);
    medios_->send(call);
    return Nothing();
  }

  Nothing _setMaxTasks(size_t maxTasks)
  {
    cfg_.maxTasks = maxTasks;
    return Nothing();
  }

  Nothing _sendSuppress()
  {
    mv1::scheduler::Call call;
    call.set_type(mv1::scheduler::Call::SUPPRESS);
    call.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
    medios_->send(call);
    return Nothing();
  }

  Nothing _sendRevive()
  {
    mv1::scheduler::Call call;
    call.set_type(mv1::scheduler::Call::REVIVE);
    call.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
    medios_->send(call);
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

  void onEvents(std::queue<mv1::scheduler::Event> events)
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
          ++offerEventsCount_;
          if (cfg_.autoHandleOffers) {
            autoHandleSingleEvent(event.offers());
          } else if (!offerWaiters_.empty()) {
            offerWaiters_.front().set(event.offers());
            offerWaiters_.pop_front();
          } else {
            unclaimedOffers_.push_back(event.offers());
          }
          break;
        }
        case mv1::scheduler::Event::RESCIND: {
          ++rescindsCount_;
          const mv1::OfferID& id = event.rescind().offer_id();
          if (!rescindWaiters_.empty()) {
            rescindWaiters_.front().set(id);
            rescindWaiters_.pop_front();
          } else {
            unclaimedRescinds_.push_back(id);
          }
          break;
        }
        case mv1::scheduler::Event::UPDATE: {
          const mv1::TaskStatus& st = event.update().status();
          if (st.has_uuid()) {
            mv1::scheduler::Call ack;
            ack.set_type(mv1::scheduler::Call::ACKNOWLEDGE);
            ack.mutable_framework_id()->CopyFrom(frameworkInfo_.id());
            ack.mutable_acknowledge()->mutable_node_id()->CopyFrom(
                st.node_id());
            ack.mutable_acknowledge()->mutable_task_id()->CopyFrom(
                st.task_id());
            ack.mutable_acknowledge()->set_uuid(st.uuid());
            medios_->send(ack);
          }
          if (st.state() == mv1::TASK_RUNNING) {
            ++runningCount_;
          }
          if (!statusWaiters_.empty()) {
            statusWaiters_.front().set(st);
            statusWaiters_.pop_front();
          } else {
            unclaimedStatuses_.push_back(st);
          }
          break;
        }
        default:
          break;
      }
    }
  }

  void autoHandleSingleEvent(const mv1::scheduler::Event::Offers& offersEvent)
  {
    std::vector<mv1::OfferID> allOfferIds;
    for (const mv1::Offer& o : offersEvent.offers()) {
      allOfferIds.push_back(o.id());
    }

    if (launchedCount_.load() >= cfg_.maxTasks) {
      _sendDecline(allOfferIds, cfg_.refuseSeconds);
      return;
    }

    const mv1::Offer* nodeOffer = nullptr;
    for (const mv1::Offer& o : offersEvent.offers()) {
      if (o.has_node_id()) {
        nodeOffer = &o;
        break;
      }
    }
    if (nodeOffer == nullptr) {
      _sendDecline(allOfferIds, cfg_.refuseSeconds);
      return;
    }

    mv1::Resources combined;
    std::vector<mv1::OfferID> acceptIds;
    std::vector<mv1::OfferID> unusedIds;
    acceptIds.push_back(nodeOffer->id());
    combined += nodeOffer->resources();

    for (const mv1::Offer& o : offersEvent.offers()) {
      if (!o.has_node_id()) {
        bool neededPool = false;
        for (const mv1::Resource& r : o.resources()) {
          for (const auto& req : cfg_.taskSliceReqs) {
            const std::string& reqName = std::get<0>(req);
            const Option<std::string>& reqPid = std::get<1>(req);
            if (r.name() == reqName &&
                (reqPid.isNone() ||
                 (r.has_provider_id() &&
                  r.provider_id().value() == reqPid.get()))) {
              neededPool = true;
            }
          }
        }
        if (neededPool) {
          combined += o.resources();
          acceptIds.push_back(o.id());
        } else {
          unusedIds.push_back(o.id());
        }
      } else if (o.id() != nodeOffer->id()) {
        unusedIds.push_back(o.id());
      }
    }

    mv1::Resources carved;
    bool ok = true;
    for (const auto& req : cfg_.taskSliceReqs) {
      const std::string& reqName = std::get<0>(req);
      const Option<std::string>& reqPid = std::get<1>(req);
      const double amount = std::get<2>(req);
      bool matched = false;
      for (const mv1::Resource& r : combined) {
        const bool pidOk = reqPid.isNone()
          ? (!r.has_provider_id() || cfg_.enableExternal)
          : (r.has_provider_id() && r.provider_id().value() == reqPid.get());
        if (r.name() == reqName &&
            pidOk &&
            r.type() == mv1::Value::SCALAR &&
            r.scalar().value() + 1e-9 >= amount) {
          mv1::Resource slice = r;
          slice.mutable_scalar()->set_value(amount);
          carved += slice;
          matched = true;
          break;
        }
      }
      if (!matched) {
        ok = false;
        break;
      }
    }

    if (!ok) {
      _sendDecline(allOfferIds, cfg_.refuseSeconds);
      return;
    }

    const size_t seq = launchedCount_.load() + 1;
    const std::string tid =
      cfg_.fixedTaskId.getOrElse(cfg_.name + "-task-" + stringify(seq));
    _sendAcceptTask(
        acceptIds, nodeOffer->node_id(), tid, carved, cfg_.refuseSeconds);
    _sendDecline(unusedIds, cfg_.refuseSeconds);
  }

  const std::string controllerAddress_;
  Config cfg_;
  mv1::FrameworkInfo frameworkInfo_;
  process::Owned<mv1::scheduler::Medios> medios_;
  process::Promise<mv1::FrameworkID> subscribedPromise_;

  std::atomic<size_t> offerEventsCount_{0};
  std::atomic<size_t> launchedCount_{0};
  std::atomic<size_t> runningCount_{0};
  std::atomic<size_t> rescindsCount_{0};

  std::deque<mv1::scheduler::Event::Offers> unclaimedOffers_;
  std::deque<process::Promise<mv1::scheduler::Event::Offers>> offerWaiters_;
  std::deque<mv1::OfferID> unclaimedRescinds_;
  std::deque<process::Promise<mv1::OfferID>> rescindWaiters_;
  std::deque<mv1::TaskStatus> unclaimedStatuses_;
  std::deque<process::Promise<mv1::TaskStatus>> statusWaiters_;
};

} // namespace erp_test {
} // namespace tests {
} // namespace internal {
} // namespace medios {

#endif // __TESTS_EXTERNAL_RESOURCE_PROVIDER_TEST_HELPERS_HPP__
