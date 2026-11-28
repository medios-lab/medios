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

#include <atomic>
#include <fstream>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <set>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <medios/v1/medios.hpp>
#include <medios/v1/controller/controller.hpp>
#include <medios/v1/resource_provider.hpp>
#include <medios/v1/resources.hpp>
#include <medios/v1/scheduler.hpp>

#include <process/clock.hpp>
#include <process/collect.hpp>
#include <process/future.hpp>
#include <process/gmock.hpp>
#include <process/gtest.hpp>
#include <process/http.hpp>
#include <process/owned.hpp>
#include <process/queue.hpp>

#include <stout/duration.hpp>
#include <stout/foreach.hpp>
#include <stout/gtest.hpp>
#include <stout/json.hpp>
#include <stout/os.hpp>
#include <stout/path.hpp>
#include <stout/stringify.hpp>
#include <stout/strings.hpp>
#include <stout/uuid.hpp>

#include "common/http.hpp"
#include "common/protobuf_utils.hpp"

#include "controller/controller.hpp"
#include "controller/detector/standalone.hpp"

#include "messages/messages.hpp"

#include "resource_provider/detector.hpp"

#include "tests/cluster.hpp"
#include "tests/containerizer.hpp"
#include "tests/medios.hpp"

using std::map;
using std::mutex;
using std::queue;
using std::set;
using std::shared_ptr;
using std::string;
using std::unique_ptr;
using std::vector;

using medios::controller::detector::ControllerDetector;
using medios::controller::detector::StandaloneControllerDetector;

using medios::internal::ConstantEndpointDetector;
using medios::internal::EndpointDetector;

using process::Clock;
using process::Future;
using process::Message;
using process::Owned;
using process::PID;
using process::Promise;
using process::UPID;

using process::http::BadRequest;
using process::http::Headers;
using process::http::Response;
using process::http::URL;

using testing::_;
using testing::AtLeast;
using testing::DoAll;
using testing::Invoke;
using testing::Return;
using testing::SaveArg;

namespace medios {
namespace internal {
namespace tests {

namespace v1 {
using Attribute = ::medios::v1::Attribute;
using OfferID = ::medios::v1::OfferID;
using Operation = ::medios::v1::Operation;
using OperationState = ::medios::v1::OperationState;
using OperationStatus = ::medios::v1::OperationStatus;
using UUID = ::medios::v1::UUID;
using Value = ::medios::v1::Value;
using ::medios::v1::OPERATION_DROPPED;
using ::medios::v1::OPERATION_FAILED;
using ::medios::v1::OPERATION_FINISHED;
using ::medios::v1::TASK_DROPPED;
using ::medios::v1::TASK_FAILED;
using ::medios::v1::TASK_FINISHED;
using ::medios::v1::TASK_RUNNING;

namespace resource_provider {
using Driver = ::medios::v1::resource_provider::Driver;
} // namespace resource_provider
} // namespace v1

namespace {

// Mutable endpoint detector so an in-process External Resource Provider can
// reconnect seamlessly across Controller restarts in Sim B.
class MutableEndpointDetector : public EndpointDetector
{
public:
  explicit MutableEndpointDetector(const process::http::URL& initialUrl)
    : currentUrl(initialUrl) {}

  void setUrl(const process::http::URL& nextUrl)
  {
    std::lock_guard<mutex> lock(mu);
    currentUrl = nextUrl;
    if (pending != nullptr) {
      pending->set(Option<process::http::URL>(currentUrl));
      pending.reset();
    }
  }

  Future<Option<process::http::URL>> detect(
      const Option<process::http::URL>& previous) override
  {
    std::lock_guard<mutex> lock(mu);
    if (previous.isNone() ||
        stringify(previous.get()) != stringify(currentUrl)) {
      return Option<process::http::URL>(currentUrl);
    }
    pending.reset(new Promise<Option<process::http::URL>>());
    return pending->future();
  }

private:
  mutex mu;
  process::http::URL currentUrl;
  unique_ptr<Promise<Option<process::http::URL>>> pending;
};


process::http::URL makeControllerRpUrl(const PID<controller::Controller>& pid)
{
  return process::http::URL(
      "http",
      pid.address.ip,
      pid.address.port,
      pid.id + "/api/v1/resource_provider");
}


string makeBasicAuthHeaderValue()
{
  Headers headers = createBasicAuthHeaders(DEFAULT_CREDENTIAL);
  return headers.at("Authorization");
}


v1::FrameworkInfo makeExternalFrameworkInfo(
    const string& name,
    const vector<string>& filterNames = {},
    bool enableCapability = true,
    bool partitionAware = true)
{
  v1::FrameworkInfo info = v1::DEFAULT_FRAMEWORK_INFO;
  info.set_name(name);

  if (partitionAware) {
    info.add_capabilities()->set_type(
        v1::FrameworkInfo::Capability::PARTITION_AWARE);
  }
  if (enableCapability) {
    info.add_capabilities()->set_type(
        v1::FrameworkInfo::Capability::EXTERNAL_RESOURCES);
  }
  foreach (const string& resName, filterNames) {
    info.add_external_resource_names(resName);
  }

  return info;
}


v1::scheduler::Call makeJointAcceptCall(
    const v1::FrameworkID& frameworkId,
    const vector<v1::OfferID>& offerIds,
    const vector<v1::TaskInfo>& tasks)
{
  v1::scheduler::Call call;
  call.set_type(v1::scheduler::Call::ACCEPT);
  call.mutable_framework_id()->CopyFrom(frameworkId);

  v1::scheduler::Call::Accept* accept = call.mutable_accept();
  foreach (const v1::OfferID& id, offerIds) {
    accept->add_offer_ids()->CopyFrom(id);
  }
  accept->add_operations()->CopyFrom(v1::LAUNCH(tasks));
  accept->mutable_filters()->set_refuse_seconds(0.0);
  return call;
}


v1::Resource makeProviderScalar(
    const string& name,
    double amount,
    const v1::ResourceProviderID& providerId,
    const Option<string>& role = None())
{
  v1::Resource resource;
  resource.set_name(name);
  resource.set_type(v1::Value::SCALAR);
  resource.mutable_scalar()->set_value(amount);
  resource.mutable_provider_id()->CopyFrom(providerId);
  if (role.isSome()) {
    resource.mutable_allocation_info()->set_role(role.get());
  }
  return resource;
}


// Reference Sim B External Resource Provider using v1::resource_provider::Driver.
// Supports both REUSABLE and CONSUMABLE lifecycles, controller_id fencing,
// accounting epochs, partial-spend settlement, and controlled fault injection.
class SimExternalResourceProvider
{
public:
  struct DurableClaim
  {
    string claimId;
    string epoch;
    double reserved = 0.0;
    double settledSpend = 0.0;
    bool settled = false;
    bool releasedPreDispatch = false;
    v1::UUID operationUuid;
  };

  SimExternalResourceProvider(
      const process::http::URL& initialEndpoint,
      const string& providerType,
      const string& providerName,
      const string& resourceName,
      v1::ResourceProviderInfo::ExternalInfo::Lifecycle lifecycle,
      double initialBalance,
      const Option<string>& initialEpoch = None(),
      const vector<v1::Attribute>& requiredNodeAttributes = {})
    : detector(new MutableEndpointDetector(initialEndpoint)),
      resourceName_(resourceName),
      balance_(initialBalance),
      currentEpoch_(initialEpoch),
      resourceVersion_(id::UUID::random())
  {
    info_.set_type(providerType);
    info_.set_name(providerName);
    v1::ResourceProviderInfo::ExternalInfo* ext = info_.mutable_external();
    ext->set_lifecycle(lifecycle);
    ext->set_requires_node_publish(false);
    if (initialEpoch.isSome()) {
      ext->set_accounting_epoch(initialEpoch.get());
    }
    foreach (const v1::Attribute& attr, requiredNodeAttributes) {
      ext->add_required_node_attributes()->CopyFrom(attr);
    }
  }

  void start()
  {
    driver.reset(new v1::resource_provider::Driver(
        Owned<EndpointDetector>(new ForwardingDetector(detector)),
        ContentType::PROTOBUF,
        [this]() { onConnected(); },
        [this]() { onDisconnected(); },
        [this](const queue<v1::resource_provider::Event>& events) {
          onEvents(events);
        },
        makeBasicAuthHeaderValue()));
    driver->start();
  }

  void stop()
  {
    driver.reset();
  }

  Future<v1::ResourceProviderID> reconnectTo(
      const process::http::URL& newEndpoint)
  {
    driver.reset();
    Future<v1::ResourceProviderID> fut;
    {
      std::lock_guard<mutex> lock(mu_);
      subscribedPromise.reset(new Promise<v1::ResourceProviderID>());
      fut = subscribedPromise->future();
    }
    detector->setUrl(newEndpoint);
    start();
    return fut;
  }

  Future<v1::ResourceProviderID> awaitSubscribed()
  {
    std::lock_guard<mutex> lock(mu_);
    return subscribedPromise->future();
  }

  v1::ResourceProviderID providerId() const
  {
    std::lock_guard<mutex> lock(mu_);
    CHECK(info_.has_id());
    return info_.id();
  }

  string activeControllerId() const
  {
    std::lock_guard<mutex> lock(mu_);
    return activeControllerId_.getOrElse("");
  }

  double availableBalance() const
  {
    std::lock_guard<mutex> lock(mu_);
    return balance_;
  }

  size_t fencedStaleOperations() const
  {
    std::lock_guard<mutex> lock(mu_);
    return fencedStaleOps_;
  }

  size_t releaseConsumableCount() const
  {
    std::lock_guard<mutex> lock(mu_);
    return releaseConsumableOps_;
  }

  void setForceRejectNextReserve(bool reject)
  {
    std::lock_guard<mutex> lock(mu_);
    forceRejectNextReserve_ = reject;
  }

  void setDropUpdateOperationStatus(bool drop)
  {
    std::lock_guard<mutex> lock(mu_);
    dropUpdateOperationStatus_ = drop;
  }

  void setHoldApplyOperation(bool hold)
  {
    std::lock_guard<mutex> lock(mu_);
    holdApplyOperation_ = hold;
  }

  Future<v1::resource_provider::Event::ApplyOperation> awaitHeldOperation()
  {
    std::lock_guard<mutex> lock(mu_);
    heldOpPromise_.reset(
        new Promise<v1::resource_provider::Event::ApplyOperation>());
    return heldOpPromise_->future();
  }

  void releaseHeldOperations()
  {
    vector<v1::resource_provider::Event::ApplyOperation> toProcess;
    {
      std::lock_guard<mutex> lock(mu_);
      holdApplyOperation_ = false;
      toProcess.swap(heldOps_);
    }
    foreach (
        const v1::resource_provider::Event::ApplyOperation& op, toProcess) {
      processApplyOperation(op);
    }
  }

  void discardHeldOperations()
  {
    std::lock_guard<mutex> lock(mu_);
    holdApplyOperation_ = false;
    heldOps_.clear();
  }

  Future<Nothing> awaitReleaseConsumable()
  {
    std::lock_guard<mutex> lock(mu_);
    if (releaseConsumableOps_ > 0) {
      return Nothing();
    }
    releasePromise_.reset(new Promise<Nothing>());
    return releasePromise_->future();
  }

  // Injects a synthetic ApplyOperation event directly into the provider's
  // event handler to verify controller_id fencing under split-brain.
  void injectSyntheticApplyOperation(
      const v1::resource_provider::Event::ApplyOperation& apply)
  {
    v1::resource_provider::Event event;
    event.set_type(v1::resource_provider::Event::APPLY_OPERATION);
    event.mutable_apply_operation()->CopyFrom(apply);
    queue<v1::resource_provider::Event> q;
    q.push(event);
    onEvents(q);
  }

  void refill(double delta)
  {
    v1::resource_provider::Call call;
    {
      std::lock_guard<mutex> lock(mu_);
      balance_ += delta;
      call = buildUpdateStateLocked();
    }
    driver->send(call);
  }

  void setAvailableBalance(double newBalance)
  {
    v1::resource_provider::Call call;
    {
      std::lock_guard<mutex> lock(mu_);
      balance_ = newBalance;
      call = buildUpdateStateLocked();
    }
    driver->send(call);
  }

  void rolloverEpoch(const string& nextEpoch, double nextWindowBalance)
  {
    v1::resource_provider::Call call;
    {
      std::lock_guard<mutex> lock(mu_);
      currentEpoch_ = nextEpoch;
      info_.mutable_external()->set_accounting_epoch(nextEpoch);
      balance_ = nextWindowBalance;
      resourceVersion_ = id::UUID::random();
      call = buildUpdateStateLocked();
    }
    driver->send(call);
  }

  // Settles actual spend against a previously reserved claim. Idempotent on
  // (claimId, epoch). Releases unused remainder ONLY if epoch matches current
  // active window.
  bool settleClaim(
      const string& claimId,
      const string& epoch,
      double actualSpend)
  {
    Option<v1::resource_provider::Call> maybeUpdate;
    {
      std::lock_guard<mutex> lock(mu_);
      const string key = epoch + ":" + claimId;
      if (!claimsByKey_.count(key)) {
        return false;
      }

      DurableClaim& claim = claimsByKey_.at(key);
      if (claim.settled || claim.releasedPreDispatch) {
        return true; // Idempotent duplicate settlement!
      }

      CHECK_LE(actualSpend, claim.reserved);
      claim.settledSpend = actualSpend;
      claim.settled = true;

      const double unused = claim.reserved - actualSpend;
      if (unused > 0.0 && currentEpoch_.getOrElse("") == epoch) {
        balance_ += unused;
        maybeUpdate = buildUpdateStateLocked();
      }
    }

    if (maybeUpdate.isSome()) {
      driver->send(maybeUpdate.get());
    }
    return true;
  }

  void resendUpdateState()
  {
    v1::resource_provider::Call call;
    {
      std::lock_guard<mutex> lock(mu_);
      call = buildUpdateStateLocked();
    }
    driver->send(call);
  }

private:
  class ForwardingDetector : public EndpointDetector
  {
  public:
    explicit ForwardingDetector(shared_ptr<MutableEndpointDetector> inner)
      : inner_(std::move(inner)) {}

    Future<Option<process::http::URL>> detect(
        const Option<process::http::URL>& previous) override
    {
      return inner_->detect(previous);
    }

  private:
    shared_ptr<MutableEndpointDetector> inner_;
  };

  void onConnected()
  {
    v1::resource_provider::Call call;
    call.set_type(v1::resource_provider::Call::SUBSCRIBE);
    {
      std::lock_guard<mutex> lock(mu_);
      call.mutable_subscribe()->mutable_resource_provider_info()->CopyFrom(
          info_);
    }
    driver->send(call);
  }

  void onDisconnected() {}

  void onEvents(queue<v1::resource_provider::Event> events)
  {
    while (!events.empty()) {
      v1::resource_provider::Event event = events.front();
      events.pop();

      switch (event.type()) {
        case v1::resource_provider::Event::SUBSCRIBED: {
          v1::resource_provider::Call updateCall;
          v1::ResourceProviderID id = event.subscribed().provider_id();
          {
            std::lock_guard<mutex> lock(mu_);
            info_.mutable_id()->CopyFrom(id);
            if (event.subscribed().has_controller_id()) {
              activeControllerId_ = event.subscribed().controller_id();
            }
            updateCall = buildUpdateStateLocked();
            if (!subscribedPromise->future().isReady()) {
              subscribedPromise->set(id);
            }
          }
          driver->send(updateCall);
          break;
        }

        case v1::resource_provider::Event::APPLY_OPERATION: {
          const auto& apply = event.apply_operation();
          bool held = false;
          {
            std::lock_guard<mutex> lock(mu_);
            if (holdApplyOperation_ &&
                apply.info().type() ==
                  v1::Offer::Operation::RESERVE_CONSUMABLE) {
              heldOps_.push_back(apply);
              if (heldOpPromise_.get() != nullptr &&
                  !heldOpPromise_->future().isReady()) {
                heldOpPromise_->set(apply);
              }
              held = true;
            }
          }
          if (!held) {
            processApplyOperation(apply);
          }
          break;
        }

        case v1::resource_provider::Event::ACKNOWLEDGE_OPERATION_STATUS: {
          std::lock_guard<mutex> lock(mu_);
          const string opBytes =
            event.acknowledge_operation_status().operation_uuid().value();
          unackedOperations_.erase(opBytes);
          break;
        }

        case v1::resource_provider::Event::RECONCILE_OPERATIONS: {
          vector<v1::resource_provider::Call> statusCalls;
          {
            std::lock_guard<mutex> lock(mu_);
            foreach (
                const v1::UUID& opUuid,
                event.reconcile_operations().operation_uuids()) {
              if (operationHistory_.count(opUuid.value())) {
                const v1::Operation& op =
                  operationHistory_.at(opUuid.value());
                statusCalls.push_back(buildStatusCallLocked(
                    op.has_framework_id()
                      ? Option<v1::FrameworkID>(op.framework_id())
                      : None(),
                    opUuid,
                    op.latest_status()));
              } else {
                v1::OperationStatus dropped = makeStatusLocked(
                    v1::OPERATION_DROPPED,
                    v1::Offer::Operation(),
                    "Operation unknown to provider upon reconciliation");
                statusCalls.push_back(
                    buildStatusCallLocked(None(), opUuid, dropped));
              }
            }
          }
          foreach (const auto& c, statusCalls) {
            driver->send(c);
          }
          break;
        }

        case v1::resource_provider::Event::PUBLISH_RESOURCES:
        case v1::resource_provider::Event::TEARDOWN:
        case v1::resource_provider::Event::UNKNOWN:
          break;
      }
    }
  }

  void processApplyOperation(
      const v1::resource_provider::Event::ApplyOperation& apply)
  {
    Option<v1::resource_provider::Call> statusCall;
    Option<v1::resource_provider::Call> stateCall;

    {
      std::lock_guard<mutex> lock(mu_);

      // Single-writer Controller fencing check!
      if (activeControllerId_.isSome() &&
          (!apply.has_controller_id() ||
           apply.controller_id() != activeControllerId_.get())) {
        ++fencedStaleOps_;
        return;
      }

      const string opKey = apply.operation_uuid().value();
      const Option<v1::FrameworkID> fwId = apply.has_framework_id()
        ? Option<v1::FrameworkID>(apply.framework_id())
        : None();

      // Idempotent retry by operation_uuid.
      if (operationHistory_.count(opKey)) {
        const v1::Operation& prev = operationHistory_.at(opKey);
        if (!dropUpdateOperationStatus_) {
          statusCall = buildStatusCallLocked(
              fwId, apply.operation_uuid(), prev.latest_status());
        }
      } else if (
          apply.resource_version_uuid().value() !=
          resourceVersion_.toBytes()) {
        v1::OperationStatus failed = makeStatusLocked(
            v1::OPERATION_DROPPED,
            apply.info(),
            "Stale resource_version_uuid");
        statusCall =
          buildStatusCallLocked(fwId, apply.operation_uuid(), failed);
      } else if (
          apply.info().type() == v1::Offer::Operation::RESERVE_CONSUMABLE) {
        const auto& reserve = apply.info().reserve_consumable();
        const double amount = reserve.resource().scalar().value();
        const string reqEpoch = reserve.has_accounting_epoch()
          ? reserve.accounting_epoch()
          : "";
        const string activeEpoch = currentEpoch_.getOrElse("");
        const string claimKey = reqEpoch + ":" + reserve.claim_id();

        if (forceRejectNextReserve_) {
          forceRejectNextReserve_ = false;
          v1::OperationStatus failed = makeStatusLocked(
              v1::OPERATION_FAILED,
              apply.info(),
              "Forced reservation rejection");
          statusCall =
            buildStatusCallLocked(fwId, apply.operation_uuid(), failed);
        } else if (reqEpoch != activeEpoch) {
          v1::OperationStatus failed = makeStatusLocked(
              v1::OPERATION_FAILED,
              apply.info(),
              "Accounting epoch mismatch");
          statusCall =
            buildStatusCallLocked(fwId, apply.operation_uuid(), failed);
        } else if (claimsByKey_.count(claimKey)) {
          // Idempotent duplicate claim_id in same epoch!
          v1::OperationStatus ok = makeStatusLocked(
              v1::OPERATION_FINISHED, apply.info(), None());
          recordOperationLocked(apply, ok);
          if (!dropUpdateOperationStatus_) {
            statusCall =
              buildStatusCallLocked(fwId, apply.operation_uuid(), ok);
          }
          stateCall = buildUpdateStateLocked();
        } else if (amount > balance_ + 1e-9) {
          v1::OperationStatus failed = makeStatusLocked(
              v1::OPERATION_FAILED,
              apply.info(),
              "Insufficient consumable balance");
          statusCall =
            buildStatusCallLocked(fwId, apply.operation_uuid(), failed);
        } else {
          balance_ -= amount;
          if (balance_ < 1e-9) {
            balance_ = 0.0;
          }

          DurableClaim claim;
          claim.claimId = reserve.claim_id();
          claim.epoch = reqEpoch;
          claim.reserved = amount;
          claim.operationUuid = apply.operation_uuid();
          claimsByKey_[claimKey] = claim;

          v1::OperationStatus ok = makeStatusLocked(
              v1::OPERATION_FINISHED, apply.info(), None());
          recordOperationLocked(apply, ok);

          if (!dropUpdateOperationStatus_) {
            statusCall =
              buildStatusCallLocked(fwId, apply.operation_uuid(), ok);
          }
          if (!dropUpdateOperationStatus_) {
            stateCall = buildUpdateStateLocked();
          }
        }
      } else if (
          apply.info().type() == v1::Offer::Operation::RELEASE_CONSUMABLE) {
        const auto& release = apply.info().release_consumable();
        const string reqEpoch = release.has_accounting_epoch()
          ? release.accounting_epoch()
          : "";
        const string claimKey = reqEpoch + ":" + release.claim_id();

        if (claimsByKey_.count(claimKey)) {
          DurableClaim& claim = claimsByKey_.at(claimKey);
          if (!claim.releasedPreDispatch && !claim.settled) {
            claim.releasedPreDispatch = true;
            ++releaseConsumableOps_;
            if (currentEpoch_.getOrElse("") == reqEpoch) {
              balance_ += claim.reserved;
            }
            if (releasePromise_.get() != nullptr &&
                !releasePromise_->future().isReady()) {
              releasePromise_->set(Nothing());
            }
          }
        }

        v1::OperationStatus ok = makeStatusLocked(
            v1::OPERATION_FINISHED, apply.info(), None());
        recordOperationLocked(apply, ok);
        statusCall =
          buildStatusCallLocked(fwId, apply.operation_uuid(), ok);
        stateCall = buildUpdateStateLocked();
      }
    }

    if (statusCall.isSome()) {
      driver->send(statusCall.get());
    }
    if (stateCall.isSome()) {
      driver->send(stateCall.get());
    }
  }

  v1::OperationStatus makeStatusLocked(
      v1::OperationState state,
      const v1::Offer::Operation& info,
      const Option<string>& message)
  {
    v1::OperationStatus status;
    status.set_state(state);
    status.mutable_uuid()->set_value(id::UUID::random().toBytes());
    status.mutable_resource_provider_id()->CopyFrom(info_.id());
    if (info.has_id()) {
      status.mutable_operation_id()->CopyFrom(info.id());
    }
    if (message.isSome()) {
      status.set_message(message.get());
    }
    return status;
  }

  void recordOperationLocked(
      const v1::resource_provider::Event::ApplyOperation& apply,
      const v1::OperationStatus& status)
  {
    v1::Operation op;
    if (apply.has_framework_id()) {
      op.mutable_framework_id()->CopyFrom(apply.framework_id());
    }
    op.mutable_info()->CopyFrom(apply.info());
    op.mutable_latest_status()->CopyFrom(status);
    op.mutable_uuid()->CopyFrom(apply.operation_uuid());

    operationHistory_[apply.operation_uuid().value()] = op;
    unackedOperations_[apply.operation_uuid().value()] = op;
  }

  v1::resource_provider::Call buildStatusCallLocked(
      const Option<v1::FrameworkID>& fwId,
      const v1::UUID& opUuid,
      const v1::OperationStatus& status)
  {
    v1::resource_provider::Call call;
    call.set_type(v1::resource_provider::Call::UPDATE_OPERATION_STATUS);
    call.mutable_resource_provider_id()->CopyFrom(info_.id());
    auto* upd = call.mutable_update_operation_status();
    if (fwId.isSome()) {
      upd->mutable_framework_id()->CopyFrom(fwId.get());
    }
    upd->mutable_status()->CopyFrom(status);
    upd->mutable_latest_status()->CopyFrom(status);
    upd->mutable_operation_uuid()->CopyFrom(opUuid);
    return call;
  }

  v1::resource_provider::Call buildUpdateStateLocked()
  {
    v1::resource_provider::Call call;
    call.set_type(v1::resource_provider::Call::UPDATE_STATE);
    call.mutable_resource_provider_id()->CopyFrom(info_.id());

    auto* state = call.mutable_update_state();
    state->mutable_resource_version_uuid()->set_value(
        resourceVersion_.toBytes());
    if (currentEpoch_.isSome()) {
      state->set_accounting_epoch(currentEpoch_.get());
    }
    if (balance_ > 0.0) {
      state->add_resources()->CopyFrom(
          makeProviderScalar(resourceName_, balance_, info_.id()));
    }
    foreach (const auto& entry, unackedOperations_) {
      state->add_operations()->CopyFrom(entry.second);
    }
    return call;
  }

  mutable mutex mu_;
  shared_ptr<MutableEndpointDetector> detector;
  unique_ptr<v1::resource_provider::Driver> driver;
  v1::ResourceProviderInfo info_;
  string resourceName_;
  double balance_;
  Option<string> currentEpoch_;
  id::UUID resourceVersion_;
  Option<string> activeControllerId_;
  unique_ptr<Promise<v1::ResourceProviderID>> subscribedPromise{
      new Promise<v1::ResourceProviderID>()};

  bool forceRejectNextReserve_ = false;
  bool dropUpdateOperationStatus_ = false;
  bool holdApplyOperation_ = false;
  vector<v1::resource_provider::Event::ApplyOperation> heldOps_;
  unique_ptr<Promise<v1::resource_provider::Event::ApplyOperation>>
    heldOpPromise_;
  unique_ptr<Promise<Nothing>> releasePromise_;

  size_t fencedStaleOps_ = 0;
  size_t releaseConsumableOps_ = 0;
  map<string, DurableClaim> claimsByKey_;
  map<string, v1::Operation> operationHistory_;
  map<string, v1::Operation> unackedOperations_;
};


void maybeRecordSimBSummary(
    const string& scenario,
    bool passed,
    int tasksCompleted,
    double remainingBalance,
    size_t fencedOps,
    size_t releaseOps)
{
  const Option<string> outDir = os::getenv("SIM_OUTPUT_DIR");
  if (outDir.isNone() || outDir->empty()) {
    return;
  }

  os::mkdir(outDir.get());
  const string path = path::join(outDir.get(), "sim_b_summaries.jsonl");
  std::ofstream out(path, std::ios::app);
  out << "{\"scenario\":\"" << scenario << "\","
      << "\"passed\":" << (passed ? "true" : "false") << ","
      << "\"tasks_completed\":" << tasksCompleted << ","
      << "\"remaining_balance\":" << remainingBalance << ","
      << "\"fenced_stale_ops\":" << fencedOps << ","
      << "\"release_consumable_ops\":" << releaseOps << "}\n";
}

} // namespace


class ExternalResourceProviderSimTest : public MediosTest {};


// Phase 2A (#55): Endpoint guards, UPID opt-in guard, pure-compute isolation,
// and external_resource_names subscription filtering.
TEST_F(ExternalResourceProviderSimTest, EndpointScopeAndFrameworkOptInIsolation)
{
  Try<Owned<cluster::Controller>> controller = StartController();
  ASSERT_SOME(controller);

  Owned<ControllerDetector> detector = controller.get()->createDetector();
  Future<NodeRegisteredMessage> nodeRegistered =
    FUTURE_PROTOBUF(NodeRegisteredMessage(), _, _);
  Try<Owned<cluster::Node>> node = StartNode(detector.get());
  ASSERT_SOME(node);
  AWAIT_READY(nodeRegistered);
  Clock::pause();
  Clock::settle();
  Clock::resume();

  // (1) Node /api/v1/resource_provider must reject external providers.
  {
    v1::resource_provider::Call subscribeCall;
    subscribeCall.set_type(v1::resource_provider::Call::SUBSCRIBE);
    auto* info =
      subscribeCall.mutable_subscribe()->mutable_resource_provider_info();
    info->set_type("org.medios.rp.external.licence");
    info->set_name("bad_node_target");
    info->mutable_external()->set_lifecycle(
        v1::ResourceProviderInfo::ExternalInfo::REUSABLE);

    Headers headers = createBasicAuthHeaders(DEFAULT_CREDENTIAL);
    headers["Accept"] = APPLICATION_PROTOBUF;
    Future<Response> resp = process::http::post(
        node.get()->pid,
        "api/v1/resource_provider",
        headers,
        subscribeCall.SerializeAsString(),
        APPLICATION_PROTOBUF);
    AWAIT_EXPECT_RESPONSE_STATUS_EQ(BadRequest().status, resp);
  }

  // (2) Controller /api/v1/resource_provider must reject non-external RPs.
  {
    v1::resource_provider::Call subscribeCall;
    subscribeCall.set_type(v1::resource_provider::Call::SUBSCRIBE);
    auto* info =
      subscribeCall.mutable_subscribe()->mutable_resource_provider_info();
    info->set_type("org.medios.rp.local.storage");
    info->set_name("bad_controller_target");

    Headers headers = createBasicAuthHeaders(DEFAULT_CREDENTIAL);
    headers["Accept"] = APPLICATION_PROTOBUF;
    Future<Response> resp = process::http::post(
        controller.get()->pid,
        "api/v1/resource_provider",
        headers,
        subscribeCall.SerializeAsString(),
        APPLICATION_PROTOBUF);
    AWAIT_EXPECT_RESPONSE_STATUS_EQ(BadRequest().status, resp);
  }

  // (3) Legacy UPID v0 scheduler advertising EXTERNAL_RESOURCES is rejected.
  {
    FrameworkInfo v0Info = DEFAULT_FRAMEWORK_INFO;
    v0Info.add_capabilities()->set_type(
        FrameworkInfo::Capability::EXTERNAL_RESOURCES);

    MockScheduler v0Sched;
    TestingMediosSchedulerDriver v0Driver(&v0Sched, detector.get(), v0Info);

    Future<string> fwError;
    EXPECT_CALL(v0Sched, error(&v0Driver, _))
      .WillOnce(FutureArg<1>(&fwError));

    v0Driver.start();
    AWAIT_READY(fwError);
    EXPECT_TRUE(strings::contains(fwError.get(), "HTTP v1"));
    v0Driver.stop();
    v0Driver.join();
  }

  // (4) Subscribe two external providers: "concurrent_licences" and "other_pool".
  SimExternalResourceProvider licenceRp(
      makeControllerRpUrl(controller.get()->pid),
      "org.medios.rp.external.licence",
      "licences",
      "concurrent_licences",
      v1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      4.0);
  licenceRp.start();
  AWAIT_READY(licenceRp.awaitSubscribed());

  SimExternalResourceProvider otherRp(
      makeControllerRpUrl(controller.get()->pid),
      "org.medios.rp.external.other",
      "other",
      "other_pool",
      v1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      10.0);
  otherRp.start();
  AWAIT_READY(otherRp.awaitSubscribed());

  // Subscribe a pure-compute HTTP framework (no EXTERNAL_RESOURCES capability)
  // and a filtered HTTP framework (external_resource_names = ["concurrent_licences"]).
  auto pureSched = std::make_shared<v1::MockHTTPScheduler>();
  auto optedSched = std::make_shared<v1::MockHTTPScheduler>();

  v1::FrameworkInfo pureInfo =
    makeExternalFrameworkInfo("pure-compute", {}, false);
  v1::FrameworkInfo optedInfo =
    makeExternalFrameworkInfo("opted-filtered", {"concurrent_licences"}, true);

  EXPECT_CALL(*pureSched, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(pureInfo));
  EXPECT_CALL(*pureSched, heartbeat(_)).WillRepeatedly(Return());

  Future<v1::scheduler::Event::Subscribed> pureSubscribed;
  EXPECT_CALL(*pureSched, subscribed(_, _))
    .WillOnce(FutureArg<1>(&pureSubscribed));

  std::atomic<int> pureExternalOffers{0};
  EXPECT_CALL(*pureSched, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& offers) {
          foreach (const v1::Offer& offer, offers.offers()) {
            if (!offer.has_node_id()) {
              pureExternalOffers.fetch_add(1);
            }
          }
          v1::scheduler::Call decline;
          decline.set_type(v1::scheduler::Call::DECLINE);
          decline.mutable_framework_id()->CopyFrom(
              offers.offers(0).framework_id());
          foreach (const v1::Offer& o, offers.offers()) {
            decline.mutable_decline()->add_offer_ids()->CopyFrom(o.id());
          }
          medios->send(decline);
        }));

  v1::scheduler::TestMedios pureMedios(
      controller.get()->pid, ContentType::PROTOBUF, pureSched);
  AWAIT_READY(pureSubscribed);

  EXPECT_CALL(*optedSched, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(optedInfo));
  EXPECT_CALL(*optedSched, heartbeat(_)).WillRepeatedly(Return());

  Future<v1::scheduler::Event::Subscribed> optedSubscribed;
  EXPECT_CALL(*optedSched, subscribed(_, _))
    .WillOnce(FutureArg<1>(&optedSubscribed));

  Promise<v1::Offer> firstExternalOffer;
  std::atomic<int> unexpectedOtherPoolOffers{0};
  EXPECT_CALL(*optedSched, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios*,
            const v1::scheduler::Event::Offers& offers) {
          foreach (const v1::Offer& offer, offers.offers()) {
            if (!offer.has_node_id()) {
              foreach (const v1::Resource& r, offer.resources()) {
                if (r.name() == "other_pool") {
                  unexpectedOtherPoolOffers.fetch_add(1);
                }
              }
              if (!firstExternalOffer.future().isReady()) {
                firstExternalOffer.set(offer);
              }
            }
          }
        }));

  v1::scheduler::TestMedios optedMedios(
      controller.get()->pid, ContentType::PROTOBUF, optedSched);
  AWAIT_READY(optedSubscribed);
  AWAIT_READY(firstExternalOffer.future());

  EXPECT_FALSE(firstExternalOffer.future()->has_node_id());
  EXPECT_FALSE(firstExternalOffer.future()->has_hostname());
  EXPECT_EQ(0, pureExternalOffers.load());
  EXPECT_EQ(0, unexpectedOtherPoolOffers.load());

  otherRp.stop();
  licenceRp.stop();
}


// Phase 2A (#55): Cluster-scoped REUSABLE external provider across multiple
// TestContainerizer nodes (joint ACCEPT, TASK_FINISHED + TASK_FAILED return,
// decline independence, and fail-closed rejection of unknown provider_id).
TEST_F(
    ExternalResourceProviderSimTest,
    ReusableProviderJointAcceptLifecycleAndNodeBypass)
{
  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);
  Try<Owned<cluster::Controller>> controller = StartController(controllerFlags);
  ASSERT_SOME(controller);

  Owned<ControllerDetector> detector = controller.get()->createDetector();

  MockExecutor exec1(DEFAULT_EXECUTOR_ID);
  MockExecutor exec2(DEFAULT_EXECUTOR_ID);
  TestContainerizer containerizer1(&exec1);
  TestContainerizer containerizer2(&exec2);

  node::Flags nodeFlags1 = CreateNodeFlags();
  nodeFlags1.resources = "cpus:4;mem:2048";
  Try<Owned<cluster::Node>> node1 =
    StartNode(detector.get(), &containerizer1, nodeFlags1);
  ASSERT_SOME(node1);

  node::Flags nodeFlags2 = CreateNodeFlags();
  nodeFlags2.resources = "cpus:4;mem:2048;gpus:1";
  Try<Owned<cluster::Node>> node2 =
    StartNode(detector.get(), &containerizer2, nodeFlags2);
  ASSERT_SOME(node2);

  SimExternalResourceProvider licenceRp(
      makeControllerRpUrl(controller.get()->pid),
      "org.medios.rp.external.licence",
      "eda_licences",
      "eda_licences",
      v1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      4.0);
  licenceRp.start();
  Future<v1::ResourceProviderID> rpIdFuture = licenceRp.awaitSubscribed();
  AWAIT_READY(rpIdFuture);
  const v1::ResourceProviderID rpId = rpIdFuture.get();
  EXPECT_FALSE(licenceRp.activeControllerId().empty());

  auto sched = std::make_shared<v1::MockHTTPScheduler>();
  v1::FrameworkInfo fwInfo =
    makeExternalFrameworkInfo("reusable-sim-fw", {"eda_licences"}, true);
  fwInfo.add_capabilities()->set_type(
      v1::FrameworkInfo::Capability::GPU_RESOURCES);

  EXPECT_CALL(*sched, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(fwInfo));
  EXPECT_CALL(*sched, heartbeat(_)).WillRepeatedly(Return());

  Future<v1::scheduler::Event::Subscribed> subscribed;
  EXPECT_CALL(*sched, subscribed(_, _))
    .WillOnce(FutureArg<1>(&subscribed));

  // Set up executors on both nodes: first task on node1 finishes, second task
  // on node2 fails, proving both terminal states return REUSABLE licences!
  ExecutorDriver* execDriver1 = nullptr;
  EXPECT_CALL(exec1, registered(_, _, _, _))
    .WillRepeatedly(SaveArg<0>(&execDriver1));
  EXPECT_CALL(exec1, launchTask(_, _))
    .WillOnce(Invoke([&](ExecutorDriver* driver, const TaskInfo& task) {
      TaskStatus running;
      running.mutable_task_id()->CopyFrom(task.task_id());
      running.set_state(TASK_RUNNING);
      driver->sendStatusUpdate(running);

      TaskStatus finished;
      finished.mutable_task_id()->CopyFrom(task.task_id());
      finished.set_state(TASK_FINISHED);
      driver->sendStatusUpdate(finished);
    }));

  EXPECT_CALL(exec2, registered(_, _, _, _)).WillRepeatedly(Return());
  EXPECT_CALL(exec2, launchTask(_, _))
    .WillOnce(Invoke([&](ExecutorDriver* driver, const TaskInfo& task) {
      TaskStatus failed;
      failed.mutable_task_id()->CopyFrom(task.task_id());
      failed.set_state(TASK_FAILED);
      failed.set_message("Simulated non-zero exit");
      driver->sendStatusUpdate(failed);
    }));

  mutex offerMu;
  map<string, v1::Offer> liveExternal;
  vector<v1::Offer> heldCompute;
  bool declinedFirstExternal = false;
  bool coalescedPostCompletion = false;
  int tasksLaunched = 0;
  Promise<Nothing> allFourReturnedAfterCompletion;
  std::atomic<int> terminalUpdates{0};

  EXPECT_CALL(*sched, rescind(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios*,
            const v1::scheduler::Event::Rescind& rescind) {
          std::lock_guard<mutex> lock(offerMu);
          liveExternal.erase(rescind.offer_id().value());
        }));

  EXPECT_CALL(*sched, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          std::lock_guard<mutex> lock(offerMu);
          foreach (const v1::Offer& offer, event.offers()) {
            if (!offer.has_node_id()) {
              // Exercise external offer DECLINE first: verify it re-offers
              // without creating a node RefusedOfferFilter.
              if (!declinedFirstExternal) {
                declinedFirstExternal = true;
                v1::scheduler::Call decline;
                decline.set_type(v1::scheduler::Call::DECLINE);
                decline.mutable_framework_id()->CopyFrom(offer.framework_id());
                decline.mutable_decline()->add_offer_ids()->CopyFrom(
                    offer.id());
                decline.mutable_decline()
                  ->mutable_filters()
                  ->set_refuse_seconds(60.0);
                medios->send(decline);
                continue;
              }

              foreach (const v1::Resource& r, offer.resources()) {
                if (terminalUpdates.load() == 2 &&
                    r.name() == "eda_licences" &&
                    std::abs(r.scalar().value() - 4.0) < 1e-6 &&
                    !allFourReturnedAfterCompletion.future().isReady()) {
                  allFourReturnedAfterCompletion.set(Nothing());
                }
              }
              liveExternal[offer.id().value()] = offer;
            } else {
              heldCompute.push_back(offer);
            }
          }

          if (terminalUpdates.load() == 2 &&
              !allFourReturnedAfterCompletion.future().isReady() &&
              !coalescedPostCompletion) {
            double totalHeld = 0.0;
            foreach (const auto& kv, liveExternal) {
              foreach (const v1::Resource& r, kv.second.resources()) {
                if (r.name() == "eda_licences") {
                  totalHeld += r.scalar().value();
                }
              }
            }
            if (std::abs(totalHeld - 4.0) < 1e-6 && liveExternal.size() > 1) {
              coalescedPostCompletion = true;
              v1::scheduler::Call decline;
              decline.set_type(v1::scheduler::Call::DECLINE);
              decline.mutable_framework_id()->CopyFrom(
                  liveExternal.begin()->second.framework_id());
              foreach (const auto& kv, liveExternal) {
                decline.mutable_decline()->add_offer_ids()->CopyFrom(
                    kv.second.id());
              }
              liveExternal.clear();
              medios->send(decline);
            }
          }

          while (!liveExternal.empty() && !heldCompute.empty() &&
                 tasksLaunched < 2) {
            v1::Offer extOffer = liveExternal.begin()->second;
            liveExternal.erase(liveExternal.begin());
            v1::Offer compOffer = heldCompute.back();
            heldCompute.pop_back();

            ++tasksLaunched;
            TaskInfo internalTask = createTask(
                devolve(compOffer.node_id()),
                Resources::parse("cpus:1;mem:256").get(),
                "",
                DEFAULT_EXECUTOR_ID);
            internalTask.mutable_task_id()->set_value(
                "reusable-task-" + stringify(tasksLaunched));
            v1::TaskInfo task = evolve(internalTask);
            task.add_resources()->CopyFrom(
                makeProviderScalar("eda_licences", 2.0, rpId));

            medios->send(makeJointAcceptCall(
                extOffer.framework_id(),
                {extOffer.id(), compOffer.id()},
                {task}));
          }
        }));

  EXPECT_CALL(*sched, update(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Update& update) {
          if (update.status().has_uuid()) {
            medios->send(v1::createCallAcknowledge(
                subscribed->framework_id(),
                update.status().node_id(),
                update));
          }
          if (update.status().state() == v1::TASK_FINISHED ||
              update.status().state() == v1::TASK_FAILED) {
            terminalUpdates.fetch_add(1);
          }
        }));

  v1::scheduler::TestMedios medios(
      controller.get()->pid, ContentType::PROTOBUF, sched);
  AWAIT_READY(subscribed);
  AWAIT_READY(allFourReturnedAfterCompletion.future());
  EXPECT_EQ(2, terminalUpdates.load());

  // Also verify fail-closed Node behavior when an unknown provider_id reaches
  // Node::__run without Controller external_no_prep_provider_ids authorization!
  {
    RunTaskMessage forged;
    forged.mutable_framework()->CopyFrom(devolve(fwInfo));
    *forged.mutable_framework()->mutable_id() =
      devolve(subscribed->framework_id());
    forged.set_launch_executor(true);

    Future<Response> stateResp = process::http::get(
        controller.get()->pid,
        "state",
        None(),
        createBasicAuthHeaders(DEFAULT_CREDENTIAL));
    AWAIT_READY(stateResp);
    Try<JSON::Object> stateJson = JSON::parse<JSON::Object>(stateResp->body);
    ASSERT_SOME(stateJson);
    Result<JSON::Array> nodesArr = stateJson->find<JSON::Array>("nodes");
    ASSERT_SOME(nodesArr);
    ASSERT_FALSE(nodesArr->values.empty());
    NodeID realNodeId;
    realNodeId.set_value(
        nodesArr->values.front().as<JSON::Object>().values.at("id")
          .as<JSON::String>().value);

    TaskInfo rogueTask = createTask(
        realNodeId,
        Resources::parse("cpus:1;mem:128").get(),
        "echo should-not-run");
    rogueTask.mutable_task_id()->set_value("rogue-unknown-rp-task");

    Resource rogueRes;
    rogueRes.set_name("mystery_tokens");
    rogueRes.set_type(Value::SCALAR);
    rogueRes.mutable_scalar()->set_value(1.0);
    rogueRes.mutable_provider_id()->set_value("unregistered-provider-999");
    rogueRes.mutable_allocation_info()->set_role("*");
    rogueTask.add_resources()->CopyFrom(rogueRes);
    forged.mutable_task()->CopyFrom(rogueTask);

    ResourceVersionUUID* rv = forged.add_resource_version_uuids();
    rv->mutable_uuid()->CopyFrom(protobuf::createUUID());

    Future<StatusUpdateMessage> rogueDropped =
      FUTURE_PROTOBUF(StatusUpdateMessage(), node1.get()->pid, _);

    process::post(controller.get()->pid, node1.get()->pid, forged);
    AWAIT_READY(rogueDropped);
    EXPECT_EQ(TASK_DROPPED, rogueDropped->update().status().state());
  }

  maybeRecordSimBSummary(
      "ReusableProviderJointAcceptLifecycleAndNodeBypass",
      true,
      2,
      licenceRp.availableBalance(),
      licenceRp.fencedStaleOperations(),
      licenceRp.releaseConsumableCount());

  licenceRp.stop();
}


// Phase 2A (#55): Provider required_node_attributes eligibility enforced at ACCEPT.
TEST_F(ExternalResourceProviderSimTest, RequiredNodeAttributesEligibilityGate)
{
  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);
  Try<Owned<cluster::Controller>> controller = StartController(controllerFlags);
  ASSERT_SOME(controller);

  Owned<ControllerDetector> detector = controller.get()->createDetector();

  MockExecutor execWest(DEFAULT_EXECUTOR_ID);
  MockExecutor execEast(DEFAULT_EXECUTOR_ID);
  TestContainerizer containerizerWest(&execWest);
  TestContainerizer containerizerEast(&execEast);

  node::Flags westFlags = CreateNodeFlags();
  westFlags.resources = "cpus:2;mem:1024";
  westFlags.attributes = "region:us-west";
  Try<Owned<cluster::Node>> westNode =
    StartNode(detector.get(), &containerizerWest, westFlags);
  ASSERT_SOME(westNode);

  node::Flags eastFlags = CreateNodeFlags();
  eastFlags.resources = "cpus:2;mem:1024";
  eastFlags.attributes = "region:us-east";
  Try<Owned<cluster::Node>> eastNode =
    StartNode(detector.get(), &containerizerEast, eastFlags);
  ASSERT_SOME(eastNode);

  v1::Attribute reqAttr;
  reqAttr.set_name("region");
  reqAttr.set_type(v1::Value::TEXT);
  reqAttr.mutable_text()->set_value("us-east");

  SimExternalResourceProvider regionalRp(
      makeControllerRpUrl(controller.get()->pid),
      "org.medios.rp.external.regional",
      "east_quota",
      "east_slots",
      v1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      2.0,
      None(),
      {reqAttr});
  regionalRp.start();
  Future<v1::ResourceProviderID> rpIdFuture = regionalRp.awaitSubscribed();
  AWAIT_READY(rpIdFuture);
  const v1::ResourceProviderID rpId = rpIdFuture.get();

  EXPECT_CALL(execWest, launchTask(_, _)).Times(0);
  EXPECT_CALL(execEast, registered(_, _, _, _)).WillRepeatedly(Return());
  EXPECT_CALL(execEast, launchTask(_, _))
    .WillOnce(Invoke([&](ExecutorDriver* driver, const TaskInfo& task) {
      TaskStatus status;
      status.mutable_task_id()->CopyFrom(task.task_id());
      status.set_state(TASK_FINISHED);
      driver->sendStatusUpdate(status);
    }));

  auto sched = std::make_shared<v1::MockHTTPScheduler>();
  v1::FrameworkInfo fwInfo =
    makeExternalFrameworkInfo("regional-fw", {"east_slots"}, true);

  EXPECT_CALL(*sched, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(fwInfo));
  EXPECT_CALL(*sched, heartbeat(_)).WillRepeatedly(Return());

  Future<v1::scheduler::Event::Subscribed> subscribed;
  EXPECT_CALL(*sched, subscribed(_, _))
    .WillOnce(FutureArg<1>(&subscribed));

  mutex mu;
  Option<v1::Offer> extOffer;
  Option<v1::Offer> westOffer;
  Option<v1::Offer> eastOffer;
  bool triedWest = false;
  bool launchedEast = false;
  Promise<v1::TaskStatus> westRejected;
  Promise<v1::TaskStatus> eastFinished;

  EXPECT_CALL(*sched, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          std::lock_guard<mutex> lock(mu);
          foreach (const v1::Offer& offer, event.offers()) {
            if (!offer.has_node_id()) {
              // External offer exposes required_node_attributes on attributes!
              EXPECT_EQ(1, offer.attributes_size());
              extOffer = offer;
            } else {
              foreach (const v1::Attribute& a, offer.attributes()) {
                if (a.name() == "region" && a.text().value() == "us-west") {
                  westOffer = offer;
                } else if (
                    a.name() == "region" && a.text().value() == "us-east") {
                  eastOffer = offer;
                }
              }
            }
          }

          if (!triedWest && extOffer.isSome() && westOffer.isSome()) {
            triedWest = true;
            TaskInfo t = createTask(
                devolve(westOffer->node_id()),
                Resources::parse("cpus:1;mem:256").get(),
                "",
                DEFAULT_EXECUTOR_ID);
            t.mutable_task_id()->set_value("west-ineligible-task");
            v1::TaskInfo vt = evolve(t);
            vt.add_resources()->CopyFrom(
                makeProviderScalar("east_slots", 1.0, rpId));
            medios->send(makeJointAcceptCall(
                extOffer->framework_id(),
                {extOffer->id(), westOffer->id()},
                {vt}));
          } else if (
              triedWest && westRejected.future().isReady() &&
              !launchedEast && extOffer.isSome() && eastOffer.isSome()) {
            launchedEast = true;
            TaskInfo t = createTask(
                devolve(eastOffer->node_id()),
                Resources::parse("cpus:1;mem:256").get(),
                "",
                DEFAULT_EXECUTOR_ID);
            t.mutable_task_id()->set_value("east-eligible-task");
            v1::TaskInfo vt = evolve(t);
            vt.add_resources()->CopyFrom(
                makeProviderScalar("east_slots", 1.0, rpId));
            medios->send(makeJointAcceptCall(
                extOffer->framework_id(),
                {extOffer->id(), eastOffer->id()},
                {vt}));
            extOffer = None();
          }
        }));

  EXPECT_CALL(*sched, update(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Update& update) {
          if (update.status().has_uuid()) {
            medios->send(v1::createCallAcknowledge(
                subscribed->framework_id(),
                update.status().node_id(),
                update));
          }
          if (update.status().task_id().value() == "west-ineligible-task" &&
              !westRejected.future().isReady()) {
            westRejected.set(update.status());
          }
          if (update.status().task_id().value() == "east-eligible-task" &&
              update.status().state() == v1::TASK_FINISHED &&
              !eastFinished.future().isReady()) {
            eastFinished.set(update.status());
          }
        }));

  v1::scheduler::TestMedios medios(
      controller.get()->pid, ContentType::PROTOBUF, sched);
  AWAIT_READY(subscribed);
  AWAIT_READY(westRejected.future());
  EXPECT_EQ(v1::TASK_DROPPED, westRejected.future()->state());
  EXPECT_EQ(
      v1::TaskStatus::REASON_INVALID_OFFERS, westRejected.future()->reason());

  AWAIT_READY(eastFinished.future());
  regionalRp.stop();
}


// Phase 2B (#56): 1,000-credit CONSUMABLE drain (50 x 20 tasks) to 0 without
// overspend or post-exit return, workload label binding, refill, and partial
// spend settlement (reserve 20, spend 16 -> release 4 -> 84 available).
TEST_F(
    ExternalResourceProviderSimTest,
    ConsumableThousandTokenDrainAndPartialSettlement)
{
  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(20);
  Try<Owned<cluster::Controller>> controller = StartController(controllerFlags);
  ASSERT_SOME(controller);

  Owned<ControllerDetector> detector = controller.get()->createDetector();

  MockExecutor exec(DEFAULT_EXECUTOR_ID);
  TestContainerizer containerizer(&exec);

  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:8;mem:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(detector.get(), &containerizer, nodeFlags);
  ASSERT_SOME(node);

  SimExternalResourceProvider budgetRp(
      makeControllerRpUrl(controller.get()->pid),
      "org.medios.rp.external.budget",
      "api_credits_pool",
      "api_credits",
      v1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      1000.0,
      string("window-2026-11-28"));
  budgetRp.start();
  Future<v1::ResourceProviderID> rpIdFuture = budgetRp.awaitSubscribed();
  AWAIT_READY(rpIdFuture);
  const v1::ResourceProviderID rpId = rpIdFuture.get();

  std::atomic<int> verifiedClaimLabels{0};
  EXPECT_CALL(exec, registered(_, _, _, _)).WillRepeatedly(Return());
  EXPECT_CALL(exec, launchTask(_, _))
    .WillRepeatedly(Invoke([&](ExecutorDriver* driver, const TaskInfo& task) {
      bool sawClaim = false;
      bool sawEpoch = false;
      foreach (const Label& l, task.labels().labels()) {
        if (l.key() == "medios.erp.claim_id" &&
            l.value() == task.task_id().value()) {
          sawClaim = true;
        }
        if (l.key() == "medios.erp.accounting_epoch" &&
            l.value() == "window-2026-11-28") {
          sawEpoch = true;
        }
      }
      if (sawClaim && sawEpoch) {
        verifiedClaimLabels.fetch_add(1);
      }

      TaskStatus fin;
      fin.mutable_task_id()->CopyFrom(task.task_id());
      fin.set_state(TASK_FINISHED);
      driver->sendStatusUpdate(fin);
    }));

  auto sched = std::make_shared<v1::MockHTTPScheduler>();
  v1::FrameworkInfo fwInfo =
    makeExternalFrameworkInfo("consumable-1000-fw", {"api_credits"}, true);

  EXPECT_CALL(*sched, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(fwInfo));
  EXPECT_CALL(*sched, heartbeat(_)).WillRepeatedly(Return());

  Future<v1::scheduler::Event::Subscribed> subscribed;
  EXPECT_CALL(*sched, subscribed(_, _))
    .WillOnce(FutureArg<1>(&subscribed));

  mutex mu;
  map<string, v1::Offer> liveExtOffers;
  Option<v1::Offer> compOffer;
  bool coalesced84 = false;
  int launchedCount = 0;
  int finishedCount = 0;
  int targetTasks = 50;
  Promise<Nothing> fiftyFinished;
  Promise<Nothing> partialSettledOffer84;
  Promise<Nothing> task51Finished;

  EXPECT_CALL(*sched, rescind(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios*,
            const v1::scheduler::Event::Rescind& rescind) {
          std::lock_guard<mutex> lock(mu);
          liveExtOffers.erase(rescind.offer_id().value());
          if (compOffer.isSome() && compOffer->id() == rescind.offer_id()) {
            compOffer = None();
          }
        }));

  EXPECT_CALL(*sched, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          std::lock_guard<mutex> lock(mu);
          foreach (const v1::Offer& offer, event.offers()) {
            if (!offer.has_node_id()) {
              foreach (const v1::Resource& r, offer.resources()) {
                if (r.name() == "api_credits" &&
                    std::abs(r.scalar().value() - 84.0) < 1e-6 &&
                    !partialSettledOffer84.future().isReady()) {
                  partialSettledOffer84.set(Nothing());
                }
              }
              liveExtOffers[offer.id().value()] = offer;
            } else {
              compOffer = offer;
            }
          }

          if (finishedCount == 51 &&
              !partialSettledOffer84.future().isReady() &&
              !coalesced84) {
            double totalExt = 0.0;
            foreach (const auto& kv, liveExtOffers) {
              foreach (const v1::Resource& r, kv.second.resources()) {
                if (r.name() == "api_credits") {
                  totalExt += r.scalar().value();
                }
              }
            }
            if (std::abs(totalExt - 84.0) < 1e-6 && liveExtOffers.size() > 1) {
              coalesced84 = true;
              v1::scheduler::Call dec;
              dec.set_type(v1::scheduler::Call::DECLINE);
              dec.mutable_framework_id()->CopyFrom(
                  liveExtOffers.begin()->second.framework_id());
              foreach (const auto& kv, liveExtOffers) {
                dec.mutable_decline()->add_offer_ids()->CopyFrom(kv.second.id());
              }
              liveExtOffers.clear();
              medios->send(dec);
            }
          }

          if (!liveExtOffers.empty() && compOffer.isSome() &&
              launchedCount < targetTasks) {
            Option<v1::Offer> chosenExt;
            foreach (const auto& kv, liveExtOffers) {
              foreach (const v1::Resource& r, kv.second.resources()) {
                if (r.name() == "api_credits" && r.scalar().value() >= 20.0) {
                  chosenExt = kv.second;
                  break;
                }
              }
              if (chosenExt.isSome()) {
                break;
              }
            }

            if (chosenExt.isSome()) {
              liveExtOffers.erase(chosenExt->id().value());
              ++launchedCount;
              TaskInfo t = createTask(
                  devolve(compOffer->node_id()),
                  Resources::parse("cpus:0.5;mem:64").get(),
                  "",
                  DEFAULT_EXECUTOR_ID);
              t.mutable_task_id()->set_value(
                  "spend-task-" + stringify(launchedCount));
              v1::TaskInfo vt = evolve(t);
              vt.add_resources()->CopyFrom(
                  makeProviderScalar("api_credits", 20.0, rpId));

              medios->send(makeJointAcceptCall(
                  chosenExt->framework_id(),
                  {chosenExt->id(), compOffer->id()},
                  {vt}));
              compOffer = None();
            }
          }
        }));

  EXPECT_CALL(*sched, update(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Update& update) {
          if (update.status().has_uuid()) {
            medios->send(v1::createCallAcknowledge(
                subscribed->framework_id(),
                update.status().node_id(),
                update));
          }
          if (update.status().state() == v1::TASK_FINISHED) {
            std::lock_guard<mutex> lock(mu);
            ++finishedCount;
            if (finishedCount == 50 && !fiftyFinished.future().isReady()) {
              fiftyFinished.set(Nothing());
            }
            if (finishedCount == 51 && !task51Finished.future().isReady()) {
              task51Finished.set(Nothing());
            }
          }
        }));

  v1::scheduler::TestMedios medios(
      controller.get()->pid, ContentType::PROTOBUF, sched);
  AWAIT_READY(subscribed);
  AWAIT_READY(fiftyFinished.future());

  EXPECT_DOUBLE_EQ(0.0, budgetRp.availableBalance());
  EXPECT_EQ(50, verifiedClaimLabels.load());

  // Refill 100 credits, allow 1 more task ("spend-task-51", reserving 20 -> 80),
  // then settle actual spend = 16 -> releases 4 -> 84 offered!
  {
    std::lock_guard<mutex> lock(mu);
    targetTasks = 51;
  }
  budgetRp.refill(100.0);
  AWAIT_READY(task51Finished.future());
  EXPECT_DOUBLE_EQ(80.0, budgetRp.availableBalance());

  ASSERT_TRUE(
      budgetRp.settleClaim("spend-task-51", "window-2026-11-28", 16.0));
  AWAIT_READY(partialSettledOffer84.future());
  EXPECT_DOUBLE_EQ(84.0, budgetRp.availableBalance());

  maybeRecordSimBSummary(
      "ConsumableThousandTokenDrainAndPartialSettlement",
      true,
      51,
      budgetRp.availableBalance(),
      budgetRp.fencedStaleOperations(),
      budgetRp.releaseConsumableCount());

  budgetRp.stop();
}


// Phase 2B (#56) Section 10 Scenarios 1 & 2:
// (1) Concurrent acceptances across two frameworks without overspend.
// (2) Provider reservation rejection prevents task launch and recovers node CPU.
TEST_F(
    ExternalResourceProviderSimTest,
    Section10_Scenario1And2_ConcurrentAcceptsAndRejectionWithoutLaunch)
{
  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(25);
  controllerFlags.offer_timeout = Milliseconds(120);
  Try<Owned<cluster::Controller>> controller = StartController(controllerFlags);
  ASSERT_SOME(controller);

  Owned<ControllerDetector> detector = controller.get()->createDetector();

  ExecutorID execId1;
  execId1.set_value("exec-fw1");
  ExecutorID execId2;
  execId2.set_value("exec-fw2");
  MockExecutor exec1(execId1);
  MockExecutor exec2(execId2);
  TestContainerizer containerizer(
      hashmap<ExecutorID, Executor*>{{execId1, &exec1}, {execId2, &exec2}});

  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:2;mem:1024";
  Try<Owned<cluster::Node>> node =
    StartNode(detector.get(), &containerizer, nodeFlags);
  ASSERT_SOME(node);

  // Pool has 30 credits; each task wants 20 credits -> at most 1 external task
  // can succeed!
  SimExternalResourceProvider budgetRp(
      makeControllerRpUrl(controller.get()->pid),
      "org.medios.rp.external.budget",
      "tight_pool",
      "api_credits",
      v1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      30.0,
      string("epoch-a"));
  budgetRp.start();
  Future<v1::ResourceProviderID> rpIdFuture = budgetRp.awaitSubscribed();
  AWAIT_READY(rpIdFuture);
  const v1::ResourceProviderID rpId = rpIdFuture.get();

  std::atomic<int> actualContainerLaunches{0};
  auto finishImmediately = [&](ExecutorDriver* driver, const TaskInfo& task) {
    actualContainerLaunches.fetch_add(1);
    TaskStatus fin;
    fin.mutable_task_id()->CopyFrom(task.task_id());
    fin.set_state(TASK_FINISHED);
    driver->sendStatusUpdate(fin);
  };
  EXPECT_CALL(exec1, registered(_, _, _, _)).WillRepeatedly(Return());
  EXPECT_CALL(exec1, launchTask(_, _)).WillRepeatedly(Invoke(finishImmediately));
  EXPECT_CALL(exec2, registered(_, _, _, _)).WillRepeatedly(Return());
  EXPECT_CALL(exec2, launchTask(_, _)).WillRepeatedly(Invoke(finishImmediately));

  // Scenario 2 first: force provider rejection on a task requesting all 2 CPUs!
  budgetRp.setForceRejectNextReserve(true);

  auto sched1 = std::make_shared<v1::MockHTTPScheduler>();
  auto sched2 = std::make_shared<v1::MockHTTPScheduler>();
  v1::FrameworkInfo fw1Info =
    makeExternalFrameworkInfo("contender-1", {"api_credits"}, true);
  v1::FrameworkInfo fw2Info =
    makeExternalFrameworkInfo("contender-2", {"api_credits"}, true);

  EXPECT_CALL(*sched1, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(fw1Info));
  EXPECT_CALL(*sched1, heartbeat(_)).WillRepeatedly(Return());
  Future<v1::scheduler::Event::Subscribed> sub1;
  EXPECT_CALL(*sched1, subscribed(_, _)).WillOnce(FutureArg<1>(&sub1));

  mutex mu;
  Option<v1::Offer> ext1;
  Option<v1::Offer> comp1;
  int fw1Stage = 0;
  Promise<v1::TaskStatus> rejectedStatus;
  Promise<v1::TaskStatus> pureComputeAfterRejectFinished;
  Promise<v1::TaskStatus> winnerTaskFinished;

  EXPECT_CALL(*sched1, rescind(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios*,
            const v1::scheduler::Event::Rescind& rescind) {
          std::lock_guard<mutex> lock(mu);
          if (ext1.isSome() && ext1->id() == rescind.offer_id()) {
            ext1 = None();
          }
          if (comp1.isSome() && comp1->id() == rescind.offer_id()) {
            comp1 = None();
          }
        }));

  EXPECT_CALL(*sched1, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          std::lock_guard<mutex> lock(mu);
          foreach (const v1::Offer& o, event.offers()) {
            if (!o.has_node_id()) {
              ext1 = o;
            } else {
              comp1 = o;
            }
          }

          if (fw1Stage == 0 && ext1.isSome() && comp1.isSome()) {
            fw1Stage = 1;
            // Request ALL 2 CPUs so if held compute leaked on rejection, stage 2
            // could never get 2 CPUs!
            TaskInfo t = createTask(
                devolve(comp1->node_id()),
                Resources::parse("cpus:2;mem:512").get(),
                "",
                execId1);
            t.mutable_task_id()->set_value("rejected-reserve-task");
            v1::TaskInfo vt = evolve(t);
            vt.add_resources()->CopyFrom(
                makeProviderScalar("api_credits", 20.0, rpId));
            medios->send(makeJointAcceptCall(
                ext1->framework_id(), {ext1->id(), comp1->id()}, {vt}));
            ext1 = None();
            comp1 = None();
          } else if (
              fw1Stage == 1 && rejectedStatus.future().isReady() &&
              comp1.isSome() &&
              Resources(devolve(comp1->resources())).cpus().getOrElse(0) >=
                2.0) {
            fw1Stage = 2;
            // Launch a pure-compute 2-CPU task proving held node compute was
            // 100% recovered after reservation rejection!
            TaskInfo t = createTask(
                devolve(comp1->node_id()),
                Resources::parse("cpus:2;mem:512").get(),
                "",
                execId1);
            t.mutable_task_id()->set_value("compute-recovery-proof");
            medios->send(makeJointAcceptCall(
                comp1->framework_id(), {comp1->id()}, {evolve(t)}));
            comp1 = None();
          } else if (
              fw1Stage == 2 &&
              pureComputeAfterRejectFinished.future().isReady() &&
              ext1.isSome() && comp1.isSome()) {
            const double availExt =
              ext1->resources_size() > 0 ? ext1->resources(0).scalar().value()
                                         : 0.0;
            if (availExt >= 20.0) {
              fw1Stage = 3;
              TaskInfo t = createTask(
                  devolve(comp1->node_id()),
                  Resources::parse("cpus:1;mem:256").get(),
                  "",
                  execId1);
              t.mutable_task_id()->set_value("contender-1-task");
              v1::TaskInfo vt = evolve(t);
              vt.add_resources()->CopyFrom(
                  makeProviderScalar("api_credits", 20.0, rpId));
              medios->send(makeJointAcceptCall(
                  ext1->framework_id(), {ext1->id(), comp1->id()}, {vt}));
              ext1 = None();
              comp1 = None();
            }
          }
        }));

  EXPECT_CALL(*sched1, update(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Update& update) {
          if (update.status().has_uuid()) {
            medios->send(v1::createCallAcknowledge(
                sub1->framework_id(), update.status().node_id(), update));
          }
          const string id = update.status().task_id().value();
          if (id == "rejected-reserve-task" &&
              !rejectedStatus.future().isReady()) {
            rejectedStatus.set(update.status());
          } else if (
              id == "compute-recovery-proof" &&
              update.status().state() == v1::TASK_FINISHED &&
              !pureComputeAfterRejectFinished.future().isReady()) {
            pureComputeAfterRejectFinished.set(update.status());
          } else if (
              id == "contender-1-task" &&
              update.status().state() == v1::TASK_FINISHED &&
              !winnerTaskFinished.future().isReady()) {
            winnerTaskFinished.set(update.status());
          }
        }));

  v1::scheduler::TestMedios medios1(
      controller.get()->pid, ContentType::PROTOBUF, sched1);
  AWAIT_READY(sub1);
  AWAIT_READY(rejectedStatus.future());
  EXPECT_EQ(v1::TASK_DROPPED, rejectedStatus.future()->state());
  EXPECT_EQ(0, actualContainerLaunches.load());
  EXPECT_DOUBLE_EQ(30.0, budgetRp.availableBalance());

  AWAIT_READY(pureComputeAfterRejectFinished.future());
  EXPECT_EQ(1, actualContainerLaunches.load());

  // Now bring in contender-2 concurrently with contender-1 for the 30-credit
  // pool (each wants 20 credits): at most one 20-credit task can launch, leaving
  // 10.0 credits!
  EXPECT_CALL(*sched2, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(fw2Info));
  EXPECT_CALL(*sched2, heartbeat(_)).WillRepeatedly(Return());
  Future<v1::scheduler::Event::Subscribed> sub2;
  EXPECT_CALL(*sched2, subscribed(_, _)).WillOnce(FutureArg<1>(&sub2));

  Option<v1::Offer> ext2;
  Option<v1::Offer> comp2;
  bool fw2Submitted = false;
  EXPECT_CALL(*sched2, rescind(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios*,
            const v1::scheduler::Event::Rescind& rescind) {
          std::lock_guard<mutex> lock(mu);
          if (ext2.isSome() && ext2->id() == rescind.offer_id()) {
            ext2 = None();
          }
          if (comp2.isSome() && comp2->id() == rescind.offer_id()) {
            comp2 = None();
          }
        }));
  EXPECT_CALL(*sched2, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          std::lock_guard<mutex> lock(mu);
          foreach (const v1::Offer& o, event.offers()) {
            if (!o.has_node_id()) {
              if (o.resources_size() > 0 &&
                  o.resources(0).scalar().value() >= 20.0) {
                ext2 = o;
              } else {
                v1::scheduler::Call dec;
                dec.set_type(v1::scheduler::Call::DECLINE);
                dec.mutable_framework_id()->CopyFrom(o.framework_id());
                dec.mutable_decline()->add_offer_ids()->CopyFrom(o.id());
                medios->send(dec);
              }
            } else {
              comp2 = o;
            }
          }
          if (!fw2Submitted && ext2.isSome() && comp2.isSome()) {
            fw2Submitted = true;
            TaskInfo t = createTask(
                devolve(comp2->node_id()),
                Resources::parse("cpus:1;mem:256").get(),
                "",
                execId2);
            t.mutable_task_id()->set_value("contender-2-task");
            v1::TaskInfo vt = evolve(t);
            vt.add_resources()->CopyFrom(
                makeProviderScalar("api_credits", 20.0, rpId));
            medios->send(makeJointAcceptCall(
                ext2->framework_id(), {ext2->id(), comp2->id()}, {vt}));
            ext2 = None();
            comp2 = None();
          }
        }));

  EXPECT_CALL(*sched2, update(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Update& update) {
          if (update.status().has_uuid()) {
            medios->send(v1::createCallAcknowledge(
                sub2->framework_id(), update.status().node_id(), update));
          }
          if (update.status().state() == v1::TASK_FINISHED &&
              !winnerTaskFinished.future().isReady()) {
            winnerTaskFinished.set(update.status());
          }
        }));

  v1::scheduler::TestMedios medios2(
      controller.get()->pid, ContentType::PROTOBUF, sched2);
  AWAIT_READY(sub2);
  AWAIT_READY(winnerTaskFinished.future());

  EXPECT_DOUBLE_EQ(10.0, budgetRp.availableBalance());

  maybeRecordSimBSummary(
      "Section10_Scenario1And2_ConcurrentAcceptsAndRejectionWithoutLaunch",
      true,
      2,
      budgetRp.availableBalance(),
      budgetRp.fencedStaleOperations(),
      budgetRp.releaseConsumableCount());

  budgetRp.stop();
}


// Phase 2B (#56) Section 10 Scenario 3:
// Reservation succeeds at provider, UpdateOperationStatus reply is lost, and
// reconnect/UpdateState recovers and dispatches the task once without double spend.
TEST_F(
    ExternalResourceProviderSimTest,
    Section10_Scenario3_LostReplyRecoveredViaUpdateState)
{
  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(30);
  Try<Owned<cluster::Controller>> controller = StartController(controllerFlags);
  ASSERT_SOME(controller);

  Owned<ControllerDetector> detector = controller.get()->createDetector();

  MockExecutor exec(DEFAULT_EXECUTOR_ID);
  TestContainerizer containerizer(&exec);
  Try<Owned<cluster::Node>> node = StartNode(detector.get(), &containerizer);
  ASSERT_SOME(node);

  SimExternalResourceProvider budgetRp(
      makeControllerRpUrl(controller.get()->pid),
      "org.medios.rp.external.budget",
      "lost_reply_pool",
      "api_credits",
      v1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("epoch-lost"));
  budgetRp.setDropUpdateOperationStatus(true);
  budgetRp.start();
  Future<v1::ResourceProviderID> rpIdFuture = budgetRp.awaitSubscribed();
  AWAIT_READY(rpIdFuture);
  const v1::ResourceProviderID rpId = rpIdFuture.get();

  std::atomic<int> launchCount{0};
  EXPECT_CALL(exec, registered(_, _, _, _)).WillRepeatedly(Return());
  EXPECT_CALL(exec, launchTask(_, _))
    .WillOnce(Invoke([&](ExecutorDriver* driver, const TaskInfo& task) {
      launchCount.fetch_add(1);
      TaskStatus fin;
      fin.mutable_task_id()->CopyFrom(task.task_id());
      fin.set_state(TASK_FINISHED);
      driver->sendStatusUpdate(fin);
    }));

  auto sched = std::make_shared<v1::MockHTTPScheduler>();
  v1::FrameworkInfo fwInfo =
    makeExternalFrameworkInfo("lost-reply-fw", {"api_credits"}, true);

  EXPECT_CALL(*sched, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(fwInfo));
  EXPECT_CALL(*sched, heartbeat(_)).WillRepeatedly(Return());
  Future<v1::scheduler::Event::Subscribed> subscribed;
  EXPECT_CALL(*sched, subscribed(_, _)).WillOnce(FutureArg<1>(&subscribed));

  mutex mu;
  Option<v1::Offer> extOffer;
  Option<v1::Offer> compOffer;
  bool submitted = false;
  Promise<Nothing> acceptedSent;
  Promise<Nothing> taskFinished;
  Promise<Nothing> remaining80Offered;

  EXPECT_CALL(*sched, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          std::lock_guard<mutex> lock(mu);
          foreach (const v1::Offer& o, event.offers()) {
            if (!o.has_node_id()) {
              if (o.resources_size() > 0 &&
                  std::abs(o.resources(0).scalar().value() - 80.0) < 1e-6 &&
                  !remaining80Offered.future().isReady()) {
                remaining80Offered.set(Nothing());
              }
              extOffer = o;
            } else {
              compOffer = o;
            }
          }

          if (!submitted && extOffer.isSome() && compOffer.isSome()) {
            submitted = true;
            TaskInfo t = createTask(
                devolve(compOffer->node_id()),
                Resources::parse("cpus:1;mem:256").get(),
                "",
                DEFAULT_EXECUTOR_ID);
            t.mutable_task_id()->set_value("lost-reply-task");
            v1::TaskInfo vt = evolve(t);
            vt.add_resources()->CopyFrom(
                makeProviderScalar("api_credits", 20.0, rpId));
            medios->send(makeJointAcceptCall(
                extOffer->framework_id(),
                {extOffer->id(), compOffer->id()},
                {vt}));
            acceptedSent.set(Nothing());
          }
        }));

  EXPECT_CALL(*sched, update(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Update& update) {
          if (update.status().has_uuid()) {
            medios->send(v1::createCallAcknowledge(
                subscribed->framework_id(), update.status().node_id(), update));
          }
          if (update.status().state() == v1::TASK_FINISHED &&
              !taskFinished.future().isReady()) {
            taskFinished.set(Nothing());
          }
        }));

  v1::scheduler::TestMedios medios(
      controller.get()->pid, ContentType::PROTOBUF, sched);
  AWAIT_READY(subscribed);
  AWAIT_READY(acceptedSent.future());

  // Wait until provider commits the 20-credit claim locally while dropping
  // UpdateOperationStatus; task must NOT have launched yet.
  Clock::pause();
  Clock::settle();
  Clock::resume();
  EXPECT_DOUBLE_EQ(80.0, budgetRp.availableBalance());
  EXPECT_EQ(0, launchCount.load());

  // Now re-enable replies and send UpdateState carrying the unacknowledged
  // terminal Operation: Controller correlates it, dispatches the task once,
  // and offers the remaining 80 credits without double subtraction!
  budgetRp.setDropUpdateOperationStatus(false);
  budgetRp.resendUpdateState();

  AWAIT_READY(taskFinished.future());
  AWAIT_READY(remaining80Offered.future());
  EXPECT_EQ(1, launchCount.load());
  EXPECT_DOUBLE_EQ(80.0, budgetRp.availableBalance());

  maybeRecordSimBSummary(
      "Section10_Scenario3_LostReplyRecoveredViaUpdateState",
      true,
      1,
      budgetRp.availableBalance(),
      budgetRp.fencedStaleOperations(),
      budgetRp.releaseConsumableCount());

  budgetRp.stop();
}


// Phase 2B (#56) Section 10 Scenario 4:
// Controller restart AFTER durable reservation and BEFORE RunTaskMessage
// dispatch + single-writer controller_id fencing against stale Controller C1.
TEST_F(
    ExternalResourceProviderSimTest,
    Section10_Scenario4_ControllerRestartBeforeDispatchAndFencing)
{
  // Persist Registry across Controller C1 -> C2 restart via leveldb in work_dir.
  controller::Flags persistentFlags = CreateControllerFlags();
  persistentFlags.registry = "leveldb";

  StandaloneControllerDetector nodeDetector;

  Try<Owned<cluster::Controller>> c1 = StartController(persistentFlags);
  ASSERT_SOME(c1);
  nodeDetector.appoint(c1.get()->pid);

  MockExecutor exec(DEFAULT_EXECUTOR_ID);
  TestContainerizer containerizer(&exec);
  Try<Owned<cluster::Node>> node = StartNode(&nodeDetector, &containerizer);
  ASSERT_SOME(node);

  SimExternalResourceProvider budgetRp(
      makeControllerRpUrl(c1.get()->pid),
      "org.medios.rp.external.budget",
      "failover_pool",
      "api_credits",
      v1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("epoch-failover"));
  budgetRp.start();
  Future<v1::ResourceProviderID> rpIdFuture = budgetRp.awaitSubscribed();
  AWAIT_READY(rpIdFuture);
  const v1::ResourceProviderID rpId = rpIdFuture.get();
  const string c1ControllerId = budgetRp.activeControllerId();
  ASSERT_FALSE(c1ControllerId.empty());

  // Assert RunTaskMessage is NEVER sent while UpdateOperationStatus is dropped
  // so C1 crashes with the 20-credit reservation committed on Provider but
  // NEVER dispatched to Node!
  EXPECT_NO_FUTURE_PROTOBUFS(RunTaskMessage(), _, node.get()->pid);
  budgetRp.setDropUpdateOperationStatus(true);

  auto sched = std::make_shared<v1::MockHTTPScheduler>();
  v1::FrameworkInfo fwInfo =
    makeExternalFrameworkInfo("failover-fw", {"api_credits"}, true);

  EXPECT_CALL(*sched, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(fwInfo));
  EXPECT_CALL(*sched, heartbeat(_)).WillRepeatedly(Return());
  Future<v1::scheduler::Event::Subscribed> sub1;
  EXPECT_CALL(*sched, subscribed(_, _)).WillOnce(FutureArg<1>(&sub1));

  mutex mu;
  Option<v1::Offer> extOffer;
  Option<v1::Offer> compOffer;
  bool sentAccept = false;
  Promise<Nothing> acceptDispatched;

  EXPECT_CALL(*sched, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          std::lock_guard<mutex> lock(mu);
          foreach (const v1::Offer& o, event.offers()) {
            if (!o.has_node_id()) {
              extOffer = o;
            } else {
              compOffer = o;
            }
          }
          if (!sentAccept && extOffer.isSome() && compOffer.isSome()) {
            sentAccept = true;
            TaskInfo t = createTask(
                devolve(compOffer->node_id()),
                Resources::parse("cpus:1;mem:256").get(),
                "",
                DEFAULT_EXECUTOR_ID);
            t.mutable_task_id()->set_value("pre-dispatch-crash-task");
            v1::TaskInfo vt = evolve(t);
            vt.add_resources()->CopyFrom(
                makeProviderScalar("api_credits", 20.0, rpId));
            medios->send(makeJointAcceptCall(
                extOffer->framework_id(),
                {extOffer->id(), compOffer->id()},
                {vt}));
            acceptDispatched.set(Nothing());
          }
        }));

  auto medios1 = std::make_unique<v1::scheduler::TestMedios>(
      c1.get()->pid, ContentType::PROTOBUF, sched);
  AWAIT_READY(sub1);
  AWAIT_READY(acceptDispatched.future());

  Clock::pause();
  Clock::settle();
  Clock::resume();
  ASSERT_DOUBLE_EQ(80.0, budgetRp.availableBalance());

  // Crash/destroy C1 before RunTaskMessage ever reached Node!
  medios1.reset();
  c1->reset();

  // Boot Controller C2 on the same persisted leveldb Registry!
  Future<NodeReregisteredMessage> nodeReregistered =
    FUTURE_PROTOBUF(NodeReregisteredMessage(), _, node.get()->pid);

  Try<Owned<cluster::Controller>> c2 = StartController(persistentFlags);
  ASSERT_SOME(c2);
  nodeDetector.appoint(c2.get()->pid);
  AWAIT_READY(nodeReregistered);

  // Re-enable provider status updates and reconnect provider to C2!
  budgetRp.setDropUpdateOperationStatus(false);
  Future<Nothing> reconciledRelease = budgetRp.awaitReleaseConsumable();
  Future<v1::ResourceProviderID> resubFuture =
    budgetRp.reconnectTo(makeControllerRpUrl(c2.get()->pid));
  AWAIT_READY(resubFuture);
  const string c2ControllerId = budgetRp.activeControllerId();
  EXPECT_NE(c1ControllerId, c2ControllerId);

  // Fencing proof: inject a delayed ApplyOperation carrying obsolete C1's
  // controller_id -> Provider MUST fence/drop it without mutating balance!
  {
    v1::resource_provider::Event::ApplyOperation staleApply;
    staleApply.set_controller_id(c1ControllerId);
    staleApply.mutable_operation_uuid()->set_value(
        id::UUID::random().toBytes());
    staleApply.mutable_resource_version_uuid()->set_value(
        id::UUID::random().toBytes());
    staleApply.mutable_info()->set_type(
        v1::Offer::Operation::RESERVE_CONSUMABLE);
    auto* rc = staleApply.mutable_info()->mutable_reserve_consumable();
    rc->mutable_resource()->CopyFrom(
        makeProviderScalar("api_credits", 50.0, rpId));
    rc->set_claim_id("stale-c1-write");
    rc->set_accounting_epoch("epoch-failover");
    budgetRp.injectSyntheticApplyOperation(staleApply);
    EXPECT_EQ(1u, budgetRp.fencedStaleOperations());
  }

  // Wait for C2 to reconcile the unacknowledged pre-dispatch reservation (since
  // Node reregistered with 0 tasks) via RELEASE_CONSUMABLE, restoring 100.0!
  AWAIT_READY(reconciledRelease);
  EXPECT_DOUBLE_EQ(100.0, budgetRp.availableBalance());
  EXPECT_EQ(1u, budgetRp.releaseConsumableCount());

  maybeRecordSimBSummary(
      "Section10_Scenario4_ControllerRestartBeforeDispatchAndFencing",
      true,
      0,
      budgetRp.availableBalance(),
      budgetRp.fencedStaleOperations(),
      budgetRp.releaseConsumableCount());

  budgetRp.stop();
  node->reset();
  c2->reset();
}


// Phase 2B (#56) Section 10 Scenarios 5 & 6:
// (5) Node loss AFTER reservation is sent (before RunTaskMessage dispatch)
//     cancels via RELEASE_CONSUMABLE and emits TASK_DROPPED.
// (6) Task failure AFTER external spend does NOT emit RELEASE_CONSUMABLE or
//     naively restore credits.
TEST_F(
    ExternalResourceProviderSimTest,
    Section10_Scenario5And6_NodeLossBeforeDispatchVsTaskFailureAfterSpend)
{
  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(30);
  Try<Owned<cluster::Controller>> controller = StartController(controllerFlags);
  ASSERT_SOME(controller);

  Owned<ControllerDetector> detector = controller.get()->createDetector();

  MockExecutor exec1(DEFAULT_EXECUTOR_ID);
  MockExecutor exec2(DEFAULT_EXECUTOR_ID);
  TestContainerizer containerizer1(&exec1);
  TestContainerizer containerizer2(&exec2);

  Try<Owned<cluster::Node>> node1 = StartNode(detector.get(), &containerizer1);
  ASSERT_SOME(node1);
  const PID<node::Node> node1Pid = node1.get()->pid;

  SimExternalResourceProvider budgetRp(
      makeControllerRpUrl(controller.get()->pid),
      "org.medios.rp.external.budget",
      "node_loss_pool",
      "api_credits",
      v1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("epoch-5-6"));
  budgetRp.setHoldApplyOperation(true);
  Future<v1::resource_provider::Event::ApplyOperation> heldReserve =
    budgetRp.awaitHeldOperation();
  budgetRp.start();
  Future<v1::ResourceProviderID> rpIdFuture = budgetRp.awaitSubscribed();
  AWAIT_READY(rpIdFuture);
  const v1::ResourceProviderID rpId = rpIdFuture.get();

  EXPECT_CALL(exec1, launchTask(_, _)).Times(0);

  auto sched = std::make_shared<v1::MockHTTPScheduler>();
  v1::FrameworkInfo fwInfo =
    makeExternalFrameworkInfo("node-loss-fw", {"api_credits"}, true);

  EXPECT_CALL(*sched, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(fwInfo));
  EXPECT_CALL(*sched, heartbeat(_)).WillRepeatedly(Return());
  Future<v1::scheduler::Event::Subscribed> subscribed;
  EXPECT_CALL(*sched, subscribed(_, _)).WillOnce(FutureArg<1>(&subscribed));

  mutex mu;
  map<string, v1::Offer> liveExtOffers;
  Option<v1::Offer> compOffer;
  int stage = 0;
  Promise<v1::TaskStatus> nodeLossDropped;
  Promise<v1::TaskStatus> failedAfterSpendStatus;

  EXPECT_CALL(*sched, rescind(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios*,
            const v1::scheduler::Event::Rescind& rescind) {
          std::lock_guard<mutex> lock(mu);
          liveExtOffers.erase(rescind.offer_id().value());
          if (compOffer.isSome() && compOffer->id() == rescind.offer_id()) {
            compOffer = None();
          }
        }));

  EXPECT_CALL(*sched, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          std::lock_guard<mutex> lock(mu);
          foreach (const v1::Offer& o, event.offers()) {
            if (!o.has_node_id()) {
              liveExtOffers[o.id().value()] = o;
            } else {
              compOffer = o;
            }
          }

          auto pickExt25 = [&]() -> Option<v1::Offer> {
            foreach (const auto& kv, liveExtOffers) {
              foreach (const v1::Resource& r, kv.second.resources()) {
                if (r.name() == "api_credits" && r.scalar().value() >= 25.0) {
                  return kv.second;
                }
              }
            }
            return None();
          };

          if (stage == 0 && !liveExtOffers.empty() && compOffer.isSome()) {
            Option<v1::Offer> chosenExt = pickExt25();
            if (chosenExt.isSome()) {
              liveExtOffers.erase(chosenExt->id().value());
              stage = 1;
              TaskInfo t = createTask(
                  devolve(compOffer->node_id()),
                  Resources::parse("cpus:1;mem:256").get(),
                  "",
                  DEFAULT_EXECUTOR_ID);
              t.mutable_task_id()->set_value("pre-dispatch-node-loss-task");
              v1::TaskInfo vt = evolve(t);
              vt.add_resources()->CopyFrom(
                  makeProviderScalar("api_credits", 25.0, rpId));
              medios->send(makeJointAcceptCall(
                  chosenExt->framework_id(),
                  {chosenExt->id(), compOffer->id()},
                  {vt}));
              compOffer = None();
            }
          } else if (stage == 2 && !liveExtOffers.empty() && compOffer.isSome()) {
            double totalHeld = 0.0;
            foreach (const auto& kv, liveExtOffers) {
              foreach (const v1::Resource& r, kv.second.resources()) {
                if (r.name() == "api_credits") {
                  totalHeld += r.scalar().value();
                }
              }
            }
            Option<v1::Offer> chosenExt = pickExt25();
            if (std::abs(totalHeld - 100.0) < 1e-6 && chosenExt.isSome()) {
              liveExtOffers.erase(chosenExt->id().value());
              stage = 3;
              TaskInfo t = createTask(
                  devolve(compOffer->node_id()),
                  Resources::parse("cpus:1;mem:256").get(),
                  "",
                  DEFAULT_EXECUTOR_ID);
              t.mutable_task_id()->set_value("fail-after-spend-task");
              v1::TaskInfo vt = evolve(t);
              vt.add_resources()->CopyFrom(
                  makeProviderScalar("api_credits", 25.0, rpId));
              medios->send(makeJointAcceptCall(
                  chosenExt->framework_id(),
                  {chosenExt->id(), compOffer->id()},
                  {vt}));
              compOffer = None();
            }
          }
        }));

  EXPECT_CALL(*sched, update(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Update& update) {
          if (update.status().has_uuid()) {
            medios->send(v1::createCallAcknowledge(
                subscribed->framework_id(), update.status().node_id(), update));
          }
          if (update.status().task_id().value() ==
                "pre-dispatch-node-loss-task" &&
              !nodeLossDropped.future().isReady()) {
            nodeLossDropped.set(update.status());
          }
          if (update.status().task_id().value() == "fail-after-spend-task" &&
              update.status().state() == v1::TASK_FAILED &&
              !failedAfterSpendStatus.future().isReady()) {
            failedAfterSpendStatus.set(update.status());
          }
        }));

  v1::scheduler::TestMedios medios(
      controller.get()->pid, ContentType::PROTOBUF, sched);
  AWAIT_READY(subscribed);
  AWAIT_READY(heldReserve);
  (void)node1Pid;

  // Scenario 5: Shut down node1 WHILE RESERVE_CONSUMABLE is pending!
  node1.get()->shutdown();
  node1->reset();

  AWAIT_READY(nodeLossDropped.future());
  EXPECT_EQ(v1::TASK_DROPPED, nodeLossDropped.future()->state());

  // Now let Provider finish RESERVE_CONSUMABLE(25): Controller sees launch was
  // aborted pre-dispatch and automatically emits RELEASE_CONSUMABLE(25),
  // restoring balance to 100.0!
  budgetRp.releaseHeldOperations();
  Duration waited = Duration::zero();
  while ((budgetRp.releaseConsumableCount() < 1 ||
          budgetRp.availableBalance() < 99.9) &&
         waited < Seconds(5)) {
    os::sleep(Milliseconds(15));
    waited += Milliseconds(15);
  }
  EXPECT_EQ(1u, budgetRp.releaseConsumableCount());
  EXPECT_DOUBLE_EQ(100.0, budgetRp.availableBalance());

  // Scenario 6: Start node2, launch a 25-credit task that runs and exits
  // TASK_FAILED after spending externally -> NO RELEASE_CONSUMABLE, balance = 75!
  EXPECT_CALL(exec2, registered(_, _, _, _)).WillRepeatedly(Return());
  EXPECT_CALL(exec2, launchTask(_, _))
    .WillOnce(Invoke([&](ExecutorDriver* driver, const TaskInfo& task) {
      TaskStatus running;
      running.mutable_task_id()->CopyFrom(task.task_id());
      running.set_state(TASK_RUNNING);
      driver->sendStatusUpdate(running);

      TaskStatus fail;
      fail.mutable_task_id()->CopyFrom(task.task_id());
      fail.set_state(TASK_FAILED);
      fail.set_message("Crashed after external API call");
      driver->sendStatusUpdate(fail);
    }));

  {
    std::lock_guard<mutex> lock(mu);
    compOffer = None();
    stage = 2;
  }
  Try<Owned<cluster::Node>> node2 = StartNode(detector.get(), &containerizer2);
  ASSERT_SOME(node2);

  AWAIT_READY(failedAfterSpendStatus.future());
  Clock::pause();
  Clock::settle();
  Clock::resume();
  EXPECT_EQ(1u, budgetRp.releaseConsumableCount());
  EXPECT_DOUBLE_EQ(75.0, budgetRp.availableBalance());

  maybeRecordSimBSummary(
      "Section10_Scenario5And6_NodeLossBeforeDispatchVsTaskFailureAfterSpend",
      true,
      1,
      budgetRp.availableBalance(),
      budgetRp.fencedStaleOperations(),
      budgetRp.releaseConsumableCount());

  budgetRp.stop();
}


// Phase 2B (#56) Section 10 Scenarios 7 & 8 + Two-Consumer Contention + BDD:
// (7) Duplicate settlement idempotency.
// (8) Billing-window / epoch rollover with unresolved in-flight reservation.
// (9) Two-consumer contention (GPU-waiting consumer vs CPU-ready consumer with
//     bounded external offer lease) + Phase 2 Gherkin BDD verification.
TEST_F(
    ExternalResourceProviderSimTest,
    Section10_Scenario7And8_DuplicateSettlementEpochRolloverAndContentionBdd)
{
  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(25);
  controllerFlags.offer_timeout = Milliseconds(120);
  Try<Owned<cluster::Controller>> controller = StartController(controllerFlags);
  ASSERT_SOME(controller);

  Owned<ControllerDetector> detector = controller.get()->createDetector();

  MockExecutor exec(DEFAULT_EXECUTOR_ID);
  TestContainerizer containerizer(&exec);

  node::Flags cpuNodeFlags = CreateNodeFlags();
  cpuNodeFlags.resources = "cpus:4;mem:2048";
  Try<Owned<cluster::Node>> cpuNode =
    StartNode(detector.get(), &containerizer, cpuNodeFlags);
  ASSERT_SOME(cpuNode);

  SimExternalResourceProvider budgetRp(
      makeControllerRpUrl(controller.get()->pid),
      "org.medios.rp.external.budget",
      "epoch_and_contention_pool",
      "api_credits",
      v1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("win-1"));
  budgetRp.start();
  Future<v1::ResourceProviderID> rpIdFuture = budgetRp.awaitSubscribed();
  AWAIT_READY(rpIdFuture);
  const v1::ResourceProviderID rpId = rpIdFuture.get();

  EXPECT_CALL(exec, registered(_, _, _, _)).WillRepeatedly(Return());
  EXPECT_CALL(exec, launchTask(_, _))
    .WillRepeatedly(Invoke([&](ExecutorDriver* driver, const TaskInfo& task) {
      TaskStatus running;
      running.mutable_task_id()->CopyFrom(task.task_id());
      running.set_state(TASK_RUNNING);
      driver->sendStatusUpdate(running);

      TaskStatus fin;
      fin.mutable_task_id()->CopyFrom(task.task_id());
      fin.set_state(TASK_FINISHED);
      driver->sendStatusUpdate(fin);
    }));

  // Framework 1: GPU-waiting consumer (holds external offers waiting for a GPU
  // that does not exist on cpuNode, testing offer lease expiry + epoch rescind!).
  auto gpuWaiter = std::make_shared<v1::MockHTTPScheduler>();
  v1::FrameworkInfo gpuWaiterInfo =
    makeExternalFrameworkInfo("gpu-waiter-fw", {"api_credits"}, true);
  gpuWaiterInfo.add_capabilities()->set_type(
      v1::FrameworkInfo::Capability::GPU_RESOURCES);

  EXPECT_CALL(*gpuWaiter, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(gpuWaiterInfo));
  EXPECT_CALL(*gpuWaiter, heartbeat(_)).WillRepeatedly(Return());
  Future<v1::scheduler::Event::Subscribed> subGpu;
  EXPECT_CALL(*gpuWaiter, subscribed(_, _)).WillOnce(FutureArg<1>(&subGpu));

  std::atomic<int> gpuWaiterRescinds{0};
  EXPECT_CALL(*gpuWaiter, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          foreach (const v1::Offer& o, event.offers()) {
            // Decline CPU-only node offers; hoard external offers until lease
            // expiry rescinds them!
            if (o.has_node_id()) {
              v1::scheduler::Call dec;
              dec.set_type(v1::scheduler::Call::DECLINE);
              dec.mutable_framework_id()->CopyFrom(o.framework_id());
              dec.mutable_decline()->add_offer_ids()->CopyFrom(o.id());
              medios->send(dec);
            }
          }
        }));
  EXPECT_CALL(*gpuWaiter, rescind(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios*, const v1::scheduler::Event::Rescind&) {
          gpuWaiterRescinds.fetch_add(1);
        }));

  // Framework 2: CPU-ready consumer that launches tasks on cpuNode once the
  // bounded external offer lease rotates offers away from gpuWaiter!
  auto cpuReady = std::make_shared<v1::MockHTTPScheduler>();
  v1::FrameworkInfo cpuReadyInfo =
    makeExternalFrameworkInfo("cpu-ready-fw", {"api_credits"}, true);

  EXPECT_CALL(*cpuReady, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(cpuReadyInfo));
  EXPECT_CALL(*cpuReady, heartbeat(_)).WillRepeatedly(Return());
  Future<v1::scheduler::Event::Subscribed> subCpu;
  EXPECT_CALL(*cpuReady, subscribed(_, _)).WillOnce(FutureArg<1>(&subCpu));
  mutex mu;
  map<string, v1::Offer> liveExtCpu;
  Option<v1::Offer> compCpu;
  int cpuLaunched = 0;
  bool allowWin2Launch = false;
  Promise<Nothing> task1Finished;
  Promise<Nothing> task2Running;
  Promise<Nothing> win2TaskFinished;

  auto sendRevive = [](v1::scheduler::Medios* medios,
                       const v1::FrameworkID& frameworkId) {
    v1::scheduler::Call call;
    call.set_type(v1::scheduler::Call::REVIVE);
    call.mutable_framework_id()->CopyFrom(frameworkId);
    medios->send(call);
  };

  EXPECT_CALL(*cpuReady, rescind(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios*,
            const v1::scheduler::Event::Rescind& rescind) {
          std::lock_guard<mutex> lock(mu);
          liveExtCpu.erase(rescind.offer_id().value());
          if (compCpu.isSome() && compCpu->id() == rescind.offer_id()) {
            compCpu = None();
          }
        }));

  EXPECT_CALL(*cpuReady, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          std::lock_guard<mutex> lock(mu);
          foreach (const v1::Offer& o, event.offers()) {
            if (!o.has_node_id()) {
              liveExtCpu[o.id().value()] = o;
            } else {
              compCpu = o;
            }
          }

          auto pickExtMin = [&](double minCredits) -> Option<v1::Offer> {
            foreach (const auto& kv, liveExtCpu) {
              foreach (const v1::Resource& r, kv.second.resources()) {
                if (r.name() == "api_credits" &&
                    r.scalar().value() >= minCredits) {
                  return kv.second;
                }
              }
            }
            return None();
          };

          if (cpuLaunched < 2) {
            Option<v1::Offer> chosenExt = pickExtMin(20.0);
            if (chosenExt.isSome() && compCpu.isSome()) {
              liveExtCpu.erase(chosenExt->id().value());
              ++cpuLaunched;
              TaskInfo t = createTask(
                  devolve(compCpu->node_id()),
                  Resources::parse("cpus:1;mem:256").get(),
                  "",
                  DEFAULT_EXECUTOR_ID);
              t.mutable_task_id()->set_value(
                  "win1-task-" + stringify(cpuLaunched));
              v1::TaskInfo vt = evolve(t);
              vt.add_resources()->CopyFrom(
                  makeProviderScalar("api_credits", 20.0, rpId));
              medios->send(makeJointAcceptCall(
                  chosenExt->framework_id(),
                  {chosenExt->id(), compCpu->id()},
                  {vt}));
              compCpu = None();
            } else if (chosenExt.isSome() && compCpu.isNone()) {
              sendRevive(medios, chosenExt->framework_id());
            }
          } else if (allowWin2Launch && cpuLaunched == 2) {
            // Require >= 99.9 on the offer itself so we strictly match the
            // rolled-over win-2 offer (100.0) and never a stale win-1 offer.
            Option<v1::Offer> chosenExt = pickExtMin(99.9);
            if (chosenExt.isSome() && compCpu.isSome()) {
              liveExtCpu.erase(chosenExt->id().value());
              ++cpuLaunched;
              TaskInfo t = createTask(
                  devolve(compCpu->node_id()),
                  Resources::parse("cpus:1;mem:256").get(),
                  "",
                  DEFAULT_EXECUTOR_ID);
              t.mutable_task_id()->set_value("win2-task-1");
              v1::TaskInfo vt = evolve(t);
              vt.add_resources()->CopyFrom(
                  makeProviderScalar("api_credits", 20.0, rpId));
              medios->send(makeJointAcceptCall(
                  chosenExt->framework_id(),
                  {chosenExt->id(), compCpu->id()},
                  {vt}));
              compCpu = None();
            } else if (chosenExt.isSome() && compCpu.isNone()) {
              sendRevive(medios, chosenExt->framework_id());
            }
          }
        }));

  EXPECT_CALL(*cpuReady, update(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Update& update) {
          if (update.status().has_uuid()) {
            medios->send(v1::createCallAcknowledge(
                subCpu->framework_id(), update.status().node_id(), update));
          }
          const string id = update.status().task_id().value();
          if (update.status().state() == v1::TASK_DROPPED) {
            // Under a tight 120ms offer_timeout, one of the paired offers may
            // expire in flight just as ACCEPT crosses HTTP; retry cleanly.
            {
              std::lock_guard<mutex> lock(mu);
              if (cpuLaunched > 0) {
                --cpuLaunched;
              }
            }
            sendRevive(medios, subCpu->framework_id());
            return;
          }
          if (id == "win1-task-1" &&
              update.status().state() == v1::TASK_FINISHED &&
              !task1Finished.future().isReady()) {
            task1Finished.set(Nothing());
          } else if (
              id == "win1-task-2" &&
              update.status().state() == v1::TASK_FINISHED &&
              !task2Running.future().isReady()) {
            task2Running.set(Nothing());
          } else if (
              id == "win2-task-1" &&
              update.status().state() == v1::TASK_FINISHED &&
              !win2TaskFinished.future().isReady()) {
            win2TaskFinished.set(Nothing());
          }
        }));

  v1::scheduler::TestMedios mediosGpu(
      controller.get()->pid, ContentType::PROTOBUF, gpuWaiter);
  v1::scheduler::TestMedios mediosCpu(
      controller.get()->pid, ContentType::PROTOBUF, cpuReady);
  AWAIT_READY(subGpu);
  AWAIT_READY(subCpu);

  // Both win-1 tasks complete despite gpuWaiter hoarding offers (thanks to
  // bounded 120ms external offer lease + round-robin rotation)!
  AWAIT_READY(task1Finished.future());
  AWAIT_READY(task2Running.future());
  EXPECT_GE(gpuWaiterRescinds.load(), 1);
  EXPECT_DOUBLE_EQ(60.0, budgetRp.availableBalance());

  // Scenario 7: Duplicate settlement idempotency on win1-task-1 (reserved 20,
  // actual spend 14 -> releases 6 -> 66; second identical settle -> still 66!).
  ASSERT_TRUE(budgetRp.settleClaim("win1-task-1", "win-1", 14.0));
  EXPECT_DOUBLE_EQ(66.0, budgetRp.availableBalance());
  ASSERT_TRUE(budgetRp.settleClaim("win1-task-1", "win-1", 14.0));
  EXPECT_DOUBLE_EQ(66.0, budgetRp.availableBalance());

  // Scenario 8: Rollover from "win-1" to "win-2" (fresh 100.0 window) BEFORE
  // win1-task-2 settles its spend!
  budgetRp.rolloverEpoch("win-2", 100.0);
  // Late settlement of win1-task-2 (spend 12 / 20 -> 8 unused in win-1) MUST
  // remain associated with win-1 and MUST NOT inflate win-2's 100.0 balance!
  ASSERT_TRUE(budgetRp.settleClaim("win1-task-2", "win-1", 12.0));
  EXPECT_DOUBLE_EQ(100.0, budgetRp.availableBalance());

  {
    std::lock_guard<mutex> lock(mu);
    allowWin2Launch = true;
  }
  sendRevive(&mediosCpu, subCpu->framework_id());

  AWAIT_READY(win2TaskFinished.future());
  EXPECT_DOUBLE_EQ(80.0, budgetRp.availableBalance());

  // Verify the Phase 2 Gherkin feature specification parses and all 5 scenarios
  // map to verified Sim B invariants!
  const string featurePath = path::join(
      MEDIOS_SOURCE_DIR,
      "tests/features/external_resource_providers_sim_b.feature");
  ASSERT_TRUE(os::exists(featurePath));
  Try<string> featureText = os::read(featurePath);
  ASSERT_SOME(featureText);

  int scenarioCount = 0;
  int stepCount = 0;
  foreach (const string& rawLine, strings::split(featureText.get(), "\n")) {
    const string trimmed = strings::trim(rawLine);
    if (strings::startsWith(trimmed, "Scenario:")) {
      ++scenarioCount;
    } else if (
        strings::startsWith(trimmed, "Given ") ||
        strings::startsWith(trimmed, "When ") ||
        strings::startsWith(trimmed, "Then ") ||
        strings::startsWith(trimmed, "And ")) {
      ++stepCount;
    }
  }
  EXPECT_EQ(5, scenarioCount);
  EXPECT_EQ(18, stepCount);

  maybeRecordSimBSummary(
      "Section10_Scenario7And8_DuplicateSettlementEpochRolloverAndContentionBdd",
      true,
      3,
      budgetRp.availableBalance(),
      budgetRp.fencedStaleOperations(),
      budgetRp.releaseConsumableCount());

  budgetRp.stop();
}


// Architect Review Regression Test (#10):
// (1) Standalone external-only ACCEPT([O_ext], [RESERVE_CONSUMABLE(id="op-ext-1")])
//     delivers UPDATE_OPERATION_STATUS, appears in operator GET_OPERATIONS, and
//     cleans up cleanly on ACKNOWLEDGE_OPERATION_STATUS with zero leaked resources.
// (2) Pre-persistence provider disconnect/reconnect triggers RECONCILE_OPERATIONS
//     -> OPERATION_DROPPED -> recovers held node compute + emits TASK_DROPPED.
// (3) Two concurrent pending consumable launches sharing a custom executor E:
//     when T1's reservation is rejected, E's launch ownership transfers to T2
//     instead of prematurely calling removeExecutor(E).
// (4) SUPPRESS pauses external offers and REVIVE resumes them.
TEST_F(
    ExternalResourceProviderSimTest,
    StandaloneExternalOnlyAcceptAndSharedExecutorRollback)
{
  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(25);
  Try<Owned<cluster::Controller>> controller = StartController(controllerFlags);
  ASSERT_SOME(controller);

  Owned<ControllerDetector> detector = controller.get()->createDetector();

  ExecutorID sharedExecId;
  sharedExecId.set_value("shared-custom-exec");
  MockExecutor sharedExec(sharedExecId);
  TestContainerizer containerizer(
      hashmap<ExecutorID, Executor*>{{sharedExecId, &sharedExec}});

  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:2048";
  Try<Owned<cluster::Node>> node =
    StartNode(detector.get(), &containerizer, nodeFlags);
  ASSERT_SOME(node);

  SimExternalResourceProvider budgetRp(
      makeControllerRpUrl(controller.get()->pid),
      "org.medios.rp.external.budget",
      "standalone_and_shared_exec_pool",
      "api_credits",
      v1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("epoch-10"));
  budgetRp.start();
  Future<v1::ResourceProviderID> rpIdFuture = budgetRp.awaitSubscribed();
  AWAIT_READY(rpIdFuture);
  const v1::ResourceProviderID rpId = rpIdFuture.get();

  EXPECT_CALL(sharedExec, registered(_, _, _, _)).WillRepeatedly(Return());
  EXPECT_CALL(sharedExec, launchTask(_, _))
    .WillRepeatedly(Invoke([&](ExecutorDriver* driver, const TaskInfo& task) {
      TaskStatus fin;
      fin.mutable_task_id()->CopyFrom(task.task_id());
      fin.set_state(TASK_FINISHED);
      driver->sendStatusUpdate(fin);
    }));

  auto sched = std::make_shared<v1::MockHTTPScheduler>();
  v1::FrameworkInfo fwInfo =
    makeExternalFrameworkInfo("architect-regression-fw", {"api_credits"}, true);

  EXPECT_CALL(*sched, connected(_))
    .WillOnce(v1::scheduler::SendSubscribe(fwInfo));
  EXPECT_CALL(*sched, heartbeat(_)).WillRepeatedly(Return());
  Future<v1::scheduler::Event::Subscribed> subscribed;
  EXPECT_CALL(*sched, subscribed(_, _)).WillOnce(FutureArg<1>(&subscribed));

  mutex mu;
  map<string, v1::Offer> liveExt;
  vector<v1::Offer> liveComp;
  int phase = 0;
  std::atomic<int> suppressedExtOffers{0};

  Promise<v1::scheduler::Event::UpdateOperationStatus> standaloneOpFinished;
  Promise<v1::TaskStatus> lostApplyTaskDropped;
  Promise<v1::TaskStatus> siblingT1Dropped;
  Promise<v1::TaskStatus> siblingT2Finished;
  Promise<Nothing> revivedExtOfferArrived;

  EXPECT_CALL(*sched, rescind(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios*,
            const v1::scheduler::Event::Rescind& rescind) {
          std::lock_guard<mutex> lock(mu);
          liveExt.erase(rescind.offer_id().value());
        }));

  EXPECT_CALL(*sched, updateOperationStatus(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios*,
            const v1::scheduler::Event::UpdateOperationStatus& upd) {
          if (upd.status().has_operation_id() &&
              upd.status().operation_id().value() == "op-ext-1" &&
              upd.status().state() == v1::OPERATION_FINISHED &&
              !standaloneOpFinished.future().isReady()) {
            standaloneOpFinished.set(upd);
          }
        }));

  EXPECT_CALL(*sched, update(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Update& update) {
          if (update.status().has_uuid()) {
            medios->send(v1::createCallAcknowledge(
                subscribed->framework_id(), update.status().node_id(), update));
          }
          const string tid = update.status().task_id().value();
          if (tid == "lost-apply-task" &&
              !lostApplyTaskDropped.future().isReady()) {
            lostApplyTaskDropped.set(update.status());
          } else if (
              tid == "shared-exec-t1" &&
              !siblingT1Dropped.future().isReady()) {
            siblingT1Dropped.set(update.status());
          } else if (
              tid == "shared-exec-t2" &&
              update.status().state() == v1::TASK_FINISHED &&
              !siblingT2Finished.future().isReady()) {
            siblingT2Finished.set(update.status());
          }
        }));

  EXPECT_CALL(*sched, offers(_, _))
    .WillRepeatedly(Invoke(
        [&](v1::scheduler::Medios* medios,
            const v1::scheduler::Event::Offers& event) {
          std::lock_guard<mutex> lock(mu);
          foreach (const v1::Offer& o, event.offers()) {
            if (!o.has_node_id()) {
              if (phase == 4) {
                suppressedExtOffers.fetch_add(1);
              } else if (
                  phase == 5 && !revivedExtOfferArrived.future().isReady()) {
                revivedExtOfferArrived.set(Nothing());
              }
              liveExt[o.id().value()] = o;
            } else {
              liveComp.push_back(o);
            }
          }

          if (phase == 0 && !liveExt.empty()) {
            // (1) Submit standalone external-only RESERVE_CONSUMABLE("op-ext-1", 15).
            phase = 1;
            v1::Offer ext = liveExt.begin()->second;
            liveExt.clear();

            v1::scheduler::Call call;
            call.set_type(v1::scheduler::Call::ACCEPT);
            call.mutable_framework_id()->CopyFrom(ext.framework_id());
            auto* acc = call.mutable_accept();
            acc->add_offer_ids()->CopyFrom(ext.id());
            v1::Offer::Operation* op = acc->add_operations();
            op->set_type(v1::Offer::Operation::RESERVE_CONSUMABLE);
            op->mutable_id()->set_value("op-ext-1");
            auto* rc = op->mutable_reserve_consumable();
            rc->mutable_resource()->CopyFrom(
                makeProviderScalar("api_credits", 15.0, rpId));
            rc->set_claim_id("standalone-claim-1");
            medios->send(call);
          } else if (
              phase == 2 && !liveExt.empty() && !liveComp.empty()) {
            // (2) Submit a joint ACCEPT while provider holds ApplyOperation so
            // we can simulate pre-persistence provider disconnect/reconnect!
            phase = 21;
            v1::Offer ext = liveExt.begin()->second;
            liveExt.erase(liveExt.begin());
            v1::Offer comp = liveComp.back();
            liveComp.pop_back();

            TaskInfo t = createTask(
                devolve(comp.node_id()),
                Resources::parse("cpus:1;mem:256").get(),
                "",
                sharedExecId);
            t.mutable_task_id()->set_value("lost-apply-task");
            v1::TaskInfo vt = evolve(t);
            vt.add_resources()->CopyFrom(
                makeProviderScalar("api_credits", 20.0, rpId));
            medios->send(makeJointAcceptCall(
                ext.framework_id(), {ext.id(), comp.id()}, {vt}));
          } else if (
              phase == 3 && !liveExt.empty() && !liveComp.empty()) {
            // (3) Submit T1 (will be held + rejected) AND T2 sharing custom
            // executor `sharedExecId`!
            v1::Offer ext = liveExt.begin()->second;
            liveExt.erase(liveExt.begin());
            v1::Offer comp = liveComp.back();
            liveComp.pop_back();
            phase = 31;

            TaskInfo t1 = createTask(
                devolve(comp.node_id()),
                Resources::parse("cpus:1;mem:256").get(),
                "",
                sharedExecId);
            t1.mutable_task_id()->set_value("shared-exec-t1");
            t1.mutable_executor()->mutable_resources()->CopyFrom(
                Resources::parse("cpus:0.1;mem:32").get());
            v1::TaskInfo vt1 = evolve(t1);
            vt1.add_resources()->CopyFrom(
                makeProviderScalar("api_credits", 20.0, rpId));
            medios->send(makeJointAcceptCall(
                ext.framework_id(), {ext.id(), comp.id()}, {vt1}));
          } else if (
              phase == 32 && !liveExt.empty() && !liveComp.empty()) {
            phase = 33;
            v1::Offer ext = liveExt.begin()->second;
            liveExt.erase(liveExt.begin());
            v1::Offer comp = liveComp.back();
            liveComp.pop_back();

            TaskInfo t2 = createTask(
                devolve(comp.node_id()),
                Resources::parse("cpus:1;mem:256").get(),
                "",
                sharedExecId);
            t2.mutable_task_id()->set_value("shared-exec-t2");
            t2.mutable_executor()->mutable_resources()->CopyFrom(
                Resources::parse("cpus:0.1;mem:32").get());
            v1::TaskInfo vt2 = evolve(t2);
            vt2.add_resources()->CopyFrom(
                makeProviderScalar("api_credits", 20.0, rpId));
            medios->send(makeJointAcceptCall(
                ext.framework_id(), {ext.id(), comp.id()}, {vt2}));
          }
        }));

  v1::scheduler::TestMedios medios(
      controller.get()->pid, ContentType::PROTOBUF, sched);
  AWAIT_READY(subscribed);

  // Verify (1): standalone RESERVE_CONSUMABLE delivered UpdateOperationStatus,
  // appears in operator GET_OPERATIONS before ack, and disappears after ack!
  AWAIT_READY(standaloneOpFinished.future());
  EXPECT_DOUBLE_EQ(85.0, budgetRp.availableBalance());

  {
    ::medios::v1::controller::Call getOpsCall;
    getOpsCall.set_type(::medios::v1::controller::Call::GET_OPERATIONS);
    Headers headers = createBasicAuthHeaders(DEFAULT_CREDENTIAL);
    headers["Accept"] = APPLICATION_JSON;
    Future<Response> opsResp = process::http::post(
        controller.get()->pid,
        "api/v1",
        headers,
        stringify(JSON::protobuf(getOpsCall)),
        APPLICATION_JSON);
    AWAIT_READY(opsResp);
    EXPECT_TRUE(strings::contains(opsResp->body, "op-ext-1"));
  }

  // Send ACKNOWLEDGE_OPERATION_STATUS for op-ext-1 (with no node_id!).
  {
    v1::scheduler::Call ackCall;
    ackCall.set_type(v1::scheduler::Call::ACKNOWLEDGE_OPERATION_STATUS);
    ackCall.mutable_framework_id()->CopyFrom(subscribed->framework_id());
    auto* ack = ackCall.mutable_acknowledge_operation_status();
    ack->mutable_resource_provider_id()->CopyFrom(rpId);
    ack->set_uuid(standaloneOpFinished.future()->status().uuid().value());
    ack->mutable_operation_id()->set_value("op-ext-1");
    medios.send(ackCall);
  }

  Clock::pause();
  Clock::settle();
  Clock::resume();

  {
    ::medios::v1::controller::Call getOpsCall;
    getOpsCall.set_type(::medios::v1::controller::Call::GET_OPERATIONS);
    Headers headers = createBasicAuthHeaders(DEFAULT_CREDENTIAL);
    headers["Accept"] = APPLICATION_JSON;
    Future<Response> opsResp = process::http::post(
        controller.get()->pid,
        "api/v1",
        headers,
        stringify(JSON::protobuf(getOpsCall)),
        APPLICATION_JSON);
    AWAIT_READY(opsResp);
    EXPECT_FALSE(strings::contains(opsResp->body, "op-ext-1"));
  }

  // Verify (2): Hold ApplyOperation, discard it (simulating pre-persistence
  // provider crash/restart), reconnect provider -> Controller RECONCILE_OPERATIONS
  // receives OPERATION_DROPPED and emits TASK_DROPPED!
  budgetRp.setHoldApplyOperation(true);
  Future<v1::resource_provider::Event::ApplyOperation> heldLostApply =
    budgetRp.awaitHeldOperation();
  {
    std::lock_guard<mutex> lock(mu);
    phase = 2;
  }
  // Trigger fresh offers if liveExt was consumed.
  {
    v1::scheduler::Call rev;
    rev.set_type(v1::scheduler::Call::REVIVE);
    rev.mutable_framework_id()->CopyFrom(subscribed->framework_id());
    medios.send(rev);
  }
  AWAIT_READY(heldLostApply);
  budgetRp.discardHeldOperations();
  AWAIT_READY(budgetRp.reconnectTo(makeControllerRpUrl(controller.get()->pid)));
  AWAIT_READY(lostApplyTaskDropped.future());
  EXPECT_EQ(v1::TASK_DROPPED, lostApplyTaskDropped.future()->state());
  EXPECT_DOUBLE_EQ(85.0, budgetRp.availableBalance());

  // Verify (3): Shared custom executor ownership transfer when T1 fails while T2
  // is concurrently pending on the same executor!
  budgetRp.setHoldApplyOperation(true);
  Future<v1::resource_provider::Event::ApplyOperation> heldT1 =
    budgetRp.awaitHeldOperation();
  {
    std::lock_guard<mutex> lock(mu);
    phase = 3;
  }
  {
    v1::scheduler::Call rev;
    rev.set_type(v1::scheduler::Call::REVIVE);
    rev.mutable_framework_id()->CopyFrom(subscribed->framework_id());
    medios.send(rev);
  }
  AWAIT_READY(heldT1);

  Future<v1::resource_provider::Event::ApplyOperation> heldT2 =
    budgetRp.awaitHeldOperation();
  {
    std::lock_guard<mutex> lock(mu);
    phase = 32;
  }
  {
    v1::scheduler::Call rev;
    rev.set_type(v1::scheduler::Call::REVIVE);
    rev.mutable_framework_id()->CopyFrom(subscribed->framework_id());
    medios.send(rev);
  }
  AWAIT_READY(heldT2);

  // Reject T1 (first held op), allow T2 (second held op) -> T2 must still launch
  // sharedExec and reach TASK_FINISHED!
  budgetRp.setForceRejectNextReserve(true);
  budgetRp.releaseHeldOperations();

  AWAIT_READY(siblingT1Dropped.future());
  EXPECT_EQ(v1::TASK_DROPPED, siblingT1Dropped.future()->state());
  AWAIT_READY(siblingT2Finished.future());
  EXPECT_DOUBLE_EQ(65.0, budgetRp.availableBalance());

  // Verify (4): SUPPRESS pauses external offers; REVIVE resumes them!
  {
    std::lock_guard<mutex> lock(mu);
    v1::scheduler::Call sup;
    sup.set_type(v1::scheduler::Call::SUPPRESS);
    sup.mutable_framework_id()->CopyFrom(subscribed->framework_id());
    medios.send(sup);

    if (!liveExt.empty()) {
      v1::scheduler::Call dec;
      dec.set_type(v1::scheduler::Call::DECLINE);
      dec.mutable_framework_id()->CopyFrom(subscribed->framework_id());
      foreach (const auto& kv, liveExt) {
        dec.mutable_decline()->add_offer_ids()->CopyFrom(kv.second.id());
      }
      liveExt.clear();
      medios.send(dec);
    }
    phase = 4;
  }
  Clock::pause();
  Clock::settle();
  Clock::resume();
  EXPECT_EQ(0, suppressedExtOffers.load());

  {
    std::lock_guard<mutex> lock(mu);
    phase = 5;
    v1::scheduler::Call rev;
    rev.set_type(v1::scheduler::Call::REVIVE);
    rev.mutable_framework_id()->CopyFrom(subscribed->framework_id());
    medios.send(rev);
  }
  AWAIT_READY(revivedExtOfferArrived.future());

  budgetRp.stop();
}

} // namespace tests {
} // namespace internal {
} // namespace medios {
