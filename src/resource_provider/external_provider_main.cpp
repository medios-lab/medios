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

// Standalone multi-pool external resource provider daemon (`medios-external-provider`).
// A single service process can register one or more single-lifecycle external
// resource pools (`REUSABLE` or `CONSUMABLE`) against the Controller HTTP v1
// `/api/v1/resource_provider` endpoint while exposing local HTTP endpoints
// (`/provider/state`, `/provider/settle`, `/provider/refill`, `/provider/rollover`)
// for usage settlement and capacity management.

#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <map>
#include <memory>
#include <queue>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

#include <medios/http.hpp>
#include <medios/version.hpp>

#include <medios/v1/medios.hpp>
#include <medios/v1/resources.hpp>
#include <medios/v1/resource_provider.hpp>

#include <process/collect.hpp>
#include <process/defer.hpp>
#include <process/dispatch.hpp>
#include <process/future.hpp>
#include <process/help.hpp>
#include <process/http.hpp>
#include <process/id.hpp>
#include <process/owned.hpp>
#include <process/process.hpp>

#include <stout/base64.hpp>
#include <stout/check.hpp>
#include <stout/error.hpp>
#include <stout/flags.hpp>
#include <stout/foreach.hpp>
#include <stout/hashmap.hpp>
#include <stout/json.hpp>
#include <stout/none.hpp>
#include <stout/nothing.hpp>
#include <stout/numify.hpp>
#include <stout/option.hpp>
#include <stout/os.hpp>
#include <stout/path.hpp>
#include <stout/protobuf.hpp>
#include <stout/stringify.hpp>
#include <stout/strings.hpp>
#include <stout/try.hpp>
#include <stout/uuid.hpp>

#include "logging/flags.hpp"
#include "logging/logging.hpp"

#include "resource_provider/detector.hpp"

using medios::ContentType;

using medios::internal::ConstantEndpointDetector;
using medios::internal::EndpointDetector;

using medios::v1::Attribute;
using medios::v1::Offer;
using medios::v1::Operation;
using medios::v1::OperationState;
using medios::v1::OperationStatus;
using medios::v1::Resource;
using medios::v1::ResourceProviderID;
using medios::v1::ResourceProviderInfo;
using medios::v1::Value;

using medios::v1::resource_provider::Call;
using medios::v1::resource_provider::Driver;
using medios::v1::resource_provider::Event;

using process::Future;
using process::Owned;
using process::Process;

using process::http::BadRequest;
using process::http::MethodNotAllowed;
using process::http::NotFound;
using process::http::OK;
using process::http::Request;
using process::http::Response;
using process::http::URL;

using std::cerr;
using std::cout;
using std::endl;
using std::pair;
using std::queue;
using std::string;
using std::vector;

namespace {

struct PoolConfig
{
  string name;
  string resourceName;
  ResourceProviderInfo::ExternalInfo::Lifecycle lifecycle =
    ResourceProviderInfo::ExternalInfo::REUSABLE;
  double initialCapacity = 0.0;
  Option<string> initialEpoch;
  vector<pair<string, string>> requiredNodeAttributes;
};


Try<vector<PoolConfig>> parsePoolConfigs(const string& spec)
{
  vector<PoolConfig> configs;
  for (const string& rawEntry : strings::tokenize(spec, ";")) {
    const string entry = strings::trim(rawEntry);
    if (entry.empty()) {
      continue;
    }

    PoolConfig cfg;
    bool hasName = false;
    bool hasResource = false;
    bool hasLifecycle = false;
    bool hasCapacity = false;

    for (const string& rawField : strings::tokenize(entry, ",")) {
      const vector<string> kv = strings::split(strings::trim(rawField), "=", 2);
      if (kv.size() != 2) {
        return Error(
            "Invalid pool field '" + rawField + "'; expected key=value");
      }

      const string key = strings::trim(kv[0]);
      const string val = strings::trim(kv[1]);

      if (key == "name") {
        cfg.name = val;
        hasName = !val.empty();
      } else if (key == "resource") {
        cfg.resourceName = val;
        hasResource = !val.empty();
      } else if (key == "lifecycle") {
        if (val == "REUSABLE") {
          cfg.lifecycle = ResourceProviderInfo::ExternalInfo::REUSABLE;
        } else if (val == "CONSUMABLE") {
          cfg.lifecycle = ResourceProviderInfo::ExternalInfo::CONSUMABLE;
        } else {
          return Error(
              "Invalid lifecycle '" + val +
              "'; expected REUSABLE or CONSUMABLE");
        }
        hasLifecycle = true;
      } else if (key == "capacity") {
        Try<double> parsed = numify<double>(val);
        if (parsed.isError() || parsed.get() < 0.0) {
          return Error("Invalid non-negative capacity '" + val + "'");
        }
        cfg.initialCapacity = parsed.get();
        hasCapacity = true;
      } else if (key == "epoch") {
        if (!val.empty()) {
          cfg.initialEpoch = val;
        }
      } else if (key == "required_node_attributes") {
        for (const string& attrToken : strings::tokenize(val, "|")) {
          const vector<string> attrKv = strings::split(attrToken, ":", 2);
          if (attrKv.size() != 2 || attrKv[0].empty() || attrKv[1].empty()) {
            return Error(
                "Invalid required_node_attributes token '" + attrToken +
                "'; expected name:value");
          }
          cfg.requiredNodeAttributes.emplace_back(attrKv[0], attrKv[1]);
        }
      } else {
        return Error("Unknown pool configuration key '" + key + "'");
      }
    }

    if (!hasName || !hasResource || !hasLifecycle || !hasCapacity) {
      return Error(
          "Pool descriptor '" + entry +
          "' must specify name, resource, lifecycle, and capacity");
    }

    configs.push_back(std::move(cfg));
  }

  if (configs.empty()) {
    return Error("At least one pool must be configured via --pools");
  }

  return configs;
}


Try<URL> parseControllerRpUrl(const string& controllerFlag)
{
  string normalized = strings::trim(controllerFlag);
  if (!strings::startsWith(normalized, "http://") &&
      !strings::startsWith(normalized, "https://")) {
    normalized = "http://" + normalized;
  }
  while (strings::endsWith(normalized, "/")) {
    normalized = strings::remove(normalized, "/", strings::SUFFIX);
  }
  if (!strings::endsWith(normalized, "/api/v1/resource_provider")) {
    normalized += "/api/v1/resource_provider";
  }

  return URL::parse(normalized);
}


void atomicPrintln(const string& message)
{
  const string line = message + "\n";
  const ssize_t rc = ::write(STDOUT_FILENO, line.data(), line.size());
  (void)rc;
}


class ProviderFlags : public virtual medios::internal::logging::Flags
{
public:
  ProviderFlags()
  {
    add(&ProviderFlags::controller,
        "controller",
        "Controller address (e.g. 127.0.0.1:5050 or http://127.0.0.1:5050).");

    add(&ProviderFlags::work_dir,
        "work_dir",
        "Directory where per-pool state and claims are durably checkpointed.");

    add(&ProviderFlags::pools,
        "pools",
        "Semicolon-separated list of single-lifecycle external pools hosted\n"
        "by this provider service.\n"
        "Format: name=<n>,resource=<r>,lifecycle=REUSABLE|CONSUMABLE,"
        "capacity=<c>[,epoch=<e>][,required_node_attributes=k:v|k2:v2]");

    add(&ProviderFlags::provider_name,
        "provider_name",
        "Single-pool convenience flag: provider pool name (when --pools is\n"
        "not set).");

    add(&ProviderFlags::resource_name,
        "resource_name",
        "Single-pool convenience flag: scalar resource name.");

    add(&ProviderFlags::lifecycle,
        "lifecycle",
        "Single-pool convenience flag: REUSABLE or CONSUMABLE.");

    add(&ProviderFlags::capacity,
        "capacity",
        "Single-pool convenience flag: initial non-negative scalar capacity.");

    add(&ProviderFlags::accounting_epoch,
        "accounting_epoch",
        "Single-pool convenience flag: initial accounting epoch.");

    add(&ProviderFlags::ip,
        "ip",
        "Optional IP address for libprocess HTTP listener.");

    add(&ProviderFlags::port,
        "port",
        "Optional TCP port for libprocess HTTP listener.");

    add(&ProviderFlags::content_type,
        "content_type",
        "Wire content type for /api/v1/resource_provider ('protobuf' or "
        "'json').",
        "protobuf");

    add(&ProviderFlags::principal,
        "principal",
        "Optional HTTP Basic auth principal for /api/v1/resource_provider.");

    add(&ProviderFlags::secret,
        "secret",
        "Optional HTTP Basic auth secret for /api/v1/resource_provider.");

    add(&ProviderFlags::version,
        "version",
        "Print version and exit.",
        false);
  }

  Option<string> controller;
  Option<string> work_dir;
  Option<string> pools;
  Option<string> provider_name;
  Option<string> resource_name;
  Option<string> lifecycle;
  Option<double> capacity;
  Option<string> accounting_epoch;
  Option<string> ip;
  Option<uint16_t> port;
  string content_type;
  Option<string> principal;
  Option<string> secret;
  bool version = false;
};


// Actor managing one registered pool (`ResourceProviderInfo`) with durable
// JSON checkpointing under `work_dir/<pool_name>.json`.
class ExternalPoolActor : public Process<ExternalPoolActor>
{
public:
  struct ClaimEntry
  {
    string claimId;
    string epoch;
    double reserved = 0.0;
    double spent = 0.0;
    bool released = false;
  };

  ExternalPoolActor(
      const PoolConfig& config,
      const URL& controllerRpUrl,
      const string& workDir,
      ContentType contentType,
      const Option<string>& authToken)
    : ProcessBase(process::ID::generate("external-pool-" + config.name)),
      config_(config),
      controllerRpUrl_(controllerRpUrl),
      stateFilePath_(path::join(workDir, config.name + ".json")),
      contentType_(contentType),
      authToken_(authToken),
      grossCapacity_(config.initialCapacity),
      epoch_(config.initialEpoch),
      resourceVersion_(id::UUID::random())
  {
    info_.set_type("org.medios.rp.external." + config.resourceName);
    info_.set_name(config.name);
    ResourceProviderInfo::ExternalInfo* ext = info_.mutable_external();
    ext->set_lifecycle(config.lifecycle);
    ext->set_requires_node_publish(false);
    if (epoch_.isSome()) {
      ext->set_accounting_epoch(epoch_.get());
    }
    for (const auto& kv : config.requiredNodeAttributes) {
      Attribute* attr = ext->add_required_node_attributes();
      attr->set_name(kv.first);
      attr->set_type(Value::TEXT);
      attr->mutable_text()->set_value(kv.second);
    }
  }

  Future<JSON::Object> stateJson()
  {
    return process::dispatch(self(), &Self::_stateJson);
  }

  Future<Try<Nothing>> settle(const string& claimId, double spent)
  {
    return process::dispatch(self(), &Self::_settle, claimId, spent);
  }

  Future<Try<Nothing>> refill(double newGrossCapacity)
  {
    return process::dispatch(self(), &Self::_refill, newGrossCapacity);
  }

  Future<Try<Nothing>> rollover(const string& newEpoch, double newGrossCapacity)
  {
    return process::dispatch(
        self(), &Self::_rollover, newEpoch, newGrossCapacity);
  }

protected:
  void initialize() override
  {
    loadCheckpoint();

    driver_.reset(new Driver(
        Owned<EndpointDetector>(new ConstantEndpointDetector(controllerRpUrl_)),
        contentType_,
        process::defer(self(), &Self::onConnected),
        process::defer(self(), &Self::onDisconnected),
        process::defer(self(), &Self::onEvents, lambda::_1),
        authToken_));
    driver_->start();
  }

  void finalize() override
  {
    driver_.reset();
  }

private:
  double computeAvailable() const
  {
    if (config_.lifecycle == ResourceProviderInfo::ExternalInfo::REUSABLE) {
      return grossCapacity_;
    }

    double committed = 0.0;
    foreachvalue (const ClaimEntry& claim, claims_) {
      if (epoch_.isNone() || claim.epoch == epoch_.get()) {
        committed += claim.released ? claim.spent : claim.reserved;
      }
    }
    return std::max(0.0, grossCapacity_ - committed);
  }

  void loadCheckpoint()
  {
    if (!os::exists(stateFilePath_)) {
      return;
    }

    Try<string> raw = os::read(stateFilePath_);
    if (raw.isError()) {
      LOG(WARNING) << "Failed to read pool checkpoint '" << stateFilePath_
                   << "': " << raw.error();
      return;
    }

    Try<JSON::Object> obj = JSON::parse<JSON::Object>(raw.get());
    if (obj.isError()) {
      LOG(WARNING) << "Failed to parse pool checkpoint '" << stateFilePath_
                   << "': " << obj.error();
      return;
    }

    Result<JSON::String> providerId = obj->at<JSON::String>("provider_id");
    if (providerId.isSome() && !providerId->value.empty()) {
      info_.mutable_id()->set_value(providerId->value);
    }

    Result<JSON::Number> cap = obj->at<JSON::Number>("gross_capacity");
    if (cap.isSome()) {
      grossCapacity_ = cap->as<double>();
    }

    Result<JSON::String> savedEpoch = obj->at<JSON::String>("accounting_epoch");
    if (savedEpoch.isSome() && !savedEpoch->value.empty()) {
      epoch_ = savedEpoch->value;
      info_.mutable_external()->set_accounting_epoch(savedEpoch->value);
    }

    Result<JSON::Array> savedClaims = obj->at<JSON::Array>("claims");
    if (savedClaims.isSome()) {
      for (const JSON::Value& v : savedClaims->values) {
        if (!v.is<JSON::Object>()) {
          continue;
        }
        const JSON::Object& c = v.as<JSON::Object>();
        ClaimEntry entry;
        Result<JSON::String> cid = c.at<JSON::String>("claim_id");
        if (!cid.isSome()) {
          continue;
        }
        entry.claimId = cid->value;
        Result<JSON::String> cep = c.at<JSON::String>("epoch");
        if (cep.isSome()) {
          entry.epoch = cep->value;
        }
        Result<JSON::Number> cres = c.at<JSON::Number>("reserved");
        if (cres.isSome()) {
          entry.reserved = cres->as<double>();
        }
        Result<JSON::Number> cspent = c.at<JSON::Number>("spent");
        if (cspent.isSome()) {
          entry.spent = cspent->as<double>();
        }
        Result<JSON::Boolean> crel = c.at<JSON::Boolean>("released");
        if (crel.isSome()) {
          entry.released = crel->value;
        }
        claims_.put(entry.claimId, entry);
      }
    }
  }

  Try<Nothing> saveCheckpoint() const
  {
    JSON::Object root;
    if (info_.has_id()) {
      root.values["provider_id"] = info_.id().value();
    }
    root.values["name"] = config_.name;
    root.values["resource"] = config_.resourceName;
    root.values["gross_capacity"] = grossCapacity_;
    if (epoch_.isSome()) {
      root.values["accounting_epoch"] = epoch_.get();
    }

    JSON::Array claimsArr;
    foreachvalue (const ClaimEntry& entry, claims_) {
      JSON::Object c;
      c.values["claim_id"] = entry.claimId;
      c.values["epoch"] = entry.epoch;
      c.values["reserved"] = entry.reserved;
      c.values["spent"] = entry.spent;
      c.values["released"] = entry.released;
      claimsArr.values.push_back(std::move(c));
    }
    root.values["claims"] = std::move(claimsArr);

    const string tmpPath = stateFilePath_ + ".tmp";
    Try<Nothing> written = os::write(tmpPath, stringify(root));
    if (written.isError()) {
      return Error(written.error());
    }

    return os::rename(tmpPath, stateFilePath_);
  }

  JSON::Object _stateJson()
  {
    JSON::Object out;
    out.values["name"] = config_.name;
    out.values["resource"] = config_.resourceName;
    out.values["lifecycle"] =
      ResourceProviderInfo::ExternalInfo::Lifecycle_Name(config_.lifecycle);
    out.values["subscribed"] = subscribed_;
    if (info_.has_id()) {
      out.values["provider_id"] = info_.id().value();
    }
    if (boundControllerId_.isSome()) {
      out.values["controller_id"] = boundControllerId_.get();
    }
    if (epoch_.isSome()) {
      out.values["accounting_epoch"] = epoch_.get();
    }
    const double avail = computeAvailable();
    out.values["gross_capacity"] = grossCapacity_;
    out.values["available_capacity"] = avail;
    out.values["available_balance"] = avail;

    JSON::Array claimsArr;
    foreachvalue (const ClaimEntry& entry, claims_) {
      JSON::Object c;
      c.values["claim_id"] = entry.claimId;
      c.values["epoch"] = entry.epoch;
      c.values["reserved"] = entry.reserved;
      c.values["spent"] = entry.spent;
      c.values["released"] = entry.released;
      claimsArr.values.push_back(std::move(c));
    }
    out.values["claims"] = std::move(claimsArr);
    return out;
  }

  Try<Nothing> _settle(const string& claimId, double spent)
  {
    if (config_.lifecycle != ResourceProviderInfo::ExternalInfo::CONSUMABLE) {
      return Error("Pool '" + config_.name + "' is not CONSUMABLE");
    }
    if (!claims_.contains(claimId)) {
      return Error("Unknown claim_id '" + claimId + "'");
    }
    if (spent < 0.0) {
      return Error("Spent amount must be non-negative");
    }

    ClaimEntry& entry = claims_.at(claimId);
    if (spent > entry.reserved + 1e-9) {
      return Error(
          "Spent amount (" + stringify(spent) + ") exceeds reserved (" +
          stringify(entry.reserved) + ")");
    }

    entry.spent = std::min(entry.reserved, spent);
    entry.released = true;
    resourceVersion_ = id::UUID::random();

    Try<Nothing> saved = saveCheckpoint();
    if (saved.isError()) {
      return saved;
    }

    if (subscribed_) {
      sendUpdateState();
    }
    return Nothing();
  }

  Try<Nothing> _refill(double newGrossCapacity)
  {
    if (newGrossCapacity < 0.0) {
      return Error("Capacity must be non-negative");
    }

    grossCapacity_ = newGrossCapacity;
    resourceVersion_ = id::UUID::random();

    Try<Nothing> saved = saveCheckpoint();
    if (saved.isError()) {
      return saved;
    }

    if (subscribed_) {
      sendUpdateState();
    }
    return Nothing();
  }

  Try<Nothing> _rollover(const string& newEpoch, double newGrossCapacity)
  {
    if (newEpoch.empty()) {
      return Error("New epoch must be non-empty");
    }
    if (newGrossCapacity < 0.0) {
      return Error("Capacity must be non-negative");
    }

    epoch_ = newEpoch;
    info_.mutable_external()->set_accounting_epoch(newEpoch);
    grossCapacity_ = newGrossCapacity;
    resourceVersion_ = id::UUID::random();

    Try<Nothing> saved = saveCheckpoint();
    if (saved.isError()) {
      return saved;
    }

    if (subscribed_) {
      sendUpdateState();
    }
    return Nothing();
  }

  void onConnected()
  {
    Call call;
    call.set_type(Call::SUBSCRIBE);
    call.mutable_subscribe()->mutable_resource_provider_info()->CopyFrom(info_);
    driver_->send(call);
  }

  void onDisconnected()
  {
    subscribed_ = false;
  }

  void onEvents(const queue<Event>& events)
  {
    queue<Event> q = events;
    while (!q.empty()) {
      const Event& event = q.front();
      switch (event.type()) {
        case Event::SUBSCRIBED: {
          info_.mutable_id()->CopyFrom(event.subscribed().provider_id());
          if (event.subscribed().has_controller_id()) {
            boundControllerId_ = event.subscribed().controller_id();
          }
          subscribed_ = true;
          saveCheckpoint();
          sendUpdateState();

          atomicPrintln(
              "Subscribed external resource provider '" + config_.name +
              "' with provider ID " + info_.id().value());
          break;
        }

        case Event::APPLY_OPERATION: {
          handleApplyOperation(event.apply_operation());
          break;
        }

        case Event::ACKNOWLEDGE_OPERATION_STATUS: {
          Try<id::UUID> opUuid = id::UUID::fromBytes(
              event.acknowledge_operation_status().operation_uuid().value());
          if (opUuid.isSome()) {
            unackedOps_.erase(opUuid.get());
          }
          break;
        }

        case Event::RECONCILE_OPERATIONS: {
          handleReconcile(event.reconcile_operations());
          break;
        }

        case Event::PUBLISH_RESOURCES:
        case Event::TEARDOWN:
        case Event::UNKNOWN:
          break;
      }
      q.pop();
    }
  }

  void sendUpdateState()
  {
    CHECK(info_.has_id());

    Call call;
    call.set_type(Call::UPDATE_STATE);
    call.mutable_resource_provider_id()->CopyFrom(info_.id());

    Call::UpdateState* update = call.mutable_update_state();
    update->mutable_resource_version_uuid()->set_value(
        resourceVersion_.toBytes());
    if (epoch_.isSome()) {
      update->set_accounting_epoch(epoch_.get());
    }

    const double avail = computeAvailable();
    if (avail > 0.0) {
      Resource* r = update->add_resources();
      r->set_name(config_.resourceName);
      r->set_type(Value::SCALAR);
      r->mutable_scalar()->set_value(avail);
      r->mutable_provider_id()->CopyFrom(info_.id());
    }

    foreachvalue (const Operation& op, unackedOps_) {
      update->add_operations()->CopyFrom(op);
    }

    driver_->send(call);
  }

  void handleApplyOperation(const Event::ApplyOperation& apply)
  {
    if (apply.has_controller_id() &&
        boundControllerId_.isSome() &&
        apply.controller_id() != boundControllerId_.get()) {
      LOG(WARNING) << "Pool '" << config_.name
                   << "' ignoring APPLY_OPERATION from stale controller '"
                   << apply.controller_id() << "'";
      return;
    }

    const Offer::Operation& opInfo = apply.info();
    const Try<id::UUID> opUuid =
      id::UUID::fromBytes(apply.operation_uuid().value());
    if (opUuid.isError()) {
      return;
    }

    OperationState resultState = OperationState::OPERATION_FINISHED;
    string errMessage;

    if (opInfo.type() == Offer::Operation::RESERVE_CONSUMABLE) {
      const auto& reserve = opInfo.reserve_consumable();
      const string& claimId = reserve.claim_id();
      const string opEpoch = reserve.has_accounting_epoch()
        ? reserve.accounting_epoch()
        : string("");

      double requested = 0.0;
      foreach (const Resource& r, reserve.resources()) {
        requested += r.scalar().value();
      }

      if (epoch_.isSome() && opEpoch != epoch_.get()) {
        resultState = OperationState::OPERATION_DROPPED;
        errMessage = "Mismatched accounting_epoch";
      } else if (!claims_.contains(claimId)) {
        if (computeAvailable() + 1e-9 < requested) {
          resultState = OperationState::OPERATION_FAILED;
          errMessage = "Insufficient available consumable capacity";
        } else {
          ClaimEntry entry;
          entry.claimId = claimId;
          entry.epoch = opEpoch;
          entry.reserved = requested;
          claims_.put(claimId, entry);
          resourceVersion_ = id::UUID::random();

          Try<Nothing> saved = saveCheckpoint();
          if (saved.isError()) {
            claims_.erase(claimId);
            resultState = OperationState::OPERATION_FAILED;
            errMessage = "Checkpoint write failed: " + saved.error();
          }
        }
      }
    } else if (opInfo.type() == Offer::Operation::RELEASE_CONSUMABLE) {
      const string& claimId = opInfo.release_consumable().claim_id();
      if (claims_.contains(claimId) && !claims_.at(claimId).released) {
        claims_.at(claimId).spent = 0.0;
        claims_.at(claimId).released = true;
        resourceVersion_ = id::UUID::random();
        saveCheckpoint();
      }
    } else {
      resultState = OperationState::OPERATION_UNSUPPORTED;
      errMessage = "Unsupported external pool operation";
    }

    const id::UUID statusUuid = id::UUID::random();

    Operation record;
    record.mutable_info()->CopyFrom(opInfo);
    if (apply.has_framework_id()) {
      record.mutable_framework_id()->CopyFrom(apply.framework_id());
    }
    record.mutable_uuid()->set_value(opUuid->toBytes());

    OperationStatus* latest = record.mutable_latest_status();
    latest->set_state(resultState);
    if (!errMessage.empty()) {
      latest->set_message(errMessage);
    }
    latest->mutable_uuid()->set_value(statusUuid.toBytes());
    latest->mutable_resource_provider_id()->CopyFrom(info_.id());
    record.add_statuses()->CopyFrom(*latest);

    unackedOps_.put(opUuid.get(), record);

    if (resultState == OperationState::OPERATION_FINISHED) {
      sendUpdateState();
    }

    Call statusCall;
    statusCall.set_type(Call::UPDATE_OPERATION_STATUS);
    statusCall.mutable_resource_provider_id()->CopyFrom(info_.id());
    auto* statusUpdate = statusCall.mutable_update_operation_status();
    if (apply.has_framework_id()) {
      statusUpdate->mutable_framework_id()->CopyFrom(apply.framework_id());
    }
    statusUpdate->mutable_operation_uuid()->CopyFrom(apply.operation_uuid());
    statusUpdate->mutable_status()->CopyFrom(*latest);
    statusUpdate->mutable_latest_status()->CopyFrom(*latest);

    driver_->send(statusCall);
  }

  void handleReconcile(const Event::ReconcileOperations& reconcile)
  {
    foreach (const medios::v1::UUID& wireUuid, reconcile.operation_uuids()) {
      Try<id::UUID> opUuid = id::UUID::fromBytes(wireUuid.value());
      if (opUuid.isError()) {
        continue;
      }

      Call statusCall;
      statusCall.set_type(Call::UPDATE_OPERATION_STATUS);
      statusCall.mutable_resource_provider_id()->CopyFrom(info_.id());
      auto* update = statusCall.mutable_update_operation_status();
      update->mutable_operation_uuid()->CopyFrom(wireUuid);

      if (unackedOps_.contains(opUuid.get())) {
        const Operation& op = unackedOps_.at(opUuid.get());
        if (op.has_framework_id()) {
          update->mutable_framework_id()->CopyFrom(op.framework_id());
        }
        update->mutable_status()->CopyFrom(op.latest_status());
        update->mutable_latest_status()->CopyFrom(op.latest_status());
      } else {
        OperationStatus* unknown = update->mutable_status();
        unknown->set_state(OperationState::OPERATION_UNKNOWN);
        unknown->mutable_resource_provider_id()->CopyFrom(info_.id());
        update->mutable_latest_status()->CopyFrom(*unknown);
      }

      driver_->send(statusCall);
    }
  }

  const PoolConfig config_;
  const URL controllerRpUrl_;
  const string stateFilePath_;
  const ContentType contentType_;
  const Option<string> authToken_;

  ResourceProviderInfo info_;
  double grossCapacity_ = 0.0;
  Option<string> epoch_;
  id::UUID resourceVersion_;
  Option<string> boundControllerId_;
  bool subscribed_ = false;

  hashmap<string, ClaimEntry> claims_;
  hashmap<id::UUID, Operation> unackedOps_;
  Owned<Driver> driver_;
};


// HTTP control server at `/provider/{state,settle,refill,rollover}` and
// top-level `/state`.
class ProviderControlProcess : public Process<ProviderControlProcess>
{
public:
  explicit ProviderControlProcess(
      const hashmap<string, ExternalPoolActor*>& pools)
    : ProcessBase("provider"),
      pools_(pools) {}

  Future<Response> queryState(const Request& req)
  {
    return process::dispatch(self(), &Self::handleState, req);
  }

protected:
  void initialize() override
  {
    route("/state", None(), [this](const Request& req) {
      return handleState(req);
    });
    route("/settle", None(), [this](const Request& req) {
      return handleSettle(req);
    });
    route("/refill", None(), [this](const Request& req) {
      return handleRefill(req);
    });
    route("/rollover", None(), [this](const Request& req) {
      return handleRollover(req);
    });
  }

private:
  Future<Response> handleState(const Request& req)
  {
    if (req.method != "GET") {
      return MethodNotAllowed({"GET"}, req.method);
    }

    vector<Future<JSON::Object>> futures;
    foreachvalue (ExternalPoolActor* actor, pools_) {
      futures.push_back(actor->stateJson());
    }

    return process::collect(futures).then(
        [](const vector<JSON::Object>& poolStates) -> Response {
          JSON::Object root;
          JSON::Array arr;
          for (const JSON::Object& s : poolStates) {
            arr.values.push_back(s);
          }
          if (poolStates.size() == 1u) {
            const auto it = poolStates[0].values.find("available_balance");
            if (it != poolStates[0].values.end()) {
              root.values["available_balance"] = it->second;
            }
          }
          root.values["pools"] = std::move(arr);
          return OK(root);
        });
  }

  Future<Response> handleSettle(const Request& req)
  {
    if (req.method != "POST") {
      return MethodNotAllowed({"POST"}, req.method);
    }

    Try<JSON::Object> body = JSON::parse<JSON::Object>(req.body);
    if (body.isError()) {
      return BadRequest("Invalid JSON body: " + body.error());
    }

    Result<JSON::String> poolName = body->at<JSON::String>("pool");
    Result<JSON::String> claimId = body->at<JSON::String>("claim_id");
    Result<JSON::Number> spent = body->at<JSON::Number>("spent");
    if (!poolName.isSome() || !claimId.isSome() || !spent.isSome()) {
      return BadRequest("Expected JSON fields 'pool', 'claim_id', and 'spent'");
    }

    if (!pools_.contains(poolName->value)) {
      return NotFound("Unknown pool '" + poolName->value + "'");
    }

    return pools_.at(poolName->value)
      ->settle(claimId->value, spent->as<double>())
      .then([](const Try<Nothing>& res) -> Response {
        if (res.isError()) {
          return BadRequest(res.error());
        }
        return OK("{\"settled\":true}\n");
      });
  }

  Future<Response> handleRefill(const Request& req)
  {
    if (req.method != "POST") {
      return MethodNotAllowed({"POST"}, req.method);
    }

    Try<JSON::Object> body = JSON::parse<JSON::Object>(req.body);
    if (body.isError()) {
      return BadRequest("Invalid JSON body: " + body.error());
    }

    Result<JSON::String> poolName = body->at<JSON::String>("pool");
    Result<JSON::Number> cap = body->at<JSON::Number>("capacity");
    if (!poolName.isSome() || !cap.isSome()) {
      return BadRequest("Expected JSON fields 'pool' and 'capacity'");
    }

    if (!pools_.contains(poolName->value)) {
      return NotFound("Unknown pool '" + poolName->value + "'");
    }

    return pools_.at(poolName->value)
      ->refill(cap->as<double>())
      .then([](const Try<Nothing>& res) -> Response {
        if (res.isError()) {
          return BadRequest(res.error());
        }
        return OK("{\"refilled\":true}\n");
      });
  }

  Future<Response> handleRollover(const Request& req)
  {
    if (req.method != "POST") {
      return MethodNotAllowed({"POST"}, req.method);
    }

    Try<JSON::Object> body = JSON::parse<JSON::Object>(req.body);
    if (body.isError()) {
      return BadRequest("Invalid JSON body: " + body.error());
    }

    Result<JSON::String> poolName = body->at<JSON::String>("pool");
    Result<JSON::String> epoch = body->at<JSON::String>("epoch");
    Result<JSON::Number> cap = body->at<JSON::Number>("capacity");
    if (!poolName.isSome() || !epoch.isSome() || !cap.isSome()) {
      return BadRequest(
          "Expected JSON fields 'pool', 'epoch', and 'capacity'");
    }

    if (!pools_.contains(poolName->value)) {
      return NotFound("Unknown pool '" + poolName->value + "'");
    }

    return pools_.at(poolName->value)
      ->rollover(epoch->value, cap->as<double>())
      .then([](const Try<Nothing>& res) -> Response {
        if (res.isError()) {
          return BadRequest(res.error());
        }
        return OK("{\"rolled_over\":true}\n");
      });
  }

  hashmap<string, ExternalPoolActor*> pools_;
};


class RootStateProcess : public Process<RootStateProcess>
{
public:
  explicit RootStateProcess(ProviderControlProcess* control)
    : ProcessBase("state"),
      control_(control) {}

protected:
  void initialize() override
  {
    route("/", None(), [this](const Request& req) {
      return control_->queryState(req);
    });
  }

private:
  ProviderControlProcess* control_;
};

} // namespace


int main(int argc, char** argv)
{
  ProviderFlags flags;
  Try<flags::Warnings> load = flags.load("MEDIOS_EXTERNAL_PROVIDER_", argc, argv);

  if (flags.help) {
    cout << flags.usage() << endl;
    return EXIT_SUCCESS;
  }

  if (flags.version) {
    cout << "medios-external-provider " << MEDIOS_VERSION << endl;
    return EXIT_SUCCESS;
  }

  if (load.isError()) {
    cerr << flags.usage(load.error()) << endl;
    return EXIT_FAILURE;
  }

  if (flags.controller.isNone() || flags.work_dir.isNone()) {
    cerr << flags.usage("Required flags: --controller, --work_dir") << endl;
    return EXIT_FAILURE;
  }

  string effectivePoolsSpec;
  if (flags.pools.isSome()) {
    effectivePoolsSpec = flags.pools.get();
  } else if (flags.provider_name.isSome() &&
             flags.resource_name.isSome() &&
             flags.lifecycle.isSome() &&
             flags.capacity.isSome()) {
    effectivePoolsSpec =
      "name=" + flags.provider_name.get() +
      ",resource=" + flags.resource_name.get() +
      ",lifecycle=" + flags.lifecycle.get() +
      ",capacity=" + stringify(flags.capacity.get());
    if (flags.accounting_epoch.isSome()) {
      effectivePoolsSpec += ",epoch=" + flags.accounting_epoch.get();
    }
  } else {
    cerr << flags.usage(
                "Provide --pools or (--provider_name, --resource_name, "
                "--lifecycle, --capacity)")
         << endl;
    return EXIT_FAILURE;
  }

  ContentType wireContentType = ContentType::PROTOBUF;
  if (flags.content_type == "json" ||
      flags.content_type == medios::APPLICATION_JSON) {
    wireContentType = ContentType::JSON;
  } else if (flags.content_type == "protobuf" ||
             flags.content_type == medios::APPLICATION_PROTOBUF) {
    wireContentType = ContentType::PROTOBUF;
  } else {
    cerr << "Unsupported --content_type '" << flags.content_type << "'" << endl;
    return EXIT_FAILURE;
  }

  if (flags.ip.isSome()) {
    os::setenv("LIBPROCESS_IP", flags.ip.get());
  }
  if (flags.port.isSome()) {
    os::setenv("LIBPROCESS_PORT", stringify(flags.port.get()));
  }

  Try<Nothing> mkdir = os::mkdir(flags.work_dir.get());
  if (mkdir.isError()) {
    cerr << "Failed to create --work_dir '" << flags.work_dir.get()
         << "': " << mkdir.error() << endl;
    return EXIT_FAILURE;
  }

  Try<URL> controllerRpUrl = parseControllerRpUrl(flags.controller.get());
  if (controllerRpUrl.isError()) {
    cerr << "Invalid --controller '" << flags.controller.get()
         << "': " << controllerRpUrl.error() << endl;
    return EXIT_FAILURE;
  }

  Try<vector<PoolConfig>> poolConfigs = parsePoolConfigs(effectivePoolsSpec);
  if (poolConfigs.isError()) {
    cerr << "Invalid --pools: " << poolConfigs.error() << endl;
    return EXIT_FAILURE;
  }

  process::initialize("medios-external-provider");
  medios::internal::logging::initialize(argv[0], false, flags);

  Option<string> authToken;
  if (flags.principal.isSome() && flags.secret.isSome()) {
    authToken =
      "Basic " +
      base64::encode(flags.principal.get() + ":" + flags.secret.get());
  }

  vector<std::unique_ptr<ExternalPoolActor>> ownedPools;
  hashmap<string, ExternalPoolActor*> poolMap;
  for (const PoolConfig& cfg : poolConfigs.get()) {
    if (poolMap.contains(cfg.name)) {
      cerr << "Duplicate pool name '" << cfg.name << "'" << endl;
      return EXIT_FAILURE;
    }
    auto actor = std::make_unique<ExternalPoolActor>(
        cfg,
        controllerRpUrl.get(),
        flags.work_dir.get(),
        wireContentType,
        authToken);
    poolMap.put(cfg.name, actor.get());
    process::spawn(actor.get());
    ownedPools.push_back(std::move(actor));
  }

  ProviderControlProcess control(poolMap);
  process::spawn(&control);

  RootStateProcess rootState(&control);
  process::spawn(&rootState);

  atomicPrintln(
      "External provider service started on " + stringify(process::address()) +
      " hosting " + stringify(ownedPools.size()) + " pool(s)");

  process::wait(&control);

  process::terminate(&rootState);
  process::wait(&rootState);

  for (auto& actor : ownedPools) {
    process::terminate(actor.get());
    process::wait(actor.get());
  }

  return EXIT_SUCCESS;
}
