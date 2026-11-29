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

#include <stdint.h>

#include <array>
#include <cmath>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <queue>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <medios/version.hpp>

#include <medios/v1/medios.hpp>
#include <medios/v1/resource_provider.hpp>
#include <medios/v1/resources.hpp>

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
#include <stout/exit.hpp>
#include <stout/flags.hpp>
#include <stout/foreach.hpp>
#include <stout/json.hpp>
#include <stout/lambda.hpp>
#include <stout/nothing.hpp>
#include <stout/option.hpp>
#include <stout/os.hpp>
#include <stout/path.hpp>
#include <stout/protobuf.hpp>
#include <stout/stringify.hpp>
#include <stout/strings.hpp>
#include <stout/try.hpp>
#include <stout/uuid.hpp>

#include "common/http.hpp"
#include "logging/flags.hpp"
#include "logging/logging.hpp"
#include "resource_provider/detector.hpp"

namespace http = process::http;

using std::cerr;
using std::cout;
using std::endl;
using std::map;
using std::queue;
using std::string;
using std::vector;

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
using medios::v1::UUID;
using medios::v1::Value;

using medios::v1::resource_provider::Call;
using medios::v1::resource_provider::Driver;
using medios::v1::resource_provider::Event;

using process::Future;
using process::HELP;
using process::Owned;
using process::Process;
using process::ProcessBase;
using process::TLDR;
using process::defer;
using process::spawn;
using process::wait;

namespace {

// Portable SHA-256 + RFC 2104 HMAC-SHA256 for task-scoped reservation tokens
// without introducing external runtime dependencies (FAC3-0022).
class Sha256
{
public:
  static std::array<uint8_t, 32> digest(const uint8_t* data, size_t len)
  {
    static constexpr std::array<uint32_t, 64> k = {
      0x428a2f98u, 0x71374491u, 0xb5c0fbcfu, 0xe9b5dba5u,
      0x3956c25bu, 0x59f111f1u, 0x923f82a4u, 0xab1c5ed5u,
      0xd807aa98u, 0x12835b01u, 0x243185beu, 0x550c7dc3u,
      0x72be5d74u, 0x80deb1feu, 0x9bdc06a7u, 0xc19bf174u,
      0xe49b69c1u, 0xefbe4786u, 0x0fc19dc6u, 0x240ca1ccu,
      0x2de92c6fu, 0x4a7484aau, 0x5cb0a9dcu, 0x76f988dau,
      0x983e5152u, 0xa831c66du, 0xb00327c8u, 0xbf597fc7u,
      0xc6e00bf3u, 0xd5a79147u, 0x06ca6351u, 0x14292967u,
      0x27b70a85u, 0x2e1b2138u, 0x4d2c6dfcu, 0x53380d13u,
      0x650a7354u, 0x766a0abbu, 0x81c2c92eu, 0x92722c85u,
      0xa2bfe8a1u, 0xa81a664bu, 0xc24b8b70u, 0xc76c51a3u,
      0xd192e819u, 0xd6990624u, 0xf40e3585u, 0x106aa070u,
      0x19a4c116u, 0x1e376c08u, 0x2748774cu, 0x34b0bcb5u,
      0x391c0cb3u, 0x4ed8aa4au, 0x5b9cca4fu, 0x682e6ff3u,
      0x748f82eeu, 0x78a5636fu, 0x84c87814u, 0x8cc70208u,
      0x90befffau, 0xa4506cebu, 0xbef9a3f7u, 0xc67178f2u
    };

    std::array<uint32_t, 8> h = {
      0x6a09e667u, 0xbb67ae85u, 0x3c6ef372u, 0xa54ff53au,
      0x510e527fu, 0x9b05688cu, 0x1f83d9abu, 0x5be0cd19u
    };

    const uint64_t bitLen = static_cast<uint64_t>(len) * 8u;
    size_t paddedLen = len + 1u + 8u;
    if (paddedLen % 64u != 0u) {
      paddedLen += 64u - (paddedLen % 64u);
    }

    vector<uint8_t> msg(paddedLen, 0u);
    if (len > 0u) {
      std::memcpy(msg.data(), data, len);
    }
    msg[len] = 0x80u;
    for (int i = 0; i < 8; ++i) {
      msg[paddedLen - 1u - static_cast<size_t>(i)] =
        static_cast<uint8_t>((bitLen >> (8 * i)) & 0xffu);
    }

    auto rotr = [](uint32_t x, uint32_t n) -> uint32_t {
      return (x >> n) | (x << (32u - n));
    };

    for (size_t chunk = 0; chunk < paddedLen; chunk += 64u) {
      std::array<uint32_t, 64> w{};
      for (size_t i = 0; i < 16u; ++i) {
        const size_t off = chunk + i * 4u;
        w[i] = (static_cast<uint32_t>(msg[off]) << 24u) |
               (static_cast<uint32_t>(msg[off + 1u]) << 16u) |
               (static_cast<uint32_t>(msg[off + 2u]) << 8u) |
               static_cast<uint32_t>(msg[off + 3u]);
      }
      for (size_t i = 16u; i < 64u; ++i) {
        const uint32_t s0 =
          rotr(w[i - 15u], 7u) ^ rotr(w[i - 15u], 18u) ^ (w[i - 15u] >> 3u);
        const uint32_t s1 =
          rotr(w[i - 2u], 17u) ^ rotr(w[i - 2u], 19u) ^ (w[i - 2u] >> 10u);
        w[i] = w[i - 16u] + s0 + w[i - 7u] + s1;
      }

      uint32_t a = h[0];
      uint32_t b = h[1];
      uint32_t c = h[2];
      uint32_t d = h[3];
      uint32_t e = h[4];
      uint32_t f = h[5];
      uint32_t g = h[6];
      uint32_t hh = h[7];

      for (size_t i = 0; i < 64u; ++i) {
        const uint32_t S1 = rotr(e, 6u) ^ rotr(e, 11u) ^ rotr(e, 25u);
        const uint32_t ch = (e & f) ^ ((~e) & g);
        const uint32_t temp1 = hh + S1 + ch + k[i] + w[i];
        const uint32_t S0 = rotr(a, 2u) ^ rotr(a, 13u) ^ rotr(a, 22u);
        const uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
        const uint32_t temp2 = S0 + maj;

        hh = g;
        g = f;
        f = e;
        e = d + temp1;
        d = c;
        c = b;
        b = a;
        a = temp1 + temp2;
      }

      h[0] += a;
      h[1] += b;
      h[2] += c;
      h[3] += d;
      h[4] += e;
      h[5] += f;
      h[6] += g;
      h[7] += hh;
    }

    std::array<uint8_t, 32> out{};
    for (size_t i = 0; i < 8u; ++i) {
      out[i * 4u] = static_cast<uint8_t>((h[i] >> 24u) & 0xffu);
      out[i * 4u + 1u] = static_cast<uint8_t>((h[i] >> 16u) & 0xffu);
      out[i * 4u + 2u] = static_cast<uint8_t>((h[i] >> 8u) & 0xffu);
      out[i * 4u + 3u] = static_cast<uint8_t>(h[i] & 0xffu);
    }
    return out;
  }
};


string bytesToHex(const uint8_t* bytes, size_t len)
{
  std::ostringstream out;
  out << std::hex << std::setfill('0');
  for (size_t i = 0; i < len; ++i) {
    out << std::setw(2) << static_cast<unsigned int>(bytes[i]);
  }
  return out.str();
}


string bytesToHex(const string& raw)
{
  return bytesToHex(reinterpret_cast<const uint8_t*>(raw.data()), raw.size());
}


string hmacSha256Hex(const string& key, const string& message)
{
  std::array<uint8_t, 64> keyBlock{};
  if (key.size() > 64u) {
    const auto hashed = Sha256::digest(
        reinterpret_cast<const uint8_t*>(key.data()), key.size());
    std::memcpy(keyBlock.data(), hashed.data(), hashed.size());
  } else if (!key.empty()) {
    std::memcpy(keyBlock.data(), key.data(), key.size());
  }

  std::array<uint8_t, 64> oKeyPad{};
  vector<uint8_t> innerInput(64u + message.size(), 0u);
  for (size_t i = 0; i < 64u; ++i) {
    oKeyPad[i] = static_cast<uint8_t>(keyBlock[i] ^ 0x5cu);
    innerInput[i] = static_cast<uint8_t>(keyBlock[i] ^ 0x36u);
  }
  if (!message.empty()) {
    std::memcpy(innerInput.data() + 64u, message.data(), message.size());
  }

  const auto innerHash = Sha256::digest(innerInput.data(), innerInput.size());
  std::array<uint8_t, 96> outerInput{};
  std::memcpy(outerInput.data(), oKeyPad.data(), 64u);
  std::memcpy(outerInput.data() + 64u, innerHash.data(), 32u);

  const auto mac = Sha256::digest(outerInput.data(), outerInput.size());
  return bytesToHex(mac.data(), mac.size());
}


bool constantTimeEquals(const string& left, const string& right)
{
  if (left.size() != right.size()) {
    return false;
  }
  uint8_t diff = 0u;
  for (size_t i = 0; i < left.size(); ++i) {
    diff |= static_cast<uint8_t>(left[i] ^ right[i]);
  }
  return diff == 0u;
}


Try<http::URL> parseControllerRpUrl(const string& rawController)
{
  string trimmed = strings::trim(rawController);
  if (trimmed.empty()) {
    return Error("--controller must not be empty");
  }

  if (!strings::startsWith(trimmed, "http://") &&
      !strings::startsWith(trimmed, "https://")) {
    trimmed = "http://" + trimmed;
  }

  while (strings::endsWith(trimmed, "/")) {
    trimmed.pop_back();
  }

  if (!strings::endsWith(trimmed, "/api/v1/resource_provider")) {
    trimmed += "/api/v1/resource_provider";
  }

  return http::URL::parse(trimmed);
}


Resource makeProviderScalarResource(
    const string& name,
    double value,
    const ResourceProviderID& providerId)
{
  Resource resource;
  resource.set_name(name);
  resource.set_type(Value::SCALAR);
  resource.mutable_scalar()->set_value(value);
  resource.mutable_provider_id()->CopyFrom(providerId);
  return resource;
}


class Flags : public virtual medios::internal::logging::Flags
{
public:
  Flags()
  {
    add(&Flags::controller,
        "controller",
        "Address or URL of the leading Medios controller (e.g., 127.0.0.1:5050).");

    add(&Flags::work_dir,
        "work_dir",
        "Directory where durable provider state is persisted.");

    add(&Flags::provider_type,
        "provider_type",
        "ResourceProviderInfo.type identifier.",
        "org.medios.rp.external.reference");

    add(&Flags::provider_name,
        "provider_name",
        "Unique ResourceProviderInfo.name for this external provider.");

    add(&Flags::resource_name,
        "resource_name",
        "Scalar resource name advertised by this provider (e.g., api_credits).");

    add(&Flags::lifecycle,
        "lifecycle",
        "External resource lifecycle: REUSABLE or CONSUMABLE.");

    add(&Flags::capacity,
        "capacity",
        "Initial scalar capacity when creating a new provider ledger.");

    add(&Flags::accounting_epoch,
        "accounting_epoch",
        "Optional initial accounting epoch / billing window identifier.");

    add(&Flags::required_node_attributes,
        "required_node_attributes",
        "Optional semicolon-separated name:value text attributes that an\n"
        "eligible compute node must carry when pairing with this provider.");

    add(&Flags::usage_binding_mode,
        "usage_binding_mode",
        "Workload-to-reservation usage binding mode:\n"
        "  COOPERATIVE: trusted single-tenant jobs settle by (epoch, claim_id)\n"
        "  TOKEN:       requires task-scoped HMAC-SHA256 binding_token on settle",
        "COOPERATIVE");

    add(&Flags::token_secret,
        "token_secret",
        "Shared HMAC secret required when --usage_binding_mode=TOKEN.");

    add(&Flags::ip,
        "ip",
        "IP address to bind the provider control HTTP server.",
        "127.0.0.1");

    add(&Flags::port,
        "port",
        "TCP port to bind the provider control HTTP server (0 for ephemeral).",
        0);

    add(&Flags::content_type,
        "content_type",
        "Wire content type for /api/v1/resource_provider: protobuf or json.",
        "protobuf");

    add(&Flags::principal,
        "principal",
        "Optional HTTP Basic authentication principal for the controller.");

    add(&Flags::secret,
        "secret",
        "Optional HTTP Basic authentication secret for the controller.");

    add(&Flags::version,
        "version",
        "Print version and exit.",
        false);
  }

  Option<string> controller;
  Option<string> work_dir;
  string provider_type;
  Option<string> provider_name;
  Option<string> resource_name;
  Option<string> lifecycle;
  Option<double> capacity;
  Option<string> accounting_epoch;
  Option<string> required_node_attributes;
  string usage_binding_mode;
  Option<string> token_secret;
  string ip;
  uint16_t port;
  string content_type;
  Option<string> principal;
  Option<string> secret;
  bool version;
};


struct DurableClaim
{
  string claimId;
  string epoch;
  double reserved = 0.0;
  double settledSpend = 0.0;
  bool settled = false;
  bool releasedPreDispatch = false;
  string operationUuidHex;
  string bindingToken;
};


enum class UsageBindingMode
{
  COOPERATIVE,
  TOKEN
};


class ExternalResourceProviderDaemon
  : public Process<ExternalResourceProviderDaemon>
{
public:
  ExternalResourceProviderDaemon(
      const http::URL& _controllerUrl,
      const string& _workDir,
      const ResourceProviderInfo& _initialInfo,
      const string& _resourceName,
      double _initialCapacity,
      UsageBindingMode _bindingMode,
      const Option<string>& _tokenSecret,
      ContentType _contentType,
      const Option<string>& _authHeader)
    : ProcessBase("provider"),
      controllerUrl(_controllerUrl),
      workDir(_workDir),
      stateFilePath(path::join(_workDir, "provider_state.json")),
      info(_initialInfo),
      resourceName(_resourceName),
      balance(_initialCapacity),
      currentEpoch(_initialInfo.external().has_accounting_epoch()
                     ? Option<string>(_initialInfo.external().accounting_epoch())
                     : None()),
      resourceVersion(id::UUID::random()),
      bindingMode(_bindingMode),
      tokenSecret(_tokenSecret),
      contentType(_contentType),
      authHeader(_authHeader) {}

  Try<Nothing> loadOrInitializeState()
  {
    Try<Nothing> mkdir = os::mkdir(workDir);
    if (mkdir.isError()) {
      return Error(
          "Failed to create --work_dir '" + workDir + "': " + mkdir.error());
    }

    if (!os::exists(stateFilePath)) {
      return checkpointState();
    }

    Try<string> raw = os::read(stateFilePath);
    if (raw.isError()) {
      return Error(
          "Failed to read '" + stateFilePath + "': " + raw.error());
    }

    Try<JSON::Object> parsed = JSON::parse<JSON::Object>(raw.get());
    if (parsed.isError()) {
      return Error(
          "Failed to parse '" + stateFilePath + "': " + parsed.error());
    }

    const JSON::Object& root = parsed.get();

    Result<JSON::String> persistedResName =
      root.at<JSON::String>("resource_name");
    if (!persistedResName.isSome() ||
        persistedResName->value != resourceName) {
      return Error(
          "Persisted resource_name does not match --resource_name '" +
          resourceName + "'");
    }

    Result<JSON::String> persistedLifecycle =
      root.at<JSON::String>("lifecycle");
    const string expectedLifecycle =
      ResourceProviderInfo::ExternalInfo::Lifecycle_Name(
          info.external().lifecycle());
    if (!persistedLifecycle.isSome() ||
        persistedLifecycle->value != expectedLifecycle) {
      return Error(
          "Persisted lifecycle does not match --lifecycle '" +
          expectedLifecycle + "'");
    }

    Result<JSON::String> persistedId = root.at<JSON::String>("provider_id");
    if (persistedId.isSome() && !persistedId->value.empty()) {
      info.mutable_id()->set_value(persistedId->value);
    }

    Result<JSON::String> persistedVer =
      root.at<JSON::String>("resource_version_uuid");
    if (!persistedVer.isSome()) {
      return Error("Persisted state missing resource_version_uuid");
    }
    Try<id::UUID> verUuid = id::UUID::fromString(persistedVer->value);
    if (verUuid.isError()) {
      return Error(
          "Invalid persisted resource_version_uuid: " + verUuid.error());
    }
    resourceVersion = verUuid.get();

    Result<JSON::String> persistedEpoch =
      root.at<JSON::String>("accounting_epoch");
    if (persistedEpoch.isSome() && !persistedEpoch->value.empty()) {
      currentEpoch = persistedEpoch->value;
      info.mutable_external()->set_accounting_epoch(persistedEpoch->value);
    } else {
      currentEpoch = None();
      info.mutable_external()->clear_accounting_epoch();
    }

    Result<JSON::Number> persistedBalance =
      root.at<JSON::Number>("available_balance");
    if (!persistedBalance.isSome()) {
      return Error("Persisted state missing available_balance");
    }
    balance = persistedBalance->as<double>();

    Result<JSON::Number> persistedFenced =
      root.at<JSON::Number>("fenced_stale_operations");
    if (persistedFenced.isSome()) {
      fencedStaleOperations = persistedFenced->as<uint64_t>();
    }

    Result<JSON::Number> persistedReleases =
      root.at<JSON::Number>("release_consumable_operations");
    if (persistedReleases.isSome()) {
      releaseConsumableOperations = persistedReleases->as<uint64_t>();
    }

    claimsByKey.clear();
    Result<JSON::Array> claimsArr = root.at<JSON::Array>("claims");
    if (claimsArr.isSome()) {
      foreach (const JSON::Value& val, claimsArr->values) {
        if (!val.is<JSON::Object>()) {
          return Error("Invalid entry in persisted claims array");
        }
        const JSON::Object& obj = val.as<JSON::Object>();
        DurableClaim c;
        c.claimId = obj.at<JSON::String>("claim_id")->value;
        c.epoch = obj.at<JSON::String>("epoch")->value;
        c.reserved = obj.at<JSON::Number>("reserved")->as<double>();
        c.settledSpend = obj.at<JSON::Number>("settled_spend")->as<double>();
        c.settled = obj.at<JSON::Boolean>("settled")->value;
        c.releasedPreDispatch =
          obj.at<JSON::Boolean>("released_pre_dispatch")->value;
        c.operationUuidHex =
          obj.at<JSON::String>("operation_uuid_hex")->value;
        Result<JSON::String> tok = obj.at<JSON::String>("binding_token");
        if (tok.isSome()) {
          c.bindingToken = tok->value;
        }
        claimsByKey[c.epoch + ":" + c.claimId] = c;
      }
    }

    operationHistoryByHex.clear();
    Result<JSON::Array> opsArr = root.at<JSON::Array>("operation_history");
    if (opsArr.isSome()) {
      foreach (const JSON::Value& val, opsArr->values) {
        Try<Operation> parsedOp = ::protobuf::parse<Operation>(val);
        if (parsedOp.isError()) {
          return Error(
              "Failed to parse persisted Operation: " + parsedOp.error());
        }
        operationHistoryByHex[bytesToHex(parsedOp->uuid().value())] =
          parsedOp.get();
      }
    }

    unackedOperationsByHex.clear();
    Result<JSON::Array> unackedArr = root.at<JSON::Array>("unacked_operations");
    if (unackedArr.isSome()) {
      foreach (const JSON::Value& val, unackedArr->values) {
        if (!val.is<JSON::String>()) {
          return Error("Invalid entry in unacked_operations");
        }
        const string hexKey = val.as<JSON::String>().value;
        if (operationHistoryByHex.count(hexKey)) {
          unackedOperationsByHex[hexKey] = operationHistoryByHex.at(hexKey);
        }
      }
    }

    LOG(INFO) << "Recovered external resource provider state from '"
              << stateFilePath << "' (provider_id="
              << (info.has_id() ? info.id().value() : "<unassigned>")
              << ", available_balance=" << balance
              << ", claims=" << claimsByKey.size()
              << ", unacked_ops=" << unackedOperationsByHex.size() << ")";
    return Nothing();
  }

protected:
  void initialize() override
  {
    route("/state",
          HELP(TLDR("Return JSON snapshot of provider state and claims.")),
          &ExternalResourceProviderDaemon::handleGetState);

    route("/settle",
          HELP(TLDR("Settle actual spend for a reserved consumable claim.")),
          &ExternalResourceProviderDaemon::handleSettle);

    route("/issue_token",
          HELP(TLDR("Return task-scoped binding token for a reserved claim.")),
          &ExternalResourceProviderDaemon::handleIssueToken);

    route("/refill",
          HELP(TLDR("Add rolling capacity to the external resource pool.")),
          &ExternalResourceProviderDaemon::handleRefill);

    route("/rollover",
          HELP(TLDR("Roll over to a new accounting epoch and balance.")),
          &ExternalResourceProviderDaemon::handleRollover);

    cout << "External resource provider started on " << self().address << endl;
    LOG(INFO) << "External resource provider started on " << self().address
              << ", connecting to " << controllerUrl;

    driver.reset(new Driver(
        Owned<EndpointDetector>(new ConstantEndpointDetector(controllerUrl)),
        contentType,
        defer(self(), &Self::onConnected),
        defer(self(), &Self::onDisconnected),
        defer(self(), &Self::onEvents, lambda::_1),
        authHeader));

    driver->start();
  }

  void finalize() override
  {
    driver.reset();
  }

private:
  string computeBindingToken(
      const string& epoch,
      const string& claimId,
      double reserved) const
  {
    std::ostringstream payload;
    payload << (info.has_id() ? info.id().value() : info.name())
            << ":" << epoch << ":" << claimId << ":"
            << std::fixed << std::setprecision(6) << reserved;

    if (bindingMode == UsageBindingMode::TOKEN) {
      CHECK_SOME(tokenSecret);
      return hmacSha256Hex(tokenSecret.get(), payload.str());
    }
    return "coop:" + payload.str();
  }

  Try<Nothing> checkpointState() const
  {
    JSON::Object root;
    if (info.has_id()) {
      root.values["provider_id"] = info.id().value();
    }
    root.values["provider_type"] = info.type();
    root.values["provider_name"] = info.name();
    root.values["resource_name"] = resourceName;
    root.values["lifecycle"] =
      ResourceProviderInfo::ExternalInfo::Lifecycle_Name(
          info.external().lifecycle());
    root.values["resource_version_uuid"] = resourceVersion.toString();
    if (currentEpoch.isSome()) {
      root.values["accounting_epoch"] = currentEpoch.get();
    }
    root.values["available_balance"] = balance;
    root.values["fenced_stale_operations"] = fencedStaleOperations;
    root.values["release_consumable_operations"] = releaseConsumableOperations;

    JSON::Array claimsArr;
    foreach (const auto& kv, claimsByKey) {
      const DurableClaim& c = kv.second;
      JSON::Object obj;
      obj.values["claim_id"] = c.claimId;
      obj.values["epoch"] = c.epoch;
      obj.values["reserved"] = c.reserved;
      obj.values["settled_spend"] = c.settledSpend;
      obj.values["settled"] = c.settled;
      obj.values["released_pre_dispatch"] = c.releasedPreDispatch;
      obj.values["operation_uuid_hex"] = c.operationUuidHex;
      obj.values["binding_token"] = c.bindingToken;
      claimsArr.values.push_back(std::move(obj));
    }
    root.values["claims"] = std::move(claimsArr);

    JSON::Array opsArr;
    foreach (const auto& kv, operationHistoryByHex) {
      opsArr.values.push_back(JSON::protobuf(kv.second));
    }
    root.values["operation_history"] = std::move(opsArr);

    JSON::Array unackedArr;
    foreach (const auto& kv, unackedOperationsByHex) {
      unackedArr.values.push_back(JSON::String(kv.first));
    }
    root.values["unacked_operations"] = std::move(unackedArr);

    const string tmpPath = stateFilePath + ".tmp";
    Try<Nothing> write = os::write(tmpPath, stringify(root) + "\n");
    if (write.isError()) {
      return Error(
          "Failed to write staging state '" + tmpPath + "': " + write.error());
    }

    Try<Nothing> rename = os::rename(tmpPath, stateFilePath);
    if (rename.isError()) {
      return Error(
          "Failed to atomically commit '" + stateFilePath + "': " +
          rename.error());
    }

    return Nothing();
  }

  void onConnected()
  {
    subscribed = false;

    Call call;
    call.set_type(Call::SUBSCRIBE);
    call.mutable_subscribe()->mutable_resource_provider_info()->CopyFrom(info);
    driver->send(call);
  }

  void onDisconnected()
  {
    subscribed = false;
    LOG(WARNING) << "Disconnected from controller " << controllerUrl;
  }

  void onEvents(const queue<Event>& incoming)
  {
    queue<Event> events = incoming;
    while (!events.empty()) {
      const Event event = events.front();
      events.pop();

      switch (event.type()) {
        case Event::SUBSCRIBED: {
          const ResourceProviderID& id = event.subscribed().provider_id();
          info.mutable_id()->CopyFrom(id);
          subscribed = true;
          if (event.subscribed().has_controller_id()) {
            activeControllerId = event.subscribed().controller_id();
          }

          Try<Nothing> ckpt = checkpointState();
          CHECK_SOME(ckpt) << ckpt.error();

          driver->send(buildUpdateStateCall());

          cout << "Subscribed external resource provider " << id.value()
               << " with controller " << activeControllerId.getOrElse("")
               << endl;
          LOG(INFO) << "Subscribed external resource provider " << id.value()
                    << " with controller " << activeControllerId.getOrElse("");
          break;
        }

        case Event::APPLY_OPERATION: {
          handleApplyOperation(event.apply_operation());
          break;
        }

        case Event::ACKNOWLEDGE_OPERATION_STATUS: {
          const string hexKey = bytesToHex(
              event.acknowledge_operation_status().operation_uuid().value());
          if (unackedOperationsByHex.erase(hexKey) > 0u) {
            Try<Nothing> ckpt = checkpointState();
            CHECK_SOME(ckpt) << ckpt.error();
          }
          break;
        }

        case Event::RECONCILE_OPERATIONS: {
          foreach (
              const UUID& opUuid,
              event.reconcile_operations().operation_uuids()) {
            const string hexKey = bytesToHex(opUuid.value());
            if (operationHistoryByHex.count(hexKey)) {
              const Operation& op = operationHistoryByHex.at(hexKey);
              driver->send(buildStatusCall(
                  op.has_framework_id()
                    ? Option<medios::v1::FrameworkID>(op.framework_id())
                    : None(),
                  opUuid,
                  op.latest_status()));
            } else {
              OperationStatus dropped = makeOperationStatus(
                  medios::v1::OPERATION_DROPPED,
                  Offer::Operation(),
                  "Operation unknown to external provider upon reconciliation");
              driver->send(buildStatusCall(None(), opUuid, dropped));
            }
          }
          break;
        }

        case Event::PUBLISH_RESOURCES: {
          LOG(WARNING)
            << "Ignoring unexpected PUBLISH_RESOURCES on external provider";
          break;
        }

        case Event::TEARDOWN: {
          LOG(INFO) << "Received TEARDOWN from controller; exiting";
          subscribed = false;
          terminate(self());
          break;
        }

        case Event::UNKNOWN: {
          LOG(WARNING) << "Ignoring UNKNOWN resource provider event";
          break;
        }
      }
    }
  }

  void handleApplyOperation(const Event::ApplyOperation& apply)
  {
    // Single-writer controller fencing: reject stale split-brain writers.
    if (activeControllerId.isSome() &&
        (!apply.has_controller_id() ||
         apply.controller_id() != activeControllerId.get())) {
      ++fencedStaleOperations;
      Try<Nothing> ckpt = checkpointState();
      CHECK_SOME(ckpt) << ckpt.error();
      LOG(WARNING) << "Fenced stale APPLY_OPERATION from obsolete controller '"
                   << (apply.has_controller_id() ? apply.controller_id() : "")
                   << "' (active controller='" << activeControllerId.get()
                   << "')";
      return;
    }

    const string opHex = bytesToHex(apply.operation_uuid().value());
    const Option<medios::v1::FrameworkID> fwId = apply.has_framework_id()
      ? Option<medios::v1::FrameworkID>(apply.framework_id())
      : None();

    // Idempotent retry by operation_uuid.
    if (operationHistoryByHex.count(opHex)) {
      const Operation& prev = operationHistoryByHex.at(opHex);
      driver->send(buildStatusCall(
          fwId, apply.operation_uuid(), prev.latest_status()));
      return;
    }

    if (apply.resource_version_uuid().value() != resourceVersion.toBytes()) {
      OperationStatus dropped = makeOperationStatus(
          medios::v1::OPERATION_DROPPED,
          apply.info(),
          "Mismatched resource_version_uuid");
      driver->send(buildStatusCall(fwId, apply.operation_uuid(), dropped));
      return;
    }

    if (apply.info().type() == Offer::Operation::RESERVE_CONSUMABLE) {
      if (info.external().lifecycle() !=
            ResourceProviderInfo::ExternalInfo::CONSUMABLE) {
        OperationStatus failed = makeOperationStatus(
            medios::v1::OPERATION_FAILED,
            apply.info(),
            "RESERVE_CONSUMABLE is only supported on CONSUMABLE providers");
        driver->send(buildStatusCall(fwId, apply.operation_uuid(), failed));
        return;
      }

      const auto& reserve = apply.info().reserve_consumable();
      const double amount = reserve.resource().scalar().value();
      const string reqEpoch = reserve.has_accounting_epoch()
        ? reserve.accounting_epoch()
        : "";
      const string activeEpoch = currentEpoch.getOrElse("");

      if (reqEpoch != activeEpoch) {
        OperationStatus failed = makeOperationStatus(
            medios::v1::OPERATION_FAILED,
            apply.info(),
            "Accounting epoch mismatch ('" + reqEpoch + "' vs '" +
            activeEpoch + "')");
        driver->send(buildStatusCall(fwId, apply.operation_uuid(), failed));
        return;
      }

      const string claimKey = reqEpoch + ":" + reserve.claim_id();
      if (claimsByKey.count(claimKey)) {
        // Idempotent duplicate claim_id within the same accounting epoch.
        OperationStatus ok = makeOperationStatus(
            medios::v1::OPERATION_FINISHED, apply.info(), None());
        recordOperation(apply, ok);
        Try<Nothing> ckpt = checkpointState();
        CHECK_SOME(ckpt) << ckpt.error();
        driver->send(buildStatusCall(fwId, apply.operation_uuid(), ok));
        driver->send(buildUpdateStateCall());
        return;
      }

      if (amount <= 0.0 || amount > balance + 1e-9) {
        OperationStatus failed = makeOperationStatus(
            medios::v1::OPERATION_FAILED,
            apply.info(),
            "Insufficient consumable balance (requested " + stringify(amount) +
            ", available " + stringify(balance) + ")");
        driver->send(buildStatusCall(fwId, apply.operation_uuid(), failed));
        return;
      }

      balance -= amount;
      if (balance < 1e-9) {
        balance = 0.0;
      }

      DurableClaim claim;
      claim.claimId = reserve.claim_id();
      claim.epoch = reqEpoch;
      claim.reserved = amount;
      claim.operationUuidHex = opHex;
      claim.bindingToken =
        computeBindingToken(reqEpoch, reserve.claim_id(), amount);
      claimsByKey[claimKey] = claim;

      OperationStatus ok = makeOperationStatus(
          medios::v1::OPERATION_FINISHED, apply.info(), None());
      recordOperation(apply, ok);

      Try<Nothing> ckpt = checkpointState();
      CHECK_SOME(ckpt) << ckpt.error();

      driver->send(buildStatusCall(fwId, apply.operation_uuid(), ok));
      driver->send(buildUpdateStateCall());
      return;
    }

    if (apply.info().type() == Offer::Operation::RELEASE_CONSUMABLE) {
      const auto& release = apply.info().release_consumable();
      const string reqEpoch = release.has_accounting_epoch()
        ? release.accounting_epoch()
        : "";
      const string claimKey = reqEpoch + ":" + release.claim_id();

      if (claimsByKey.count(claimKey)) {
        DurableClaim& claim = claimsByKey.at(claimKey);
        if (!claim.releasedPreDispatch && !claim.settled) {
          claim.releasedPreDispatch = true;
          ++releaseConsumableOperations;
          if (currentEpoch.getOrElse("") == reqEpoch) {
            balance += claim.reserved;
          }
        }
      }

      OperationStatus ok = makeOperationStatus(
          medios::v1::OPERATION_FINISHED, apply.info(), None());
      recordOperation(apply, ok);

      Try<Nothing> ckpt = checkpointState();
      CHECK_SOME(ckpt) << ckpt.error();

      driver->send(buildStatusCall(fwId, apply.operation_uuid(), ok));
      driver->send(buildUpdateStateCall());
      return;
    }

    OperationStatus unsupported = makeOperationStatus(
        medios::v1::OPERATION_FAILED,
        apply.info(),
        "Unsupported operation type on external resource provider");
    driver->send(buildStatusCall(fwId, apply.operation_uuid(), unsupported));
  }

  OperationStatus makeOperationStatus(
      OperationState state,
      const Offer::Operation& opInfo,
      const Option<string>& message) const
  {
    CHECK(info.has_id());
    OperationStatus status;
    status.set_state(state);
    status.mutable_uuid()->set_value(id::UUID::random().toBytes());
    status.mutable_resource_provider_id()->CopyFrom(info.id());
    if (opInfo.has_id()) {
      status.mutable_operation_id()->CopyFrom(opInfo.id());
    }
    if (message.isSome()) {
      status.set_message(message.get());
    }
    return status;
  }

  void recordOperation(
      const Event::ApplyOperation& apply,
      const OperationStatus& status)
  {
    Operation op;
    if (apply.has_framework_id()) {
      op.mutable_framework_id()->CopyFrom(apply.framework_id());
    }
    op.mutable_info()->CopyFrom(apply.info());
    op.mutable_latest_status()->CopyFrom(status);
    op.mutable_uuid()->CopyFrom(apply.operation_uuid());

    const string opHex = bytesToHex(apply.operation_uuid().value());
    operationHistoryByHex[opHex] = op;
    unackedOperationsByHex[opHex] = op;
  }

  Call buildStatusCall(
      const Option<medios::v1::FrameworkID>& fwId,
      const UUID& opUuid,
      const OperationStatus& status) const
  {
    CHECK(info.has_id());
    Call call;
    call.set_type(Call::UPDATE_OPERATION_STATUS);
    call.mutable_resource_provider_id()->CopyFrom(info.id());

    Call::UpdateOperationStatus* upd = call.mutable_update_operation_status();
    if (fwId.isSome()) {
      upd->mutable_framework_id()->CopyFrom(fwId.get());
    }
    upd->mutable_status()->CopyFrom(status);
    upd->mutable_latest_status()->CopyFrom(status);
    upd->mutable_operation_uuid()->CopyFrom(opUuid);
    return call;
  }

  Call buildUpdateStateCall() const
  {
    CHECK(info.has_id());
    Call call;
    call.set_type(Call::UPDATE_STATE);
    call.mutable_resource_provider_id()->CopyFrom(info.id());

    Call::UpdateState* state = call.mutable_update_state();
    state->mutable_resource_version_uuid()->set_value(
        resourceVersion.toBytes());
    if (currentEpoch.isSome()) {
      state->set_accounting_epoch(currentEpoch.get());
    }
    if (balance > 0.0) {
      state->add_resources()->CopyFrom(
          makeProviderScalarResource(resourceName, balance, info.id()));
    }
    foreach (const auto& kv, unackedOperationsByHex) {
      state->add_operations()->CopyFrom(kv.second);
    }
    return call;
  }

  Future<http::Response> handleGetState(const http::Request&)
  {
    double totalReserved = 0.0;
    double totalSettledSpend = 0.0;

    JSON::Array claimsJson;
    foreach (const auto& kv, claimsByKey) {
      const DurableClaim& c = kv.second;
      if (!c.releasedPreDispatch) {
        totalReserved += c.reserved;
      }
      if (c.settled) {
        totalSettledSpend += c.settledSpend;
      }

      JSON::Object obj;
      obj.values["claim_id"] = c.claimId;
      obj.values["accounting_epoch"] = c.epoch;
      obj.values["reserved"] = c.reserved;
      obj.values["settled_spend"] = c.settledSpend;
      obj.values["settled"] = c.settled;
      obj.values["released_pre_dispatch"] = c.releasedPreDispatch;
      claimsJson.values.push_back(std::move(obj));
    }

    JSON::Object resp;
    resp.values["subscribed"] = subscribed;
    resp.values["provider_id"] = info.has_id() ? info.id().value() : "";
    resp.values["provider_type"] = info.type();
    resp.values["provider_name"] = info.name();
    resp.values["resource_name"] = resourceName;
    resp.values["lifecycle"] =
      ResourceProviderInfo::ExternalInfo::Lifecycle_Name(
          info.external().lifecycle());
    resp.values["usage_binding_mode"] =
      (bindingMode == UsageBindingMode::TOKEN) ? "TOKEN" : "COOPERATIVE";
    resp.values["active_controller_id"] = activeControllerId.getOrElse("");
    resp.values["accounting_epoch"] = currentEpoch.getOrElse("");
    resp.values["resource_version_uuid"] = resourceVersion.toString();
    resp.values["available_balance"] = balance;
    resp.values["total_reserved"] = totalReserved;
    resp.values["total_settled_spend"] = totalSettledSpend;
    resp.values["fenced_stale_operations"] = fencedStaleOperations;
    resp.values["release_consumable_operations"] = releaseConsumableOperations;
    resp.values["unacked_operations_count"] = unackedOperationsByHex.size();
    resp.values["claims_count"] = claimsByKey.size();
    resp.values["claims"] = std::move(claimsJson);

    return http::OK(resp);
  }

  Future<http::Response> handleIssueToken(const http::Request& request)
  {
    if (request.method != "POST") {
      return http::MethodNotAllowed({"POST"}, request.method);
    }

    Try<JSON::Object> body = JSON::parse<JSON::Object>(request.body);
    if (body.isError()) {
      return http::BadRequest("Invalid JSON body: " + body.error());
    }

    Result<JSON::String> claimId = body->at<JSON::String>("claim_id");
    if (!claimId.isSome() || claimId->value.empty()) {
      return http::BadRequest("Missing required string field 'claim_id'");
    }

    Result<JSON::String> epochField =
      body->at<JSON::String>("accounting_epoch");
    const string epoch = epochField.isSome()
      ? epochField->value
      : currentEpoch.getOrElse("");

    const string key = epoch + ":" + claimId->value;
    if (!claimsByKey.count(key)) {
      return http::NotFound("Unknown claim '" + key + "'");
    }

    const DurableClaim& claim = claimsByKey.at(key);
    JSON::Object out;
    out.values["claim_id"] = claim.claimId;
    out.values["accounting_epoch"] = claim.epoch;
    out.values["reserved"] = claim.reserved;
    out.values["binding_token"] = claim.bindingToken;
    return http::OK(out);
  }

  Future<http::Response> handleSettle(const http::Request& request)
  {
    if (request.method != "POST") {
      return http::MethodNotAllowed({"POST"}, request.method);
    }

    Try<JSON::Object> body = JSON::parse<JSON::Object>(request.body);
    if (body.isError()) {
      return http::BadRequest("Invalid JSON body: " + body.error());
    }

    Result<JSON::String> claimId = body->at<JSON::String>("claim_id");
    Result<JSON::Number> actualSpend = body->at<JSON::Number>("actual_spend");
    if (!claimId.isSome() || claimId->value.empty() || !actualSpend.isSome()) {
      return http::BadRequest(
          "Expected 'claim_id' (string) and 'actual_spend' (number)");
    }

    Result<JSON::String> epochField =
      body->at<JSON::String>("accounting_epoch");
    const string epoch = epochField.isSome()
      ? epochField->value
      : currentEpoch.getOrElse("");

    const string key = epoch + ":" + claimId->value;
    if (!claimsByKey.count(key)) {
      return http::NotFound("Unknown claim '" + key + "'");
    }

    DurableClaim& claim = claimsByKey.at(key);

    if (bindingMode == UsageBindingMode::TOKEN) {
      Result<JSON::String> providedToken =
        body->at<JSON::String>("binding_token");
      if (!providedToken.isSome() ||
          !constantTimeEquals(providedToken->value, claim.bindingToken)) {
        return http::Forbidden("Invalid or missing 'binding_token' for claim");
      }
    }

    const double spend = actualSpend->as<double>();
    if (spend < 0.0 || spend > claim.reserved + 1e-9) {
      return http::BadRequest(
          "actual_spend (" + stringify(spend) + ") must be within [0, " +
          stringify(claim.reserved) + "]");
    }

    if (claim.releasedPreDispatch) {
      return http::Conflict(
          "Claim '" + key + "' was already released before task dispatch");
    }

    if (claim.settled) {
      if (std::abs(claim.settledSpend - spend) <= 1e-9) {
        JSON::Object idem;
        idem.values["claim_id"] = claim.claimId;
        idem.values["accounting_epoch"] = claim.epoch;
        idem.values["settled_spend"] = claim.settledSpend;
        idem.values["available_balance"] = balance;
        idem.values["idempotent"] = true;
        return http::OK(idem);
      }
      return http::Conflict(
          "Claim '" + key + "' already settled at " +
          stringify(claim.settledSpend));
    }

    claim.settled = true;
    claim.settledSpend = spend;

    const double unused = std::max(0.0, claim.reserved - spend);
    const bool inCurrentEpoch = (currentEpoch.getOrElse("") == epoch);
    if (unused > 0.0 && inCurrentEpoch) {
      balance += unused;
    }

    Try<Nothing> ckpt = checkpointState();
    CHECK_SOME(ckpt) << ckpt.error();

    if (subscribed && unused > 0.0 && inCurrentEpoch) {
      driver->send(buildUpdateStateCall());
    }

    JSON::Object resp;
    resp.values["claim_id"] = claim.claimId;
    resp.values["accounting_epoch"] = claim.epoch;
    resp.values["reserved"] = claim.reserved;
    resp.values["settled_spend"] = claim.settledSpend;
    resp.values["released_unused"] = inCurrentEpoch ? unused : 0.0;
    resp.values["available_balance"] = balance;
    resp.values["idempotent"] = false;
    return http::OK(resp);
  }

  Future<http::Response> handleRefill(const http::Request& request)
  {
    if (request.method != "POST") {
      return http::MethodNotAllowed({"POST"}, request.method);
    }

    Try<JSON::Object> body = JSON::parse<JSON::Object>(request.body);
    if (body.isError()) {
      return http::BadRequest("Invalid JSON body: " + body.error());
    }

    Result<JSON::Number> delta = body->at<JSON::Number>("delta");
    if (!delta.isSome() || delta->as<double>() <= 0.0) {
      return http::BadRequest("Expected positive numeric 'delta'");
    }

    balance += delta->as<double>();
    Try<Nothing> ckpt = checkpointState();
    CHECK_SOME(ckpt) << ckpt.error();

    if (subscribed) {
      driver->send(buildUpdateStateCall());
    }

    JSON::Object resp;
    resp.values["available_balance"] = balance;
    return http::OK(resp);
  }

  Future<http::Response> handleRollover(const http::Request& request)
  {
    if (request.method != "POST") {
      return http::MethodNotAllowed({"POST"}, request.method);
    }

    Try<JSON::Object> body = JSON::parse<JSON::Object>(request.body);
    if (body.isError()) {
      return http::BadRequest("Invalid JSON body: " + body.error());
    }

    Result<JSON::String> nextEpoch =
      body->at<JSON::String>("accounting_epoch");
    Result<JSON::Number> nextCap = body->at<JSON::Number>("capacity");
    if (!nextEpoch.isSome() || nextEpoch->value.empty() ||
        !nextCap.isSome() || nextCap->as<double>() < 0.0) {
      return http::BadRequest(
          "Expected non-empty 'accounting_epoch' and non-negative 'capacity'");
    }

    currentEpoch = nextEpoch->value;
    info.mutable_external()->set_accounting_epoch(nextEpoch->value);
    balance = nextCap->as<double>();
    resourceVersion = id::UUID::random();

    Try<Nothing> ckpt = checkpointState();
    CHECK_SOME(ckpt) << ckpt.error();

    if (subscribed) {
      driver->send(buildUpdateStateCall());
    }

    JSON::Object resp;
    resp.values["accounting_epoch"] = currentEpoch.get();
    resp.values["available_balance"] = balance;
    resp.values["resource_version_uuid"] = resourceVersion.toString();
    return http::OK(resp);
  }

  const http::URL controllerUrl;
  const string workDir;
  const string stateFilePath;
  ResourceProviderInfo info;
  const string resourceName;
  double balance;
  Option<string> currentEpoch;
  id::UUID resourceVersion;
  const UsageBindingMode bindingMode;
  const Option<string> tokenSecret;
  const ContentType contentType;
  const Option<string> authHeader;

  bool subscribed = false;
  Option<string> activeControllerId;
  uint64_t fencedStaleOperations = 0;
  uint64_t releaseConsumableOperations = 0;

  map<string, DurableClaim> claimsByKey;
  map<string, Operation> operationHistoryByHex;
  map<string, Operation> unackedOperationsByHex;

  std::unique_ptr<Driver> driver;
};

} // namespace


int main(int argc, char** argv)
{
  GOOGLE_PROTOBUF_VERIFY_VERSION;

  Flags flags;
  Try<flags::Warnings> load = flags.load("MEDIOS_ERP_", argc, argv);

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

  if (flags.controller.isNone()) {
    cerr << flags.usage("Missing required option --controller") << endl;
    return EXIT_FAILURE;
  }
  if (flags.work_dir.isNone() || strings::trim(flags.work_dir.get()).empty()) {
    cerr << flags.usage("Missing required option --work_dir") << endl;
    return EXIT_FAILURE;
  }
  if (flags.provider_name.isNone() ||
      strings::trim(flags.provider_name.get()).empty()) {
    cerr << flags.usage("Missing required option --provider_name") << endl;
    return EXIT_FAILURE;
  }
  if (flags.resource_name.isNone() ||
      strings::trim(flags.resource_name.get()).empty()) {
    cerr << flags.usage("Missing required option --resource_name") << endl;
    return EXIT_FAILURE;
  }
  if (flags.lifecycle.isNone()) {
    cerr << flags.usage("Missing required option --lifecycle") << endl;
    return EXIT_FAILURE;
  }
  if (flags.capacity.isNone() || flags.capacity.get() < 0.0) {
    cerr << flags.usage(
        "Missing or negative required option --capacity") << endl;
    return EXIT_FAILURE;
  }

  ResourceProviderInfo::ExternalInfo::Lifecycle lifecycleEnum;
  if (!ResourceProviderInfo::ExternalInfo::Lifecycle_Parse(
          flags.lifecycle.get(), &lifecycleEnum)) {
    cerr << "Invalid --lifecycle '" << flags.lifecycle.get()
         << "'; expected REUSABLE or CONSUMABLE" << endl;
    return EXIT_FAILURE;
  }

  UsageBindingMode bindingMode = UsageBindingMode::COOPERATIVE;
  if (flags.usage_binding_mode == "COOPERATIVE") {
    bindingMode = UsageBindingMode::COOPERATIVE;
  } else if (flags.usage_binding_mode == "TOKEN") {
    bindingMode = UsageBindingMode::TOKEN;
    if (flags.token_secret.isNone() || flags.token_secret->empty()) {
      cerr << "--token_secret is required when --usage_binding_mode=TOKEN"
           << endl;
      return EXIT_FAILURE;
    }
  } else {
    cerr << "Invalid --usage_binding_mode '" << flags.usage_binding_mode
         << "'; expected COOPERATIVE or TOKEN" << endl;
    return EXIT_FAILURE;
  }

  ContentType contentType = ContentType::PROTOBUF;
  if (flags.content_type == "protobuf" ||
      flags.content_type == medios::APPLICATION_PROTOBUF) {
    contentType = ContentType::PROTOBUF;
  } else if (flags.content_type == "json" ||
             flags.content_type == medios::APPLICATION_JSON) {
    contentType = ContentType::JSON;
  } else {
    cerr << "Invalid --content_type '" << flags.content_type
         << "'; expected protobuf or json" << endl;
    return EXIT_FAILURE;
  }

  Try<http::URL> controllerUrl = parseControllerRpUrl(flags.controller.get());
  if (controllerUrl.isError()) {
    cerr << "Invalid --controller '" << flags.controller.get()
         << "': " << controllerUrl.error() << endl;
    return EXIT_FAILURE;
  }

  ResourceProviderInfo info;
  info.set_type(flags.provider_type);
  info.set_name(flags.provider_name.get());
  ResourceProviderInfo::ExternalInfo* ext = info.mutable_external();
  ext->set_lifecycle(lifecycleEnum);
  ext->set_requires_node_publish(false);
  if (flags.accounting_epoch.isSome() && !flags.accounting_epoch->empty()) {
    ext->set_accounting_epoch(flags.accounting_epoch.get());
  }

  if (flags.required_node_attributes.isSome() &&
      !flags.required_node_attributes->empty()) {
    foreach (const string& entry,
             strings::tokenize(flags.required_node_attributes.get(), ";")) {
      const vector<string> kv = strings::tokenize(entry, ":");
      if (kv.size() != 2u) {
        cerr << "Invalid --required_node_attributes entry '" << entry
             << "'; expected name:value" << endl;
        return EXIT_FAILURE;
      }
      Attribute* attr = ext->add_required_node_attributes();
      attr->set_name(kv[0]);
      attr->set_type(Value::TEXT);
      attr->mutable_text()->set_value(kv[1]);
    }
  }

  Option<string> authHeader = None();
  if (flags.principal.isSome()) {
    const string secret = flags.secret.getOrElse("");
    authHeader = "Basic " + base64::encode(flags.principal.get() + ":" + secret);
  }

  os::setenv("LIBPROCESS_IP", flags.ip);
  os::setenv("LIBPROCESS_PORT", stringify(flags.port));

  medios::internal::logging::initialize(argv[0], true, flags);
  foreach (const flags::Warning& warning, load->warnings) {
    LOG(WARNING) << warning.message;
  }

  process::initialize("provider");

  Owned<ExternalResourceProviderDaemon> daemon(
      new ExternalResourceProviderDaemon(
          controllerUrl.get(),
          flags.work_dir.get(),
          info,
          flags.resource_name.get(),
          flags.capacity.get(),
          bindingMode,
          flags.token_secret,
          contentType,
          authHeader));

  Try<Nothing> init = daemon->loadOrInitializeState();
  if (init.isError()) {
    cerr << init.error() << endl;
    return EXIT_FAILURE;
  }

  spawn(daemon.get());
  wait(daemon.get());

  return EXIT_SUCCESS;
}
