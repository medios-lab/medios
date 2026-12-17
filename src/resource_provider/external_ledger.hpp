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

#ifndef __RESOURCE_PROVIDER_EXTERNAL_LEDGER_HPP__
#define __RESOURCE_PROVIDER_EXTERNAL_LEDGER_HPP__

#include <algorithm>
#include <cmath>
#include <map>
#include <string>
#include <utility>

#include <stout/foreach.hpp>
#include <stout/json.hpp>
#include <stout/none.hpp>
#include <stout/option.hpp>
#include <stout/stringify.hpp>

namespace medios {
namespace resource_provider {

// Deterministic consumable budget ledger shared by `medios-external-provider`
// and in-process simulation/review pool harnesses.
//
// Claims are indexed by `(epoch, claim_id)` via length-prefixed composite keys
// so prior-epoch claims remain isolated across epoch rollovers while preserving
// idempotent replay within an epoch and conflict detection on settlement.
class ExternalConsumableLedger
{
public:
  struct ClaimEntry
  {
    std::string claimId;
    std::string epoch;
    double reserved = 0.0;
    double spent = 0.0;
    bool released = false;
    bool settled = false;
  };

  enum class ReserveStatus
  {
    COMMITTED_NEW,
    COMMITTED_IDEMPOTENT,
    DROPPED_EPOCH_MISMATCH,
    FAILED_INSUFFICIENT
  };

  struct ReserveOutcome
  {
    ReserveStatus status = ReserveStatus::COMMITTED_NEW;
    std::string message;
  };

  enum class SettleStatus
  {
    OK_NEW,
    OK_IDEMPOTENT,
    NOT_FOUND,
    BAD_REQUEST,
    CONFLICT
  };

  struct SettleOutcome
  {
    SettleStatus status = SettleStatus::OK_NEW;
    std::string message;
  };

  ExternalConsumableLedger() = default;

  ExternalConsumableLedger(
      double initialGrossCapacity,
      const Option<std::string>& initialEpoch)
    : grossCapacity_(initialGrossCapacity),
      epoch_(initialEpoch) {}

  static std::string makeKey(
      const std::string& epoch,
      const std::string& claimId)
  {
    return stringify(epoch.size()) + ":" + epoch + ":" + claimId;
  }

  double grossCapacity() const { return grossCapacity_; }
  const Option<std::string>& epoch() const { return epoch_; }
  const std::map<std::string, ClaimEntry>& claims() const { return claims_; }

  void setGrossCapacity(double capacity) { grossCapacity_ = capacity; }

  void setEpoch(const Option<std::string>& newEpoch) { epoch_ = newEpoch; }

  void rollover(const std::string& newEpoch, double newGrossCapacity)
  {
    epoch_ = newEpoch;
    grossCapacity_ = newGrossCapacity;
  }

  double available() const
  {
    double committed = 0.0;
    for (const auto& kv : claims_) {
      const ClaimEntry& claim = kv.second;
      if (epoch_.isNone() || claim.epoch == epoch_.get()) {
        committed += claim.released ? claim.spent : claim.reserved;
      }
    }
    return std::max(0.0, grossCapacity_ - committed);
  }

  ReserveOutcome reserve(
      const std::string& claimId,
      const std::string& opEpoch,
      double requested)
  {
    if (epoch_.isSome() && opEpoch != epoch_.get()) {
      return ReserveOutcome{
          ReserveStatus::DROPPED_EPOCH_MISMATCH,
          "Mismatched accounting_epoch"};
    }

    const std::string key = makeKey(opEpoch, claimId);
    if (claims_.count(key) > 0) {
      return ReserveOutcome{ReserveStatus::COMMITTED_IDEMPOTENT, ""};
    }

    if (available() + 1e-9 < requested) {
      return ReserveOutcome{
          ReserveStatus::FAILED_INSUFFICIENT,
          "Insufficient available consumable capacity"};
    }

    ClaimEntry entry;
    entry.claimId = claimId;
    entry.epoch = opEpoch;
    entry.reserved = requested;
    claims_.emplace(key, std::move(entry));
    return ReserveOutcome{ReserveStatus::COMMITTED_NEW, ""};
  }

  void eraseClaim(const std::string& opEpoch, const std::string& claimId)
  {
    claims_.erase(makeKey(opEpoch, claimId));
  }

  // Pre-dispatch `RELEASE_CONSUMABLE` compensation (`spent = 0, released = true,
  // settled = false`). Returns true iff an active reservation transitioned to
  // released.
  bool release(
      const std::string& claimId,
      const Option<std::string>& opEpoch = None())
  {
    ClaimEntry* target = findClaimMutable(claimId, opEpoch, true);
    if (target == nullptr || target->released) {
      return false;
    }

    target->spent = 0.0;
    target->released = true;
    target->settled = false;
    return true;
  }

  // Post-execution `/provider/settle`:
  // - First valid settlement (`0 <= spent <= reserved`): `OK_NEW` (`200`).
  // - Exact repeat `(claim_id, spent)` on an already-settled claim:
  //   `OK_IDEMPOTENT` (`200`).
  // - Mismatched `spent` on an already-settled or compensated claim:
  //   `CONFLICT` (`409`).
  SettleOutcome settle(
      const std::string& claimId,
      double spent,
      const Option<std::string>& targetEpoch = None())
  {
    ClaimEntry* target = findClaimMutable(claimId, targetEpoch, false);
    if (target == nullptr) {
      return SettleOutcome{
          SettleStatus::NOT_FOUND,
          "Unknown claim_id '" + claimId + "'"};
    }

    if (!std::isfinite(spent) || spent < 0.0) {
      return SettleOutcome{
          SettleStatus::BAD_REQUEST,
          "Spent amount must be non-negative"};
    }

    if (spent > target->reserved + 1e-9) {
      return SettleOutcome{
          SettleStatus::BAD_REQUEST,
          "Spent amount (" + stringify(spent) + ") exceeds reserved (" +
            stringify(target->reserved) + ")"};
    }

    const double clampedSpent = std::min(target->reserved, spent);
    if (target->released) {
      if (target->settled && std::abs(target->spent - clampedSpent) <= 1e-9) {
        return SettleOutcome{SettleStatus::OK_IDEMPOTENT, ""};
      }
      return SettleOutcome{
          SettleStatus::CONFLICT,
          "Claim '" + claimId + "' was already finalized with spent=" +
            stringify(target->spent)};
    }

    target->spent = clampedSpent;
    target->released = true;
    target->settled = true;
    return SettleOutcome{SettleStatus::OK_NEW, ""};
  }

  JSON::Array toJsonArray() const
  {
    JSON::Array claimsArr;
    for (const auto& kv : claims_) {
      const ClaimEntry& entry = kv.second;
      JSON::Object c;
      c.values["claim_id"] = entry.claimId;
      c.values["epoch"] = entry.epoch;
      c.values["reserved"] = entry.reserved;
      c.values["spent"] = entry.spent;
      c.values["released"] = entry.released;
      c.values["settled"] = entry.settled;
      claimsArr.values.push_back(std::move(c));
    }
    return claimsArr;
  }

  void loadJsonArray(const JSON::Array& savedClaims)
  {
    claims_.clear();
    for (const JSON::Value& v : savedClaims.values) {
      if (!v.is<JSON::Object>()) {
        continue;
      }
      const JSON::Object& c = v.as<JSON::Object>();
      Result<JSON::String> cid = c.at<JSON::String>("claim_id");
      if (!cid.isSome()) {
        continue;
      }

      ClaimEntry entry;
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
      Result<JSON::Boolean> cset = c.at<JSON::Boolean>("settled");
      if (cset.isSome()) {
        entry.settled = cset->value;
      } else {
        entry.settled = entry.released;
      }

      claims_[makeKey(entry.epoch, entry.claimId)] = std::move(entry);
    }
  }

  size_t activeClaimsCount() const
  {
    size_t count = 0;
    for (const auto& kv : claims_) {
      if (!kv.second.released && !kv.second.settled) {
        ++count;
      }
    }
    return count;
  }

  size_t settledClaimsCount() const
  {
    size_t count = 0;
    for (const auto& kv : claims_) {
      if (kv.second.settled) {
        ++count;
      }
    }
    return count;
  }

private:
  ClaimEntry* findClaimMutable(
      const std::string& claimId,
      const Option<std::string>& explicitEpoch,
      bool preferUnreleased)
  {
    if (explicitEpoch.isSome()) {
      auto it = claims_.find(makeKey(explicitEpoch.get(), claimId));
      return it != claims_.end() ? &it->second : nullptr;
    }

    if (epoch_.isSome()) {
      auto curIt = claims_.find(makeKey(epoch_.get(), claimId));
      if (curIt != claims_.end()) {
        return &curIt->second;
      }
    } else {
      auto emptyIt = claims_.find(makeKey("", claimId));
      if (emptyIt != claims_.end()) {
        return &emptyIt->second;
      }
    }

    ClaimEntry* fallback = nullptr;
    for (auto& kv : claims_) {
      if (kv.second.claimId == claimId) {
        if (preferUnreleased && !kv.second.released) {
          return &kv.second;
        }
        if (!preferUnreleased && !kv.second.released) {
          return &kv.second;
        }
        fallback = &kv.second;
      }
    }
    return fallback;
  }

  double grossCapacity_ = 0.0;
  Option<std::string> epoch_;
  std::map<std::string, ClaimEntry> claims_;
};

} // namespace resource_provider {
} // namespace medios {

#endif // __RESOURCE_PROVIDER_EXTERNAL_LEDGER_HPP__
