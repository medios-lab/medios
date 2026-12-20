// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

#include "modules/gpu/checkpoint.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include <stout/error.hpp>
#include <stout/foreach.hpp>
#include <stout/json.hpp>
#include <stout/option.hpp>
#include <stout/os/access.hpp>
#include <stout/os/close.hpp>
#include <stout/os/exists.hpp>
#include <stout/os/getenv.hpp>
#include <stout/os/realpath.hpp>
#include <stout/os/rm.hpp>
#include <stout/os/strerror.hpp>
#include <stout/os/write.hpp>
#include <stout/path.hpp>
#include <stout/result.hpp>
#include <stout/stringify.hpp>
#include <stout/strings.hpp>

using std::string;
using std::vector;

namespace medios {
namespace modules {
namespace gpu {

namespace {

// The 2^53 bound `isWholeClaim` and the units parser both use: every integer
// below it is exactly representable as a double, so a claim of that size
// round-trips through JSON without losing the value that decides how much of
// the resource was granted.
const double CLAIM_BOUND = 9007199254740992.0;
const off_t MAX_CHECKPOINT_BYTES = 64 * 1024;

} // namespace {


string allocationCheckpointPath(const string& containerDirectory)
{
  return path::join(containerDirectory, "gpu_allocation.checkpoint");
}


Try<Nothing> writeAllocationCheckpoint(
    const string& containerDirectory,
    const AllocationCheckpoint& allocation)
{
  struct stat dirStat;
  if (::lstat(containerDirectory.c_str(), &dirStat) != 0) {
    return Error(
        "Failed to stat checkpoint directory '" + containerDirectory + "': " +
        os::strerror(errno));
  }
  if (!S_ISDIR(dirStat.st_mode)) {
    return Error(
        "Checkpoint directory '" + containerDirectory +
        "' is not a real directory");
  }

  JSON::Array devices;
  foreach (const string& uuid, allocation.deviceUuids) {
    devices.values.push_back(uuid);
  }

  JSON::Object object;
  object.values["resource"] = allocation.resource;
  object.values["claim"] = allocation.claim;
  object.values["device_uuids"] = devices;
  object.values["whole"] = allocation.whole;

  const string path = allocationCheckpointPath(containerDirectory);
  const string tempPath = path + ".tmp";

  const int fd = ::open(
      tempPath.c_str(),
      O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW | O_CLOEXEC,
      S_IRUSR | S_IWUSR);
  if (fd < 0) {
    return Error(
        "Failed to open temporary allocation checkpoint '" + tempPath + "': " +
        os::strerror(errno));
  }

  Try<Nothing> written = os::write(fd, stringify(object));
  os::close(fd);
  if (written.isError()) {
    os::rm(tempPath);
    return Error(
        "Failed to write the allocation checkpoint '" + path + "': " +
        written.error());
  }

  if (::rename(tempPath.c_str(), path.c_str()) != 0) {
    const string err = os::strerror(errno);
    os::rm(tempPath);
    return Error(
        "Failed to atomically publish allocation checkpoint '" + path + "': " +
        err);
  }

  return Nothing();
}


Try<Option<AllocationCheckpoint>> readAllocationCheckpoint(
    const string& containerDirectory)
{
  const string path = allocationCheckpointPath(containerDirectory);

  const int fd = ::open(
      path.c_str(),
      O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
  if (fd < 0) {
    if (errno == ENOENT) {
      return None();
    }
    return Error(
        "Failed to open the allocation checkpoint '" + path + "': " +
        os::strerror(errno));
  }

  struct stat st;
  if (::fstat(fd, &st) != 0) {
    const string err = os::strerror(errno);
    os::close(fd);
    return Error(
        "Failed to stat the allocation checkpoint '" + path + "': " + err);
  }

  if (!S_ISREG(st.st_mode)) {
    os::close(fd);
    return Error(
        "The allocation checkpoint '" + path + "' is not a regular file");
  }

  if (st.st_uid != ::geteuid()) {
    os::close(fd);
    return Error(
        "The allocation checkpoint '" + path +
        "' is not owned by the node daemon user");
  }

  if (st.st_size < 0 || st.st_size > MAX_CHECKPOINT_BYTES) {
    os::close(fd);
    return Error(
        "The allocation checkpoint '" + path + "' exceeds maximum size");
  }

  string raw;
  raw.resize(static_cast<size_t>(st.st_size));
  size_t offset = 0;
  while (offset < raw.size()) {
    const ssize_t n = ::read(fd, &raw[offset], raw.size() - offset);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      const string err = os::strerror(errno);
      os::close(fd);
      return Error(
          "Failed to read the allocation checkpoint '" + path + "': " + err);
    }
    if (n == 0) {
      raw.resize(offset);
      break;
    }
    offset += static_cast<size_t>(n);
  }
  os::close(fd);

  Try<string> contents = raw;

  Try<JSON::Object> json = JSON::parse<JSON::Object>(*contents);
  if (json.isError()) {
    return Error(
        "The allocation checkpoint '" + path + "' is not a JSON object: " +
        json.error());
  }

  Result<JSON::String> resource = json->at<JSON::String>("resource");
  if (resource.isError()) {
    return Error(
        "The allocation checkpoint '" + path + "' has a 'resource' that is "
        "not a string: " + resource.error());
  }
  if (resource.isNone() || resource->value.empty()) {
    return Error(
        "The allocation checkpoint '" + path + "' has no 'resource'");
  }

  Result<JSON::Number> claim = json->at<JSON::Number>("claim");
  if (claim.isError()) {
    return Error(
        "The allocation checkpoint '" + path + "' has a 'claim' that is not "
        "a number: " + claim.error());
  }
  if (claim.isNone()) {
    return Error("The allocation checkpoint '" + path + "' has no 'claim'");
  }

  const double claimed = claim->as<double>();
  if (claimed < 0.0 || claimed >= CLAIM_BOUND) {
    return Error(
        "The allocation checkpoint '" + path + "' has a 'claim' of " +
        stringify(claimed) + ", which is not a value this module ever "
        "writes");
  }

  Result<JSON::Array> deviceUuids = json->at<JSON::Array>("device_uuids");
  if (deviceUuids.isError()) {
    return Error(
        "The allocation checkpoint '" + path + "' has a 'device_uuids' "
        "that is not an array: " + deviceUuids.error());
  }
  if (deviceUuids.isNone()) {
    return Error(
        "The allocation checkpoint '" + path + "' has no 'device_uuids'");
  }

  Result<JSON::Boolean> whole = json->at<JSON::Boolean>("whole");
  if (whole.isError()) {
    return Error(
        "The allocation checkpoint '" + path + "' has a 'whole' that is not "
        "a boolean: " + whole.error());
  }
  if (whole.isNone()) {
    return Error("The allocation checkpoint '" + path + "' has no 'whole'");
  }

  AllocationCheckpoint result;
  result.resource = resource->value;
  result.claim = claimed;
  result.whole = whole->value;

  foreach (const JSON::Value& value, deviceUuids->values) {
    if (!value.is<JSON::String>()) {
      return Error(
          "The allocation checkpoint '" + path + "' lists a device that is "
          "not a string; devices are checkpointed by driver UUID");
    }

    const string uuid = value.as<JSON::String>().value;
    if (uuid.empty()) {
      return Error(
          "The allocation checkpoint '" + path + "' lists an empty device "
          "UUID");
    }

    result.deviceUuids.push_back(uuid);
  }

  // A whole-device grant with no device, or a seat grant with more than the
  // one device it can ever land on, is not a shape this module writes: it is
  // the checkpoint disagreeing with the code that reads it, not a survivor
  // holding nothing.
  if (result.deviceUuids.empty()) {
    return Error(
        "The allocation checkpoint '" + path + "' lists no devices for a "
        "granted '" + result.resource + "' claim");
  }

  return result;
}


Try<Nothing> removeAllocationCheckpoint(const string& containerDirectory)
{
  const string path = allocationCheckpointPath(containerDirectory);

  struct stat st;
  if (::lstat(path.c_str(), &st) != 0) {
    if (errno == ENOENT) {
      // cleanup() runs for every container prepare() saw, including ones this
      // module declined; a container that never held a claim never wrote one.
      return Nothing();
    }
    return Error(
        "Failed to stat the allocation checkpoint '" + path + "': " +
        os::strerror(errno));
  }

  Try<Nothing> removed = os::rm(path);
  if (removed.isError()) {
    return Error(
        "Failed to remove the allocation checkpoint '" + path + "': " +
        removed.error());
  }

  return Nothing();
}


Try<bool> hasDaemonOwnedLegacyCheckpoint(const string& legacySandboxDirectory)
{
  if (legacySandboxDirectory.empty()) {
    return false;
  }

  const string path = allocationCheckpointPath(legacySandboxDirectory);

  struct stat st;
  if (::lstat(path.c_str(), &st) != 0) {
    if (errno == ENOENT || errno == ENOTDIR) {
      return false;
    }
    return Error(
        "Failed to inspect legacy allocation checkpoint '" + path + "': " +
        os::strerror(errno));
  }

  return st.st_uid == ::geteuid();
}


namespace {

inline uint32_t rotr32(uint32_t x, unsigned int n)
{
  return (x >> n) | (x << (32U - n));
}

} // namespace {


string containerCheckpointKeyHex(
    const string& serializedContainerId,
    const string& containerDirectory)
{
  string material = serializedContainerId;
  if (!containerDirectory.empty()) {
    const Result<string> canonicalDir = os::realpath(containerDirectory);
    const string effectiveDir =
      canonicalDir.isSome() ? canonicalDir.get() : containerDirectory;
    material.clear();
    material.reserve(effectiveDir.size() + 1U + serializedContainerId.size());
    material.append(effectiveDir);
    material.push_back('\0');
    material.append(serializedContainerId);
  }

  static const uint32_t K[64] = {
    0x428a2f98U, 0x71374491U, 0xb5c0fbcfU, 0xe9b5dba5U,
    0x3956c25bU, 0x59f111f1U, 0x923f82a4U, 0xab1c5ed5U,
    0xd807aa98U, 0x12835b01U, 0x243185beU, 0x550c7dc3U,
    0x72be5d74U, 0x80deb1feU, 0x9bdc06a7U, 0xc19bf174U,
    0xe49b69c1U, 0xefbe4786U, 0x0fc19dc6U, 0x240ca1ccU,
    0x2de92c6fU, 0x4a7484aaU, 0x5cb0a9dcU, 0x76f988daU,
    0x983e5152U, 0xa831c66dU, 0xb00327c8U, 0xbf597fc7U,
    0xc6e00bf3U, 0xd5a79147U, 0x06ca6351U, 0x14292967U,
    0x27b70a85U, 0x2e1b2138U, 0x4d2c6dfcU, 0x53380d13U,
    0x650a7354U, 0x766a0abbU, 0x81c2c92eU, 0x92722c85U,
    0xa2bfe8a1U, 0xa81a664bU, 0xc24b8b70U, 0xc76c51a3U,
    0xd192e819U, 0xd6990624U, 0xf40e3585U, 0x106aa070U,
    0x19a4c116U, 0x1e376c08U, 0x2748774cU, 0x34b0bcb5U,
    0x391c0cb3U, 0x4ed8aa4aU, 0x5b9cca4fU, 0x682e6ff3U,
    0x748f82eeU, 0x78a5636fU, 0x84c87814U, 0x8cc70208U,
    0x90befffaU, 0xa4506cebU, 0xbef9a3f7U, 0xc67178f2U
  };

  uint32_t h[8] = {
    0x6a09e667U, 0xbb67ae85U, 0x3c6ef372U, 0xa54ff53aU,
    0x510e527fU, 0x9b05688cU, 0x1f83d9abU, 0x5be0cd19U
  };

  const uint64_t bitLen =
    static_cast<uint64_t>(material.size()) * 8ULL;
  vector<uint8_t> padded(
      material.begin(),
      material.end());
  padded.push_back(0x80U);
  while ((padded.size() % 64U) != 56U) {
    padded.push_back(0x00U);
  }
  for (int shift = 56; shift >= 0; shift -= 8) {
    padded.push_back(static_cast<uint8_t>((bitLen >> shift) & 0xFFU));
  }

  for (size_t chunk = 0; chunk < padded.size(); chunk += 64U) {
    uint32_t w[64];
    for (size_t i = 0; i < 16U; ++i) {
      const size_t base = chunk + i * 4U;
      w[i] = (static_cast<uint32_t>(padded[base]) << 24U) |
             (static_cast<uint32_t>(padded[base + 1U]) << 16U) |
             (static_cast<uint32_t>(padded[base + 2U]) << 8U) |
             static_cast<uint32_t>(padded[base + 3U]);
    }
    for (size_t i = 16U; i < 64U; ++i) {
      const uint32_t s0 =
        rotr32(w[i - 15U], 7U) ^ rotr32(w[i - 15U], 18U) ^ (w[i - 15U] >> 3U);
      const uint32_t s1 =
        rotr32(w[i - 2U], 17U) ^ rotr32(w[i - 2U], 19U) ^ (w[i - 2U] >> 10U);
      w[i] = w[i - 16U] + s0 + w[i - 7U] + s1;
    }

    uint32_t a = h[0];
    uint32_t b = h[1];
    uint32_t c = h[2];
    uint32_t d = h[3];
    uint32_t e = h[4];
    uint32_t f = h[5];
    uint32_t g = h[6];
    uint32_t hh = h[7];

    for (size_t i = 0; i < 64U; ++i) {
      const uint32_t S1 = rotr32(e, 6U) ^ rotr32(e, 11U) ^ rotr32(e, 25U);
      const uint32_t ch = (e & f) ^ ((~e) & g);
      const uint32_t temp1 = hh + S1 + ch + K[i] + w[i];
      const uint32_t S0 = rotr32(a, 2U) ^ rotr32(a, 13U) ^ rotr32(a, 22U);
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

  static const char HEX[] = "0123456789abcdef";
  string out;
  out.reserve(64U);
  for (size_t i = 0; i < 8U; ++i) {
    for (int shift = 28; shift >= 0; shift -= 4) {
      out.push_back(HEX[(h[i] >> shift) & 0x0FU]);
    }
  }
  return out;
}


Try<string> resolveGpuCheckpointRoot(
    const Option<string>& explicitCheckpointDir)
{
  if (explicitCheckpointDir.isSome()) {
    const string trimmed = strings::trim(explicitCheckpointDir.get());
    if (trimmed.empty()) {
      return Error("GPU module parameter 'checkpoint_dir' must not be empty");
    }
    return trimmed;
  }

  const uid_t euid = ::geteuid();
  if (euid == 0) {
    for (const string& sysRun : {string("/var/run"), string("/run")}) {
      struct stat st;
      Try<bool> writable = os::access(sysRun, R_OK | W_OK);
      if (writable.isSome() && writable.get() &&
          ::stat(sysRun.c_str(), &st) == 0 &&
          S_ISDIR(st.st_mode) &&
          (st.st_mode & S_IWOTH) == 0) {
        return path::join(sysRun, "medios", "gpu-checkpoints");
      }
    }
  }

  const Option<string> xdgRuntimeDir = os::getenv("XDG_RUNTIME_DIR");
  if (xdgRuntimeDir.isSome() && !strings::trim(xdgRuntimeDir.get()).empty()) {
    const string dir = strings::trim(xdgRuntimeDir.get());
    struct stat st;
    if (::lstat(dir.c_str(), &st) == 0 &&
        S_ISDIR(st.st_mode) &&
        st.st_uid == euid &&
        (st.st_mode & (S_IRWXG | S_IRWXO)) == 0) {
      return path::join(dir, "medios", "gpu-checkpoints");
    }
  }

  const Option<string> homeDir = os::getenv("HOME");
  if (homeDir.isSome() && !strings::trim(homeDir.get()).empty()) {
    const string dir = strings::trim(homeDir.get());
    struct stat st;
    if (::lstat(dir.c_str(), &st) == 0 &&
        S_ISDIR(st.st_mode) &&
        st.st_uid == euid &&
        (st.st_mode & (S_IWGRP | S_IWOTH)) == 0) {
      return path::join(dir, ".medios", "gpu-checkpoints");
    }
  }

  return Error(
      "No private daemon-owned runtime directory available for GPU "
      "checkpoints; specify module parameter 'checkpoint_dir' pointing to a "
      "daemon-owned directory (refusing shared temporary storage)");
}

} // namespace gpu {
} // namespace modules {
} // namespace medios {
