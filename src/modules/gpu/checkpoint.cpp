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
#include <cstdio>
#include <string>
#include <vector>

#include <stout/error.hpp>
#include <stout/foreach.hpp>
#include <stout/json.hpp>
#include <stout/option.hpp>
#include <stout/os/close.hpp>
#include <stout/os/exists.hpp>
#include <stout/os/rm.hpp>
#include <stout/os/strerror.hpp>
#include <stout/os/write.hpp>
#include <stout/path.hpp>
#include <stout/result.hpp>
#include <stout/stringify.hpp>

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

} // namespace gpu {
} // namespace modules {
} // namespace medios {
