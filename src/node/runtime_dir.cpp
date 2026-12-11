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

#include "node/runtime_dir.hpp"

#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <list>
#include <string>
#include <vector>

#include <medios/medios.hpp>

#include <stout/error.hpp>
#include <stout/foreach.hpp>
#include <stout/hashset.hpp>
#include <stout/os.hpp>
#include <stout/path.hpp>

#include <stout/os/realpath.hpp>

#include "node/paths.hpp"

#include "node/containerizer/medios/paths.hpp"

using std::list;
using std::string;
using std::vector;

namespace medios {
namespace internal {
namespace node {

namespace {

// 64-bit FNV-1a offset basis and prime.
constexpr uint64_t FNV_OFFSET_BASIS = 14695981039346656037ULL;
constexpr uint64_t FNV_PRIME = 1099511628211ULL;


uint64_t fnv1a(const string& s)
{
  uint64_t hash = FNV_OFFSET_BASIS;
  for (const unsigned char c : s) {
    hash ^= c;
    hash *= FNV_PRIME;
  }
  return hash;
}


// IDs of the executor runs checkpointed for the latest node ID under
// `workDir`. Runs of earlier node IDs are not recovered by the node, so
// their containers are not consulted.
Try<hashset<string>> checkpointedRunIds(const string& workDir)
{
  const string metaDir = paths::getMetaRootDir(workDir);
  const string latest = paths::getLatestNodePath(metaDir);

  hashset<string> ids;
  if (!os::exists(latest)) {
    return ids;
  }

  Result<string> directory = os::realpath(latest);
  if (!directory.isSome()) {
    return Error(
        "Failed to resolve '" + latest + "': " +
        (directory.isError() ? directory.error() : "No such file"));
  }

  NodeID nodeId;
  nodeId.set_value(Path(directory.get()).basename());

  Try<list<string>> frameworks = paths::getFrameworkPaths(metaDir, nodeId);
  if (frameworks.isError()) {
    return Error(frameworks.error());
  }

  foreach (const string& frameworkPath, frameworks.get()) {
    FrameworkID frameworkId;
    frameworkId.set_value(Path(frameworkPath).basename());

    Try<list<string>> executors =
      paths::getExecutorPaths(metaDir, nodeId, frameworkId);
    if (executors.isError()) {
      return Error(executors.error());
    }

    foreach (const string& executorPath, executors.get()) {
      ExecutorID executorId;
      executorId.set_value(Path(executorPath).basename());

      Try<list<string>> runs = paths::getExecutorRunPaths(
          metaDir, nodeId, frameworkId, executorId);
      if (runs.isError()) {
        return Error(runs.error());
      }

      foreach (const string& runPath, runs.get()) {
        const string id = Path(runPath).basename();
        if (id != paths::LATEST_SYMLINK) {
          ids.insert(id);
        }
      }
    }
  }

  return ids;
}

} // namespace {


string defaultRuntimeDirBase()
{
  Try<string> var = os::var();
  if (var.isSome()) {
    const string prefix(path::join(var.get(), "run"));
    // Access is checked on the prefix because the node creates the rest
    // of the directory structure.
    Try<bool> access = os::access(prefix, R_OK | W_OK);
    if (access.isSome() && access.get()) {
      return path::join(prefix, "medios");
    }
  }
  return path::join(os::temp(), "medios", "runtime");
}


string derivedRuntimeDir(const string& base, const string& canonicalWorkDir)
{
  char digits[17];
  std::snprintf(
      digits,
      sizeof(digits),
      "%016llx",
      static_cast<unsigned long long>(fnv1a(canonicalWorkDir)));
  return path::join(base, string("node-") + digits);
}


Try<Nothing> checkSharedRuntimeDir(const string& base, const string& workDir)
{
  Try<vector<ContainerID>> containers =
    containerizer::paths::getContainerIds(base);
  if (containers.isError()) {
    return Error(
        "Failed to list containers in runtime directory '" + base + "': " +
        containers.error());
  }

  if (containers->empty()) {
    return Nothing();
  }

  Try<hashset<string>> runs = checkpointedRunIds(workDir);
  if (runs.isError()) {
    return Error(
        "Failed to read executor runs under work directory '" + workDir +
        "': " + runs.error());
  }

  foreach (const ContainerID& containerId, containers.get()) {
    if (!containerId.has_parent() && runs->contains(containerId.value())) {
      return Error(
          "Runtime directory '" + base + "' holds container '" +
          containerId.value() + "', which this node started under work "
          "directory '" + workDir + "'");
    }
  }

  return Nothing();
}

} // namespace node {
} // namespace internal {
} // namespace medios {
