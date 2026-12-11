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

#ifndef __NODE_RUNTIME_DIR_HPP__
#define __NODE_RUNTIME_DIR_HPP__

#include <string>

#include <stout/nothing.hpp>
#include <stout/try.hpp>

namespace medios {
namespace internal {
namespace node {

// Directory under which a node that leaves `--runtime_dir` unset gets its
// runtime directory: `<os::var()>/run/medios` when that prefix is readable
// and writable by this process, otherwise `<os::temp()>/medios/runtime`.
// Releases up to and including v0.1.14 used this directory itself as the
// runtime directory of every such node on a host.
std::string defaultRuntimeDirBase();


// Runtime directory of a node that leaves `--runtime_dir` unset:
// `<base>/node-<16 hex digits>`, the digits being the 64-bit FNV-1a hash of
// `canonicalWorkDir`. Nodes with different work directories get different
// runtime directories, and a node restarted with the same work directory
// gets the same one. FNV-1a is used because the result must be the same
// across builds and standard libraries.
std::string derivedRuntimeDir(
    const std::string& base,
    const std::string& canonicalWorkDir);


// Checks `base`, the runtime directory a node used when it was shared by
// every node on the host, for containers this node started. A container is
// this node's when its ID names an executor run under `workDir`'s
// checkpointed metadata. Returns an error naming `base` and the first such
// container: recovering from the derived directory would not find it, and
// it would keep running unsupervised. Containers of other nodes are
// ignored. Only reads; `base` need not exist.
Try<Nothing> checkSharedRuntimeDir(
    const std::string& base,
    const std::string& workDir);

} // namespace node {
} // namespace internal {
} // namespace medios {

#endif // __NODE_RUNTIME_DIR_HPP__
