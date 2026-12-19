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

#include <sys/mount.h>

#include <list>
#include <string>
#include <vector>

#include <glog/logging.h>

#include <process/collect.hpp>
#include <process/defer.hpp>
#include <process/id.hpp>

#include <stout/error.hpp>
#include <stout/foreach.hpp>
#include <stout/strings.hpp>

#include <stout/os/exists.hpp>
#include <stout/os/mkdir.hpp>
#include <stout/os/realpath.hpp>
#include <stout/path.hpp>
#include <stout/result.hpp>

#include "common/protobuf_utils.hpp"

#include "node/containerizer/medios/isolators/volume/image.hpp"

#include "node/containerizer/medios/provisioner/provisioner.hpp"

using std::list;
using std::string;
using std::vector;

using process::defer;
using process::Failure;
using process::Future;
using process::Owned;
using process::PID;
using process::Shared;

using medios::node::ContainerClass;
using medios::node::ContainerConfig;
using medios::node::ContainerLaunchInfo;
using medios::node::ContainerMountInfo;
using medios::node::Isolator;

namespace medios {
namespace internal {
namespace node {

namespace {

Try<Nothing> verifyConfinedTarget(
    const string& baseDir,
    const string& targetPath)
{
  foreach (const string& component, strings::tokenize(targetPath, "/")) {
    if (component == "..") {
      return Error("Mount target '" + targetPath + "' contains '..'");
    }
  }

  string existing = targetPath;
  while (!os::exists(existing) && existing != "/") {
    existing = Path(existing).dirname();
  }

  const Result<string> resolvedExisting = os::realpath(existing);
  if (!resolvedExisting.isSome()) {
    return Error(
        "Mount target ancestor '" + existing + "' cannot be resolved");
  }

  const Result<string> resolvedBase = os::realpath(baseDir);
  if (!resolvedBase.isSome()) {
    return Error(
        "Container root directory '" + baseDir + "' cannot be resolved");
  }

  if (resolvedExisting.get() != resolvedBase.get() &&
      !strings::startsWith(resolvedExisting.get(), resolvedBase.get() + "/")) {
    return Error(
        "Mount target '" + targetPath + "' resolves to '" +
        resolvedExisting.get() + "', outside '" + resolvedBase.get() + "'");
  }

  return Nothing();
}

} // namespace {

VolumeImageIsolatorProcess::VolumeImageIsolatorProcess(
    const Flags& _flags,
    const Shared<Provisioner>& _provisioner)
  : ProcessBase(process::ID::generate("volume-image-isolator")),
    flags(_flags),
    provisioner(_provisioner) {}


VolumeImageIsolatorProcess::~VolumeImageIsolatorProcess() {}


bool VolumeImageIsolatorProcess::supportsNesting()
{
  return true;
}


bool VolumeImageIsolatorProcess::supportsStandalone()
{
  return true;
}


Try<Isolator*> VolumeImageIsolatorProcess::create(
    const Flags& flags,
    const Shared<Provisioner>& provisioner)
{
  process::Owned<MediosIsolatorProcess> process(
      new VolumeImageIsolatorProcess(flags, provisioner));

  return new MediosIsolator(process);
}


Future<Option<ContainerLaunchInfo>> VolumeImageIsolatorProcess::prepare(
    const ContainerID& containerId,
    const ContainerConfig& containerConfig)
{
  if (!containerConfig.has_container_info()) {
    return None();
  }

  if (containerConfig.container_info().type() != ContainerInfo::MEDIOS) {
    return Failure("Can only prepare image volumes for a MEDIOS container");
  }

  // TODO(qianzhang): Here we use vector to ensure the order of mount target,
  // mount source and volume mode which is kind of hacky, we could consider
  // to introduce a dedicated struct for it in future.
  vector<string> targets;
  vector<Volume::Mode> volumeModes;
  vector<Future<ProvisionInfo>> futures;

  for (int i = 0; i < containerConfig.container_info().volumes_size(); i++) {
    const Volume& volume = containerConfig.container_info().volumes(i);

    if (!volume.has_image()) {
      continue;
    }

    if (containerConfig.has_container_class() &&
        containerConfig.container_class() == ContainerClass::DEBUG) {
      return Failure("Image volume is not supported for DEBUG containers");
    }

    // Determine the target of the mount. The mount target
    // is determined by 'container_path'.
    string target;

    // The logic to determine a volume mount target is identical to
    // linux filesystem isolator, because volume image isolator has
    // a dependency on that isolator, and it assumes that if the
    // container specifies a rootfs the sandbox is already bind
    // mounted into the container.
    if (volume.container_path().empty()) {
      return Failure("Image volume 'container_path' must not be empty");
    }

    foreach (const string& component,
             strings::tokenize(volume.container_path(), "/")) {
      if (component == "..") {
        return Failure(
            "Image volume container_path '" + volume.container_path() +
            "' must not contain '..'");
      }
    }

    if (path::is_absolute(volume.container_path())) {
      // To specify an image volume for a container, operators should
      // be allowed to define the 'container_path' either as an absolute
      // path or a relative path. Please see linux filesystem isolator
      // for detail.
      if (containerConfig.has_rootfs()) {
        target = path::join(
            containerConfig.rootfs(),
            volume.container_path());

        Try<Nothing> confined =
          verifyConfinedTarget(containerConfig.rootfs(), target);
        if (confined.isError()) {
          return Failure(confined.error());
        }

        Try<Nothing> mkdir = os::mkdir(target);
        if (mkdir.isError()) {
          return Failure(
              "Failed to create the target of the mount at '" +
              target + "': " + mkdir.error());
        }
      } else {
        target = volume.container_path();

        if (!os::exists(target)) {
          return Failure("Absolute container path '" + target + "' "
                         "does not exist");
        }
      }
    } else {
      if (containerConfig.has_rootfs()) {
        target = path::join(containerConfig.rootfs(),
                            flags.sandbox_directory,
                            volume.container_path());

        Try<Nothing> confinedRootfs =
          verifyConfinedTarget(containerConfig.rootfs(), target);
        if (confinedRootfs.isError()) {
          return Failure(confinedRootfs.error());
        }
      } else {
        target = path::join(containerConfig.directory(),
                            volume.container_path());
      }

      // NOTE: We cannot create the mount point at 'target' if
      // container has rootfs defined. The bind mount of the sandbox
      // will hide what's inside 'target'. So we should always create
      // the mount point in 'directory'.
      const string mountPoint = path::join(
          containerConfig.directory(),
          volume.container_path());

      Try<Nothing> confinedSandbox =
        verifyConfinedTarget(containerConfig.directory(), mountPoint);
      if (confinedSandbox.isError()) {
        return Failure(confinedSandbox.error());
      }

      Try<Nothing> mkdir = os::mkdir(mountPoint);
      if (mkdir.isError()) {
        return Failure(
            "Failed to create the target of the mount at '" +
            mountPoint + "': " + mkdir.error());
      }
    }

    targets.push_back(target);
    volumeModes.push_back(volume.mode());
    futures.push_back(provisioner->provision(containerId, volume.image()));
  }

  return await(futures)
    .then(defer(
        PID<VolumeImageIsolatorProcess>(this),
        &VolumeImageIsolatorProcess::_prepare,
        containerId,
        targets,
        volumeModes,
        lambda::_1));
}


Future<Option<ContainerLaunchInfo>> VolumeImageIsolatorProcess::_prepare(
    const ContainerID& containerId,
    const vector<string>& targets,
    const vector<Volume::Mode>& volumeModes,
    const vector<Future<ProvisionInfo>>& futures)
{
  ContainerLaunchInfo launchInfo;

  vector<string> messages;
  vector<string> sources;

  foreach (const Future<ProvisionInfo>& future, futures) {
    if (!future.isReady()) {
      messages.push_back(future.isFailed() ? future.failure() : "discarded");
      continue;
    }

    sources.push_back(future->rootfs);
  }

  if (!messages.empty()) {
    return Failure(strings::join("\n", messages));
  }

  CHECK_EQ(sources.size(), targets.size());
  CHECK_EQ(sources.size(), volumeModes.size());

  for (size_t i = 0; i < sources.size(); i++) {
    const string& source = sources[i];
    const string& target = targets[i];
    const Volume::Mode volumeMode = volumeModes[i];

    LOG(INFO) << "Mounting image volume rootfs '" << source
              << "' to '" << target << "' for container " << containerId;

    if (!os::exists(source)) {
      return Failure(
          "Provisioned rootfs '" + source + "' does not exist");
    }

    if (volumeMode == Volume::RO) {
      *launchInfo.add_mounts() = protobuf::node::createContainerMount(
          source,
          target,
          MS_BIND);
      *launchInfo.add_mounts() = protobuf::node::createContainerMount(
          source,
          target,
          MS_BIND | MS_REMOUNT | MS_RDONLY);
    } else {
      *launchInfo.add_mounts() = protobuf::node::createContainerMount(
          source,
          target,
          MS_BIND | MS_REC);
    }
  }

  return launchInfo;
}

} // namespace node {
} // namespace internal {
} // namespace medios {
