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

#include <string>
#include <vector>

#include <glog/logging.h>

#include <stout/json.hpp>
#include <stout/os.hpp>
#include <stout/result.hpp>
#include <stout/strings.hpp>

#include <process/collect.hpp>
#include <process/defer.hpp>
#include <process/dispatch.hpp>
#include <process/id.hpp>
#include <process/process.hpp>

#include "common/command_utils.hpp"

#include "uri/schemes/file.hpp"

#include "node/containerizer/medios/provisioner/docker/image_tar_puller.hpp"
#include "node/containerizer/medios/provisioner/docker/paths.hpp"

using namespace process;

namespace spec = docker::spec;

using std::string;
using std::vector;

namespace medios {
namespace internal {
namespace node {
namespace docker {

class ImageTarPullerProcess : public Process<ImageTarPullerProcess>
{
public:
  ImageTarPullerProcess(
      const string& _storeDir,
      const URI& _archivesUri)
    : ProcessBase(process::ID::generate("docker-provisioner-local-puller")),
      storeDir(_storeDir),
      archivesUri(_archivesUri) {}

  ~ImageTarPullerProcess() override {}

  Future<Image> pull(
      const spec::ImageReference& reference,
      const string& directory,
      const string& backend);

private:
  Future<Image> _pull(
      const spec::ImageReference& reference,
      const string& directory,
      const string& backend);

  Result<string> getParentLayerId(
      const string& directory,
      const string& layerId);

  Future<Nothing> extractLayers(
      const string& directory,
      const vector<string>& layerIds,
      const string& backend);

  Future<Nothing> extractLayer(
      const string& directory,
      const string& layerId,
      const string& backend);

  const string storeDir;
  const URI archivesUri;
};


static bool isValidTarLayerId(const string& id)
{
  if (id.empty()) {
    return false;
  }

  for (char c : id) {
    if (!isxdigit(static_cast<unsigned char>(c))) {
      return false;
    }
  }

  return true;
}


static Try<URI> parseUri(const string& uri)
{
  if (strings::startsWith(uri, "/")) {
    return uri::file(uri);
  }

  return Error("Docker image archive path must be a local path: " + uri);
}


Try<Owned<Puller>> ImageTarPuller::create(const Flags& flags)
{
  // This should already been verified at puller.cpp.
  if (!strings::startsWith(flags.docker_registry, "/")) {
    return Error("Expecting registry url starting with '/'");
  }

  Try<URI> uri = parseUri(flags.docker_registry);
  if (uri.isError()) {
    return Error(
        "Failed to parse the node flag --docker_registry '" +
        flags.docker_registry + "': " + uri.error());
  }

  VLOG(1) << "Creating image tar puller with docker registry '"
          << flags.docker_registry << "'";

  Owned<ImageTarPullerProcess> process(
      new ImageTarPullerProcess(
          flags.docker_store_dir,
          uri.get()));

  return Owned<Puller>(new ImageTarPuller(process));
}


ImageTarPuller::ImageTarPuller(Owned<ImageTarPullerProcess> _process)
  : process(_process)
{
  spawn(process.get());
}


ImageTarPuller::~ImageTarPuller()
{
  terminate(process.get());
  wait(process.get());
}


Future<Image> ImageTarPuller::pull(
    const spec::ImageReference& reference,
    const string& directory,
    const string& backend,
    const Option<Secret>& config)
{
  return dispatch(
      process.get(),
      &ImageTarPullerProcess::pull,
      reference,
      directory,
      backend);
}


Future<Image> ImageTarPullerProcess::pull(
    const spec::ImageReference& reference,
    const string& directory,
    const string& backend)
{
  // TODO(jieyu): We need to handle the case where the image reference
  // contains a slash '/'.
  const string image = stringify(reference);

  const string tarPath = paths::getImageArchiveTarPath(
      archivesUri.path(), image);

  if (!os::exists(tarPath)) {
    return Failure(
        "Failed to find archive for image '" +
        image + "' at '" + tarPath + "'");
  }

  VLOG(1) << "Untarring image '" << reference
          << "' from '" << tarPath
          << "' to '" << directory << "'";

  return command::untar(Path(tarPath), Path(directory))
    .then(defer(self(), &Self::_pull, reference, directory, backend));
}


Future<Image> ImageTarPullerProcess::_pull(
    const spec::ImageReference& reference,
    const string& directory,
    const string& backend)
{
  // We first parse the 'repositories' JSON file to get the top most
  // layer id for the image.
  Try<string> _repositories = os::read(path::join(directory, "repositories"));
  if (_repositories.isError()) {
    return Failure("Failed to read 'repositories': " + _repositories.error());
  }

  VLOG(1) << "The repositories JSON file for image '" << reference
          << "' is '" << _repositories.get() << "'";

  Try<JSON::Object> repositories =
    JSON::parse<JSON::Object>(_repositories.get());

  if (repositories.isError()) {
    return Failure("Failed to parse 'repositories': " + repositories.error());
  }

  // We are looking for the topmost layer, so we know that is it OK to
  // use at() rather than find() on the JSON object.
  Result<JSON::Object> repository =
    repositories->at<JSON::Object>(reference.repository());

  // If we didn't find the bare repository name, try
  // with the registry-qualified name. This would look like
  // "registry.example.com/image".
  if (repository.isNone() && reference.has_registry()) {
    repository = repositories->at<JSON::Object>(
        path::join(reference.registry(), reference.repository()));
  }

  if (repository.isError()) {
    return Failure(
        "Failed to find repository '" + reference.repository() +
        "' in 'repositories': " + repository.error());
  } else if (repository.isNone()) {
    return Failure(
        "Repository '" + reference.repository() + "' does not "
        "exist in 'repositories'");
  }

  const string tag = reference.has_tag()
    ? reference.tag()
    : "latest";

  // NOTE: We don't use JSON find here since a tag might contain '.'.
  Result<JSON::String> layerId = repository->at<JSON::String>(tag);

  if (layerId.isError()) {
    return Failure(
        "Failed to access layer id '" + tag + "': " + layerId.error());
  } else if (layerId.isNone()) {
    return Failure("Layer id '" + tag + "' is not found");
  }

  if (!isValidTarLayerId(layerId->value)) {
    return Failure(
        "Invalid layer id '" + layerId->value +
        "' in 'repositories' (expected hexadecimal layer identifier)");
  }

  // Do a traverse to find all parent image layer ids. Here, we assume
  // that all the parent layers are part of the archive tar, thus are
  // already extracted under 'directory'.
  vector<string> layerIds = { layerId->value };
  Result<string> parentLayerId = getParentLayerId(directory, layerId->value);
  while (parentLayerId.isSome()) {
    // NOTE: We put parent layer ids in front because that's what the
    // provisioner backends assume.
    layerIds.insert(layerIds.begin(), parentLayerId.get());
    parentLayerId = getParentLayerId(directory, parentLayerId.get());
  }

  if (parentLayerId.isError()) {
    return Failure(
        "Failed to find parent layer id for layer '" + layerId->value +
        "': " + parentLayerId.error());
  }

  return extractLayers(directory, layerIds, backend)
    .then([reference, layerIds]() -> Image {
      Image image;
      image.mutable_reference()->CopyFrom(reference);
      foreach (const string& layerId, layerIds) {
        image.add_layer_ids(layerId);
      }

      return image;
    });
}


Result<string> ImageTarPullerProcess::getParentLayerId(
    const string& directory,
    const string& layerId)
{
  const string path =
    paths::getImageLayerManifestPath(path::join(directory, layerId));

  Try<string> _manifest = os::read(path);
  if (_manifest.isError()) {
    return Error(
        "Failed to read manifest from '" + path + "': " + _manifest.error());
  }

  Try<JSON::Object> manifest = JSON::parse<JSON::Object>(_manifest.get());
  if (manifest.isError()) {
    return Error(
        "Failed to parse manifest from '" + path + "': " + manifest.error());
  }

  Result<JSON::Value> parentLayerId = manifest->find<JSON::Value>("parent");
  if (parentLayerId.isError()) {
    return Error(
        "Failed to parse 'parent' key in manifest from '" + path + "': " +
        parentLayerId.error());
  } else if (parentLayerId.isNone()) {
    return None();
  } else if (parentLayerId->is<JSON::Null>()) {
    return None();
  } else if (!parentLayerId->is<JSON::String>()) {
    return Error("Unexpected 'parent' type in manifest from '" + path + "'");
  }

  const string id = parentLayerId->as<JSON::String>().value;
  if (id == "") {
    return None();
  } else if (!isValidTarLayerId(id)) {
    return Error(
        "Invalid 'parent' layer id '" + id +
        "' in manifest from '" + path + "'");
  } else {
    return id;
  }
}


Future<Nothing> ImageTarPullerProcess::extractLayers(
    const string& directory,
    const vector<string>& layerIds,
    const string& backend)
{
  vector<Future<Nothing>> futures;
  foreach (const string& layerId, layerIds) {
    // Check if the layer is already in the store. If yes, skip the
    // unnecessary extracting.
    if (os::exists(paths::getImageLayerRootfsPath(
            storeDir,
            layerId,
            backend))) {
      continue;
    }

    futures.push_back(extractLayer(directory, layerId, backend));
  }

  return collect(futures)
    .then([]() { return Nothing(); });
}


Future<Nothing> ImageTarPullerProcess::extractLayer(
    const string& directory,
    const string& layerId,
    const string& backend)
{
  const string layerPath = path::join(directory, layerId);
  const string tar = paths::getImageLayerTarPath(layerPath);
  const string rootfs = paths::getImageLayerRootfsPath(layerPath, backend);

  VLOG(1) << "Extracting layer tar ball '" << tar
          << " to rootfs '" << rootfs << "'";

  Try<Nothing> mkdir = os::mkdir(rootfs);
  if (mkdir.isError()) {
    return Failure(
        "Failed to create directory '" + rootfs + "'"
        ": " + mkdir.error());
  }

  return command::untar(Path(tar), Path(rootfs))
    .then([tar]() -> Future<Nothing> {
      // Remove the tar after the extraction.
      Try<Nothing> rm = os::rm(tar);
      if (rm.isError()) {
        return Failure(
          "Failed to remove '" + tar + "' "
          "after extraction: " + rm.error());
      }

      return Nothing();
    });
}

} // namespace docker {
} // namespace node {
} // namespace internal {
} // namespace medios {
