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

#include <sys/stat.h>

#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include <process/future.hpp>
#include <process/owned.hpp>
#include <process/subprocess.hpp>

#include <stout/json.hpp>
#include <stout/net.hpp>
#include <stout/option.hpp>
#include <stout/os.hpp>
#include <stout/os/realpath.hpp>
#include <stout/path.hpp>
#include <stout/protobuf.hpp>
#include <stout/strings.hpp>

#include <stout/os/constants.hpp>
#include <stout/os/copyfile.hpp>

#include <medios/medios.hpp>

#include <medios/fetcher/fetcher.hpp>

#include "common/command_utils.hpp"
#include "common/status_utils.hpp"

#include "logging/flags.hpp"
#include "logging/logging.hpp"

#include "node/node.hpp"

#include "node/containerizer/fetcher.hpp"

#include "uri/utils.hpp"

using namespace process;

using namespace medios;
using namespace medios::internal;

using std::string;
using std::vector;

using medios::fetcher::FetcherInfo;

using medios::internal::node::Fetcher;


// Masks embedded `://user:password@` credentials in a URI string before
// writing it to logs (#397).
static string redactUri(const string& uri)
{
  const size_t schemeEnd = uri.find("://");
  if (schemeEnd == string::npos) {
    return uri;
  }

  const size_t authorityStart = schemeEnd + 3;
  const size_t authorityEnd = uri.find_first_of("/?#", authorityStart);
  const size_t atPos = uri.find('@', authorityStart);
  if (atPos == string::npos ||
      (authorityEnd != string::npos && atPos > authorityEnd)) {
    return uri;
  }

  const size_t colonPos = uri.find(':', authorityStart);
  if (colonPos == string::npos || colonPos > atPos) {
    return uri;
  }

  return uri.substr(0, colonPos + 1) + "***" + uri.substr(atPos);
}


static uint16_t readLe16(const unsigned char* p)
{
  return static_cast<uint16_t>(p[0]) |
         (static_cast<uint16_t>(p[1]) << 8);
}


static uint32_t readLe32(const unsigned char* p)
{
  return static_cast<uint32_t>(p[0]) |
         (static_cast<uint32_t>(p[1]) << 8) |
         (static_cast<uint32_t>(p[2]) << 16) |
         (static_cast<uint32_t>(p[3]) << 24);
}


// Inspects a `.zip` archive's central directory before invoking `unzip` so
// path-traversal members (`..`, leading `/`, `\`) and Unix symlink entries
// (`S_IFLNK`, which `unzip` otherwise extracts and follows on subsequent
// members to write outside the sandbox) are rejected before extraction.
static Option<Error> validateZipArchiveEntries(const string& sourcePath)
{
  std::ifstream file(sourcePath, std::ios::binary | std::ios::ate);
  if (!file.is_open()) {
    return Error("Failed to open zip archive '" + sourcePath + "'");
  }

  const std::streamoff totalSize = file.tellg();
  if (totalSize < 22) {
    return Error("Invalid zip archive '" + sourcePath + "': file too small");
  }

  const std::streamoff searchLen =
    std::min<std::streamoff>(totalSize, 22 + 65535);
  std::vector<unsigned char> tail(static_cast<size_t>(searchLen));
  file.seekg(totalSize - searchLen, std::ios::beg);
  if (!file.read(reinterpret_cast<char*>(tail.data()), searchLen)) {
    return Error("Failed to read zip archive footer from '" + sourcePath + "'");
  }

  ssize_t eocdPos = -1;
  for (ssize_t i = static_cast<ssize_t>(tail.size()) - 22; i >= 0; --i) {
    if (readLe32(&tail[static_cast<size_t>(i)]) == 0x06054b50U) {
      eocdPos = i;
      break;
    }
  }

  if (eocdPos < 0) {
    return Error(
        "Invalid zip archive '" + sourcePath +
        "': missing End of Central Directory record");
  }

  const unsigned char* eocd = &tail[static_cast<size_t>(eocdPos)];
  const uint16_t entryCount = readLe16(eocd + 10);
  const uint32_t cdSize = readLe32(eocd + 12);
  const uint32_t cdOffset = readLe32(eocd + 16);

  if (entryCount == 0xFFFFU || cdSize == 0xFFFFFFFFU ||
      cdOffset == 0xFFFFFFFFU) {
    return Error(
        "Zip64 archives are not supported by fetcher zip validator for '" +
        sourcePath + "'");
  }

  if (static_cast<uint64_t>(cdOffset) + static_cast<uint64_t>(cdSize) >
      static_cast<uint64_t>(totalSize)) {
    return Error(
        "Corrupt central directory bounds in zip archive '" + sourcePath + "'");
  }

  std::vector<unsigned char> cd(cdSize);
  file.seekg(static_cast<std::streamoff>(cdOffset), std::ios::beg);
  if (cdSize > 0 &&
      !file.read(reinterpret_cast<char*>(cd.data()), cdSize)) {
    return Error(
        "Failed to read central directory from zip archive '" +
        sourcePath + "'");
  }

  size_t cursor = 0;
  for (uint16_t idx = 0; idx < entryCount; ++idx) {
    if (cursor + 46 > cd.size() ||
        readLe32(&cd[cursor]) != 0x02014b50U) {
      return Error(
          "Corrupt central directory entry in zip archive '" +
          sourcePath + "'");
    }

    const uint16_t versionMadeBy = readLe16(&cd[cursor + 4]);
    const uint16_t nameLen = readLe16(&cd[cursor + 28]);
    const uint16_t extraLen = readLe16(&cd[cursor + 30]);
    const uint16_t commentLen = readLe16(&cd[cursor + 32]);
    const uint32_t externalAttrs = readLe32(&cd[cursor + 38]);

    if (cursor + 46 + static_cast<size_t>(nameLen) +
          static_cast<size_t>(extraLen) + static_cast<size_t>(commentLen) >
        cd.size()) {
      return Error(
          "Truncated central directory entry in zip archive '" +
          sourcePath + "'");
    }

    const string entryName(
        reinterpret_cast<const char*>(&cd[cursor + 46]),
        nameLen);

    if (entryName.find('\0') != string::npos ||
        strings::startsWith(entryName, "/") ||
        strings::contains(entryName, "\\")) {
      return Error(
          "Zip archive '" + sourcePath +
          "' contains disallowed path '" + entryName + "'");
    }

    foreach (const string& segment, strings::tokenize(entryName, "/")) {
      if (segment == "..") {
        return Error(
            "Zip archive '" + sourcePath +
            "' contains path traversal entry '" + entryName + "'");
      }
    }

    // Host OS 3 (Unix) stores POSIX mode bits in the upper 16 bits of
    // external file attributes; also check unconditionally whenever the upper
    // mode bits encode S_IFLNK (0120000).
    const uint32_t unixMode = (externalAttrs >> 16) & 0xFFFFU;
    const uint8_t hostOs = static_cast<uint8_t>((versionMadeBy >> 8) & 0xFFU);
    if ((hostOs == 3 || unixMode != 0) &&
        (unixMode & S_IFMT) == S_IFLNK) {
      return Error(
          "Zip archive '" + sourcePath +
          "' contains symlink entry '" + entryName +
          "', which is disallowed");
    }

    cursor += 46 + static_cast<size_t>(nameLen) +
              static_cast<size_t>(extraLen) + static_cast<size_t>(commentLen);
  }

  return None();
}


// Verifies after archive extraction into an isolated staging directory that no
// extracted symlink points outside `stagingDirectory`. Running this check on
// `stagingDirectory` rather than the live sandbox preserves daemon-created
// symlinks already placed in the sandbox (such as `filesystem/posix`
// persistent-volume links).
static Option<Error> verifyExtractedSymlinksConfined(
    const string& stagingDirectory)
{
  const Result<string> canonicalRoot = os::realpath(stagingDirectory);
  if (!canonicalRoot.isSome()) {
    return Error(
        "Failed to resolve extraction directory '" +
        stagingDirectory + "'");
  }

  const string rootPrefix =
    strings::endsWith(canonicalRoot.get(), "/")
      ? canonicalRoot.get()
      : (canonicalRoot.get() + "/");

  std::error_code ec;
  for (std::filesystem::recursive_directory_iterator it(
           canonicalRoot.get(),
           std::filesystem::directory_options::none,
           ec);
       !ec && it != std::filesystem::recursive_directory_iterator();
       it.increment(ec)) {
    const std::filesystem::file_status status = it->symlink_status(ec);
    if (ec) {
      break;
    }

    if (!std::filesystem::is_symlink(status)) {
      continue;
    }

    const std::filesystem::path linkPath = it->path();
    const std::filesystem::path rawTarget =
      std::filesystem::read_symlink(linkPath, ec);
    if (ec) {
      std::filesystem::remove(linkPath, ec);
      return Error(
          "Failed to inspect extracted symlink '" + linkPath.string() + "'");
    }

    if (rawTarget.is_absolute()) {
      std::filesystem::remove(linkPath, ec);
      return Error(
          "Extracted archive contains absolute symlink '" +
          linkPath.string() + "' -> '" + rawTarget.string() + "'");
    }

    const std::filesystem::path lexicallyResolved =
      (linkPath.parent_path() / rawTarget).lexically_normal();
    const string resolvedStr = lexicallyResolved.string();
    if (resolvedStr != canonicalRoot.get() &&
        !strings::startsWith(resolvedStr, rootPrefix)) {
      std::filesystem::remove(linkPath, ec);
      return Error(
          "Extracted archive symlink '" + linkPath.string() +
          "' escapes destination directory");
    }

    const std::filesystem::path weaklyResolved =
      std::filesystem::weakly_canonical(linkPath, ec);
    if (ec) {
      ec.clear();
    } else {
      const string weakStr = weaklyResolved.string();
      if (weakStr != canonicalRoot.get() &&
          !strings::startsWith(weakStr, rootPrefix)) {
        std::filesystem::remove(linkPath, ec);
        return Error(
            "Extracted archive symlink '" + linkPath.string() +
            "' resolves outside destination directory");
      }
    }

    const Result<string> realTarget = os::realpath(linkPath.string());
    if (realTarget.isSome() &&
        realTarget.get() != canonicalRoot.get() &&
        !strings::startsWith(realTarget.get(), rootPrefix)) {
      std::filesystem::remove(linkPath, ec);
      return Error(
          "Extracted archive symlink '" + linkPath.string() +
          "' resolves outside destination directory");
    }
  }

  if (ec) {
    return Error(
        "Failed while verifying extracted archive contents: " + ec.message());
  }

  return None();
}


// Moves verified archive entries from `stagingDir` into `destinationDir`
// without traversing or deleting pre-existing symlinks in `destinationDir`.
static Option<Error> mergeExtractedTree(
    const std::filesystem::path& stagingDir,
    const std::filesystem::path& destinationDir)
{
  std::error_code ec;
  vector<std::filesystem::path> entries;
  for (std::filesystem::directory_iterator it(stagingDir, ec);
       !ec && it != std::filesystem::directory_iterator();
       it.increment(ec)) {
    entries.push_back(it->path());
  }

  if (ec) {
    return Error(
        "Failed to enumerate staged archive directory '" +
        stagingDir.string() + "': " + ec.message());
  }

  foreach (const std::filesystem::path& srcPath, entries) {
    const std::filesystem::path dstPath =
      destinationDir / srcPath.filename();

    const std::filesystem::file_status srcStatus =
      std::filesystem::symlink_status(srcPath, ec);
    if (ec) {
      return Error(
          "Failed to stat staged archive entry '" +
          srcPath.string() + "': " + ec.message());
    }

    const std::filesystem::file_status dstStatus =
      std::filesystem::symlink_status(dstPath, ec);
    if (dstStatus.type() == std::filesystem::file_type::not_found) {
      ec.clear();

      const bool restoreDirPerms =
        std::filesystem::is_directory(srcStatus) &&
        (srcStatus.permissions() & std::filesystem::perms::owner_write) ==
          std::filesystem::perms::none;
      if (restoreDirPerms) {
        std::filesystem::permissions(
            srcPath,
            std::filesystem::perms::owner_write,
            std::filesystem::perm_options::add,
            ec);
        ec.clear();
      }

      std::filesystem::rename(srcPath, dstPath, ec);
      if (ec) {
        return Error(
            "Failed to move extracted entry to '" +
            dstPath.string() + "': " + ec.message());
      }

      if (restoreDirPerms) {
        std::filesystem::permissions(
            dstPath,
            srcStatus.permissions(),
            std::filesystem::perm_options::replace,
            ec);
        ec.clear();
      }
      continue;
    }

    if (ec) {
      return Error(
          "Failed to stat destination entry '" +
          dstPath.string() + "': " + ec.message());
    }

    if (std::filesystem::is_symlink(dstStatus)) {
      return Error(
          "Refusing to overwrite or traverse pre-existing symlink '" +
          dstPath.string() + "' during archive extraction");
    }

    if (std::filesystem::is_directory(srcStatus) &&
        std::filesystem::is_directory(dstStatus)) {
      Option<Error> nested = mergeExtractedTree(srcPath, dstPath);
      if (nested.isSome()) {
        return nested;
      }
      continue;
    }

    if (!std::filesystem::is_directory(srcStatus) &&
        !std::filesystem::is_directory(dstStatus)) {
      std::filesystem::rename(srcPath, dstPath, ec);
      if (ec) {
        return Error(
            "Failed to replace destination file '" +
            dstPath.string() + "': " + ec.message());
      }
      continue;
    }

    return Error(
        "Extracted archive entry conflicts with existing entry type at '" +
        dstPath.string() + "'");
  }

  return None();
}


// Try to extract sourcePath into directory. If sourcePath is
// recognized as an archive it will be extracted and true returned;
// if not recognized then false will be returned. An Error is
// returned if the extraction command fails.
static Try<bool> extract(
    const string& sourcePath,
    const string& destinationDirectory)
{
  const bool isTar =
    strings::endsWith(sourcePath, ".tar") ||
    strings::endsWith(sourcePath, ".tgz") ||
    strings::endsWith(sourcePath, ".tar.gz") ||
    strings::endsWith(sourcePath, ".tbz2") ||
    strings::endsWith(sourcePath, ".tar.bz2") ||
    strings::endsWith(sourcePath, ".txz") ||
    strings::endsWith(sourcePath, ".tar.xz");
  const bool isZip = strings::endsWith(sourcePath, ".zip");
  const bool isGz = !isTar && strings::endsWith(sourcePath, ".gz");

  if (!isTar && !isZip && !isGz) {
    return false;
  }

  if (isZip) {
    Option<Error> zipError = validateZipArchiveEntries(sourcePath);
    if (zipError.isSome()) {
      return Error(
          "Failed to extract '" + sourcePath + "': " + zipError->message);
    }
  }

  string gzFilename;
  if (isGz) {
    string pathWithoutExtension = sourcePath.substr(0, sourcePath.length() - 3);
    gzFilename = Path(pathWithoutExtension).basename();
    if (gzFilename.empty() || gzFilename == "." || gzFilename == "..") {
      return Error(
          "Failed to extract '" + sourcePath +
          "': invalid output filename '" + gzFilename + "'");
    }
  }

  Try<string> stagingDir = os::mkdtemp(
      path::join(destinationDirectory, ".medios-extract-XXXXXX"));
  if (stagingDir.isError()) {
    return Error(
        "Failed to create staging directory in '" + destinationDirectory +
        "': " + stagingDir.error());
  }

  struct StagingCleanup
  {
    string dir;
    ~StagingCleanup()
    {
      if (dir.empty()) {
        return;
      }
      std::error_code ec;
      for (std::filesystem::recursive_directory_iterator it(
               dir,
               std::filesystem::directory_options::none,
               ec);
           !ec && it != std::filesystem::recursive_directory_iterator();
           it.increment(ec)) {
        const std::filesystem::file_status st = it->symlink_status(ec);
        if (!ec && std::filesystem::is_directory(st)) {
          std::filesystem::permissions(
              it->path(),
              std::filesystem::perms::owner_all,
              std::filesystem::perm_options::add,
              ec);
        }
        ec.clear();
      }
      os::rmdir(dir);
    }
  } stagingCleanup{stagingDir.get()};

  Option<Subprocess::IO> in = None();
  Option<Subprocess::IO> out = None();
  vector<string> command;

  // Extract any .tar (including compressed variants) or zip files by
  // shelling out into an empty staging directory first, rather than depending
  // on libarchive or extracting directly over pre-existing sandbox symlinks.
  // `tar` auto-detects gzip/bzip2/xz compression from the file contents.
  // Without `-P`, both GNU tar and bsdtar strip a leading `/` and skip any
  // member whose name contains `..`, so an archive can't write outside the
  // staging directory (#398). GNU tar has no `--no-absolute-names` option and
  // exits 64 on it (#683).
  if (isTar) {
    command = {
      "tar",
      "-C",
      stagingDir.get(),
      "--no-same-owner",
      "--no-same-permissions",
      "-xf",
      sourcePath};
  } else if (isZip) {
    command = {"unzip", "-o", "-d", stagingDir.get(), sourcePath};
  } else {
    // Unfortunately, libarchive can't extract bare files, so leave this to
    // the 'gunzip' program, if it exists.
    command = {"gunzip", "-d", "-c"};
    in = Subprocess::PATH(sourcePath);
    out = Subprocess::PATH(path::join(stagingDir.get(), gzFilename));
  }

  CHECK_GT(command.size(), 0u);

  Try<Subprocess> extractProcess = subprocess(
      command[0],
      command,
      in.getOrElse(Subprocess::PATH(os::DEV_NULL)),
      out.getOrElse(Subprocess::FD(STDOUT_FILENO)),
      Subprocess::FD(STDERR_FILENO));

  if (extractProcess.isError()) {
    return Error(
        "Failed to extract '" + sourcePath + "': '" +
        strings::join(" ", command) + "' failed: " +
        extractProcess.error());
  }

  // `status()` never fails or gets discarded.
  int status = extractProcess->status()->get();
  if (!WSUCCEEDED(status)) {
    return Error(
        "Failed to extract '" + sourcePath + "': '" +
        strings::join(" ", command) + "' failed: " +
        WSTRINGIFY(status));
  }

  Option<Error> confinementError =
    verifyExtractedSymlinksConfined(stagingDir.get());
  if (confinementError.isSome()) {
    return Error(
        "Failed to extract '" + sourcePath + "': " +
        confinementError->message);
  }

  Option<Error> mergeError =
    mergeExtractedTree(stagingDir.get(), destinationDirectory);
  if (mergeError.isSome()) {
    return Error(
        "Failed to extract '" + sourcePath + "': " +
        mergeError->message);
  }

  LOG(INFO) << "Extracted '" << sourcePath << "' into '"
            << destinationDirectory << "'";

  return true;
}


static Try<string> downloadWithNet(
    const string& sourceUri,
    const string& destinationPath,
    const Option<Duration>& stallTimeout)
{
  // The net::download function only supports HTTP and HTTPS (#386, #681).
  CHECK(strings::startsWith(sourceUri, "http://") ||
        strings::startsWith(sourceUri, "https://"));

  Option<Error> targetError = medios::uri::validateUrlTarget(sourceUri);
  if (targetError.isSome()) {
    return Error(targetError->message);
  }

  LOG(INFO) << "Downloading resource from '" << redactUri(sourceUri)
            << "' to '" << destinationPath << "'";

  Try<int> code = net::download(sourceUri, destinationPath, stallTimeout);
  if (code.isError()) {
    return Error("Error downloading resource: " + code.error());
  } else {
    if (code.get() != 200) {
      return Error("Error downloading resource, received HTTP return code " +
                   stringify(code.get()));
    }
  }

  return destinationPath;
}


// TODO(coffler): Refactor code to eliminate redundant function.
static Try<string> copyFile(
    const string& sourcePath, const string& destinationPath)
{
  const Try<Nothing> result = os::copyfile(sourcePath, destinationPath);

  if (result.isError()) {
    return Error(result.error());
  }

  return destinationPath;
}


static Try<string> download(
    const string& _sourceUri,
    const string& destinationPath,
    const Option<string>& frameworksHome,
    const Option<Duration>& stallTimeout)
{
  // Trim leading whitespace for 'sourceUri'.
  const string sourceUri = strings::trim(_sourceUri, strings::PREFIX);

  Try<Nothing> validation = Fetcher::validateUri(sourceUri);
  if (validation.isError()) {
    return Error(validation.error());
  }

  // A store is delivered as a STORE volume on the task, never staged in
  // through the fetcher; an object store's stage-in is not written
  // (DR-036).
  if (strings::startsWith(sourceUri, "store://")) {
    return Error(
        "URI '" + sourceUri + "' names a store; a store is mounted as a "
        "STORE volume on the task and is not fetched");
  }

  // 1. Try to fetch using a local copy.
  // We regard as local: "file://" or the absence of any URI scheme.
  Result<string> sourcePath =
    Fetcher::uriToLocalPath(sourceUri, frameworksHome);

  if (sourcePath.isError()) {
    return Error(sourcePath.error());
  } else if (sourcePath.isSome()) {
    Option<Error> localError =
      medios::uri::validateLocalSourcePath(sourcePath.get());
    if (localError.isSome()) {
      return Error(localError->message);
    }
    return copyFile(sourcePath.get(), destinationPath);
  }

  // 2. Try to fetch URI using os::net / libcurl implementation.
  // We consider http, https, ftp, ftps compatible with libcurl.
  if (Fetcher::isNetUri(sourceUri)) {
    return downloadWithNet(sourceUri, destinationPath, stallTimeout);
  }

  return Error("Unsupported URI scheme for resource: " + sourceUri);
}


// TODO(bernd-medios): Refactor this into stout so that we can more easily
// chmod an executable. For example, we could define some static flags
// so that someone can do: os::chmod(path, EXECUTABLE_CHMOD_FLAGS).
static Try<string> chmodExecutable(const string& filePath)
{
  Try<Nothing> chmod = os::chmod(
      filePath, S_IRWXU | S_IRGRP | S_IXGRP | S_IROTH | S_IXOTH);
  if (chmod.isError()) {
    return Error("Failed to chmod executable '" +
                 filePath + "': " + chmod.error());
  }

  return filePath;
}


// Fails unless the file at 'path' has the URI's 'sha256', when it names one.
static Try<Nothing> verifySha256(
    const CommandInfo::URI& uri,
    const string& path)
{
  if (!uri.has_sha256()) {
    return Nothing();
  }

  Future<string> digest = command::sha256(Path(path));
  digest.await();
  if (!digest.isReady()) {
    return Error(
        "Failed to compute sha256 of '" + path + "': " +
        (digest.isFailed() ? digest.failure() : "discarded"));
  }

  if (digest.get() != uri.sha256()) {
    return Error(
        "sha256 mismatch for '" + uri.value() + "': expected " +
        uri.sha256() + ", got " + digest.get());
  }

  return Nothing();
}


// Returns the resulting file or in case of extraction the destination
// directory (for logging).
static Try<string> fetchBypassingCache(
    const CommandInfo::URI& uri,
    const string& sandboxDirectory,
    const Option<string>& frameworksHome,
    const Option<Duration>& stallTimeout)
{
  LOG(INFO) << "Fetching '" << redactUri(uri.value())
            << "' directly into the sandbox directory";

  // TODO(mrbrowning): Factor out duplicated processing of "output_file" field
  // here and in fetchFromCache into a separate helper function.
  if (uri.has_output_file()) {
    Try<Nothing> outputValidation =
      Fetcher::validateOutputFile(uri.output_file());
    if (outputValidation.isError()) {
      return Error(outputValidation.error());
    }

    string dirname = Path(uri.output_file()).dirname();
    if (dirname != ".") {
      Try<Nothing> result =
        os::mkdir(path::join(sandboxDirectory, dirname), true);

      if (result.isError()) {
        return Error(
            "Unable to create subdirectory " + dirname +
            " in sandbox: " + result.error());
      }
    }
  }

  Try<string> outputFile = uri.has_output_file()
    ? uri.output_file()
    : Fetcher::basename(uri.value());

  if (outputFile.isError()) {
    return Error(outputFile.error());
  }

  string path = path::join(sandboxDirectory, outputFile.get());

  Try<string> downloaded =
    download(uri.value(), path, frameworksHome, stallTimeout);
  if (downloaded.isError()) {
    return Error(downloaded.error());
  }

  Try<Nothing> verified = verifySha256(uri, downloaded.get());
  if (verified.isError()) {
    os::rm(downloaded.get());
    return Error(verified.error());
  }

  if (uri.executable()) {
    return chmodExecutable(downloaded.get());
  } else if (uri.extract()) {
    Try<bool> extracted = extract(path, sandboxDirectory);
    if (extracted.isError()) {
      return Error(extracted.error());
    } else if (!extracted.get()) {
      LOG(WARNING) << "Copying instead of extracting resource from URI with "
                   << "'extract' flag, because it does not seem to be an "
                   << "archive: " << uri.value();
    }
  }

  return downloaded;
}


// Returns the resulting file or in case of extraction the destination
// directory (for logging).
static Try<string> fetchFromCache(
    const FetcherInfo::Item& item,
    const string& cacheDirectory,
    const string& sandboxDirectory)
{
  LOG(INFO) << "Fetching URI '" << redactUri(item.uri().value())
            << "' from cache";

  if (item.uri().has_output_file()) {
    Try<Nothing> outputValidation =
      Fetcher::validateOutputFile(item.uri().output_file());
    if (outputValidation.isError()) {
      return Error(outputValidation.error());
    }

    string dirname = Path(item.uri().output_file()).dirname();
    if (dirname != ".") {
      Try<Nothing> result =
        os::mkdir(path::join(sandboxDirectory, dirname), true);

      if (result.isError()) {
        return Error(
          "Unable to create subdirectory " + dirname +
          " in sandbox: " + result.error());
      }
    }
  }

  Try<string> outputFile = item.uri().has_output_file()
    ? item.uri().output_file()
    : Fetcher::basename(item.uri().value());

  if (outputFile.isError()) {
    return Error(outputFile.error());
  }

  string destinationPath = path::join(sandboxDirectory, outputFile.get());

  // Non-empty cache filename is guaranteed by the callers of this function.
  CHECK(!item.cache_filename().empty());

  string sourcePath = path::join(cacheDirectory, item.cache_filename());

  Try<Nothing> verified = verifySha256(item.uri(), sourcePath);
  if (verified.isError()) {
    return Error(verified.error());
  }

  if (item.uri().executable()) {
    Try<string> copied = copyFile(sourcePath, destinationPath);
    if (copied.isError()) {
      return Error(copied.error());
    }

    return chmodExecutable(copied.get());
  } else if (item.uri().extract()) {
    Try<bool> extracted = extract(sourcePath, sandboxDirectory);
    if (extracted.isError()) {
      return Error(extracted.error());
    } else if (extracted.get()) {
      return sandboxDirectory;
    } else {
      LOG(WARNING) << "Copying instead of extracting resource from URI with "
                   << "'extract' flag, because it does not seem to be an "
                   << "archive: " << item.uri().value();
    }
  }

  return copyFile(sourcePath, destinationPath);
}


// Returns the resulting file or in case of extraction the destination
// directory (for logging).
static Try<string> fetchThroughCache(
    const FetcherInfo::Item& item,
    const Option<string>& cacheDirectory,
    const string& sandboxDirectory,
    const Option<string>& frameworksHome,
    const Option<Duration>& stallTimeout)
{
  if (cacheDirectory.isNone() || cacheDirectory->empty()) {
    return Error("Cache directory not specified");
  }

  if (!item.has_cache_filename() || item.cache_filename().empty()) {
    // This should never happen if this program is used by the Medios
    // node and could then be a CHECK. But other uses are possible.
    return Error("No cache file name for: " + item.uri().value());
  }

  CHECK_NE(FetcherInfo::Item::BYPASS_CACHE, item.action())
    << "Unexpected fetcher action selector";

  CHECK(os::exists(cacheDirectory.get()))
    << "Fetcher cache directory was expected to exist but was not found";

  if (item.action() == FetcherInfo::Item::DOWNLOAD_AND_CACHE) {
    const string cachePath =
      path::join(cacheDirectory.get(), item.cache_filename());

    if (!os::exists(cachePath)) {
      Try<string> downloaded = download(
          item.uri().value(),
          cachePath,
          frameworksHome,
          stallTimeout);

      if (downloaded.isError()) {
        return Error(downloaded.error());
      }
    }
  }

  return fetchFromCache(item, cacheDirectory.get(), sandboxDirectory);
}


// Returns the resulting file or in case of extraction the destination
// directory (for logging).
static Try<string> fetch(
    const FetcherInfo::Item& item,
    const Option<string>& cacheDirectory,
    const string& sandboxDirectory,
    const Option<string>& frameworksHome,
    const Option<Duration>& stallTimeout)
{
  LOG(INFO) << "Fetching URI '" << redactUri(item.uri().value()) << "'";

  if (item.action() == FetcherInfo::Item::BYPASS_CACHE) {
    return fetchBypassingCache(
        item.uri(),
        sandboxDirectory,
        frameworksHome,
        stallTimeout);
  }

  return fetchThroughCache(
      item,
      cacheDirectory,
      sandboxDirectory,
      frameworksHome,
      stallTimeout);
}


// Checks to see if it's necessary to create a fetcher cache directory for this
// user, and creates it if so.
static Try<Nothing> createCacheDirectory(const FetcherInfo& fetcherInfo)
{
  if (!fetcherInfo.has_cache_directory()) {
    return Nothing();
  }

  foreach (const FetcherInfo::Item& item, fetcherInfo.items()) {
    if (item.action() != FetcherInfo::Item::BYPASS_CACHE) {
      // If this user has fetched anything into the cache before, their cache
      // directory will already exist. Set `recursive = true` when calling
      // `os::mkdir` to ensure no error is returned in this case.
      Try<Nothing> mkdir = os::mkdir(fetcherInfo.cache_directory(), true);
      if (mkdir.isError()) {
        return mkdir;
      }

      if (fetcherInfo.has_user()) {
        // Fetching is performed as the task's user,
        // so chown the cache directory.

        Try<Nothing> chown = os::chown(
            fetcherInfo.user(),
            fetcherInfo.cache_directory(),
            false);

        if (chown.isError()) {
          return chown;
        }
      }

      break;
    }
  }

  return Nothing();
}


// This "fetcher program" is invoked by the node's fetcher actor
// (Fetcher, FetcherProcess) to "fetch" URIs into the sandbox directory
// of a given task. Its parameters are provided in the form of the env
// var MEDIOS_FETCHER_INFO which contains a FetcherInfo (see
// fetcher.proto) object formatted in JSON. These are set by the actor
// to indicate what set of URIs to process and how to proceed with
// each one. A URI can be downloaded directly to the task's sandbox
// directory or it can be copied to a cache first or it can be reused
// from the cache, avoiding downloading. All cache management and
// bookkeeping is centralized in the node's fetcher actor, which can
// have multiple instances of this fetcher program running at any
// given time. Exit code: 0 if entirely successful, otherwise 1.
int main(int argc, char* argv[])
{
  GOOGLE_PROTOBUF_VERIFY_VERSION;

  medios::internal::logging::Flags flags;

  Try<flags::Warnings> load = flags.load("MEDIOS_", argc, argv);

  if (flags.help) {
    std::cout << flags.usage() << std::endl;
    return EXIT_SUCCESS;
  }

  if (load.isError()) {
    std::cerr << flags.usage(load.error()) << std::endl;
    return EXIT_FAILURE;
  }

  logging::initialize(argv[0], true, flags); // Catch signals.

  // Log any flag warnings (after logging is initialized).
  foreach (const flags::Warning& warning, load->warnings) {
    LOG(WARNING) << warning.message;
  }

  const Option<string> jsonFetcherInfo = os::getenv("MEDIOS_FETCHER_INFO");
  CHECK_SOME(jsonFetcherInfo)
    << "Missing MEDIOS_FETCHER_INFO environment variable";

  LOG(INFO) << "Fetcher Info: " << jsonFetcherInfo.get();

  Try<JSON::Object> parse = JSON::parse<JSON::Object>(jsonFetcherInfo.get());
  CHECK_SOME(parse) << "Failed to parse MEDIOS_FETCHER_INFO: " << parse.error();

  Try<FetcherInfo> fetcherInfo = ::protobuf::parse<FetcherInfo>(parse.get());
  CHECK_SOME(fetcherInfo)
    << "Failed to parse FetcherInfo: " << fetcherInfo.error();

  CHECK(!fetcherInfo->sandbox_directory().empty())
    << "Missing sandbox directory";

  const string sandboxDirectory = fetcherInfo->sandbox_directory();

  Try<Nothing> result = createCacheDirectory(fetcherInfo.get());
  if (result.isError()) {
    EXIT(EXIT_FAILURE)
      << "Could not create the fetcher cache directory: " << result.error();
  }

  // If the `FetcherInfo` specifies a user, use `os::su()` to fetch files as the
  // task's user to ensure that filesystem permissions are enforced.
  if (fetcherInfo->has_user()) {
    result = os::su(fetcherInfo->user());
    if (result.isError()) {
      EXIT(EXIT_FAILURE) << "Fetcher could not execute `os::su()` for user '"
                         << fetcherInfo->user() << "'";
    }
  }

  const Option<string> cacheDirectory =
    fetcherInfo->has_cache_directory()
      ? Option<string>::some(fetcherInfo->cache_directory())
      : Option<string>::none();

  const Option<string> frameworksHome =
    fetcherInfo->has_frameworks_home()
      ? Option<string>::some(fetcherInfo->frameworks_home())
      : Option<string>::none();

  const Option<Duration> stallTimeout =
    fetcherInfo->has_stall_timeout()
      ? Nanoseconds(fetcherInfo->stall_timeout().nanoseconds())
      : Option<Duration>::none();

  // Fetch each URI to a local file and chmod if necessary.
  foreach (const FetcherInfo::Item& item, fetcherInfo->items()) {
    Try<string> fetched = fetch(
        item, cacheDirectory, sandboxDirectory, frameworksHome, stallTimeout);
    if (fetched.isError()) {
      EXIT(EXIT_FAILURE)
        << "Failed to fetch '" << redactUri(item.uri().value())
        << "': " + fetched.error();
    } else {
      LOG(INFO) << "Fetched '" << redactUri(item.uri().value())
                << "' to '" << fetched.get() << "'";
    }
  }

  LOG(INFO) << "Successfully fetched all URIs into "
            << "'" << sandboxDirectory << "'";

  return 0;
}
