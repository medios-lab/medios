// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef __COMMON_LAUNCHER_DIR_HPP__
#define __COMMON_LAUNCHER_DIR_HPP__

#include <sys/stat.h>
#include <unistd.h>

#ifdef __APPLE__
#include <mach-o/dyld.h>
#endif

#include <cstdint>
#include <string>
#include <vector>

#include <stout/error.hpp>
#include <stout/option.hpp>
#include <stout/os/exists.hpp>
#include <stout/os/getenv.hpp>
#include <stout/os/realpath.hpp>
#include <stout/path.hpp>
#include <stout/result.hpp>

namespace medios {
namespace internal {

inline Option<std::string> currentExecutableDir()
{
#ifdef __linux__
  const Result<std::string> resolved = os::realpath("/proc/self/exe");
  if (resolved.isSome()) {
    return Path(resolved.get()).dirname();
  }
#elif defined(__APPLE__)
  uint32_t size = 0;
  _NSGetExecutablePath(nullptr, &size);
  if (size > 0) {
    std::vector<char> buffer(size + 1, '\0');
    if (_NSGetExecutablePath(buffer.data(), &size) == 0) {
      const Result<std::string> resolved = os::realpath(buffer.data());
      if (resolved.isSome()) {
        return Path(resolved.get()).dirname();
      }
    }
  }
#endif
  return None();
}


inline bool containsLauncherHelpers(const std::string& directory)
{
  return os::exists(path::join(directory, "medios-executor")) ||
         os::exists(path::join(directory, "medios-containerizer")) ||
         os::exists(path::join(directory, "medios-fetcher"));
}


inline bool isSafeBuildFallbackDir(const std::string& directory)
{
  struct stat st;
  if (::stat(directory.c_str(), &st) != 0 || !S_ISDIR(st.st_mode)) {
    return false;
  }

  if ((st.st_mode & S_IWOTH) != 0) {
    return false;
  }

  // When running as root outside `sudo` test runs, never fall back to a
  // compile-time build directory owned by a non-root UID.
  if (::geteuid() == 0 &&
      st.st_uid != 0 &&
      os::getenv("SUDO_UID").isNone()) {
    return false;
  }

  return containsLauncherHelpers(directory);
}


inline std::string resolveDefaultLauncherDir(
    const Option<std::string>& exeDir,
    const std::string& buildFallback)
{
  if (exeDir.isSome()) {
    if (containsLauncherHelpers(exeDir.get())) {
      return exeDir.get();
    }

    const Result<std::string> libexecDir =
      os::realpath(path::join(exeDir.get(), "..", "libexec", "medios"));
    if (libexecDir.isSome() && containsLauncherHelpers(libexecDir.get())) {
      return libexecDir.get();
    }
  }

  if (isSafeBuildFallbackDir(buildFallback)) {
    return buildFallback;
  }

  return exeDir.getOrElse(buildFallback);
}


inline std::string defaultLauncherDir(const std::string& buildFallback)
{
  return resolveDefaultLauncherDir(currentExecutableDir(), buildFallback);
}


inline Option<Error> validateLauncherDirForDaemon(
    const std::string& launcherDir,
    uid_t effectiveUid)
{
  if (effectiveUid != 0) {
    return None();
  }

  struct stat launcherStat;
  if (::stat(launcherDir.c_str(), &launcherStat) == 0 &&
      (launcherStat.st_mode & S_IWOTH) != 0) {
    return Error(
        "Refusing to start medios-node as root with world-writable "
        "--launcher_dir '" + launcherDir + "'");
  }

  return None();
}

} // namespace internal {
} // namespace medios {

#endif // __COMMON_LAUNCHER_DIR_HPP__
