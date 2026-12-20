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
// limitations under the License

#include <string>
#include <vector>

#include <process/firewall.hpp>
#include <process/http.hpp>
#include <process/process.hpp>

#include <stout/foreach.hpp>
#include <stout/hashset.hpp>
#include <stout/strings.hpp>
#include <stout/try.hpp>

using std::string;
using std::vector;

namespace process {
namespace firewall {

namespace {

Try<string> canonicalizeEndpointPath(const string& path)
{
  const vector<string> rawTokens = strings::tokenize(path, "/");
  vector<string> decodedTokens;
  decodedTokens.reserve(rawTokens.size());

  foreach (const string& token, rawTokens) {
    Try<string> decoded = http::decode(token);
    if (decoded.isError()) {
      return Error(decoded.error());
    }

    if (decoded->empty() || decoded.get() == ".") {
      continue;
    }

    if (decoded.get() == "..") {
      return Error("Relative '..' segment in endpoint path");
    }

    decodedTokens.push_back(decoded.get());
  }

  if (decodedTokens.empty()) {
    return "/";
  }

  return "/" + strings::join("/", decodedTokens);
}

} // namespace {


DisabledEndpointsFirewallRule::DisabledEndpointsFirewallRule(
    const hashset<string>& _paths)
{
  foreach (const string& path, _paths) {
    Try<string> canonical = canonicalizeEndpointPath(path);
    const string normalized = canonical.isSome() ? canonical.get() : path;
    rawPaths.insert(normalized);
    paths.insert(normalized);

    Try<string> resolvedCanonical =
      canonicalizeEndpointPath(process::absolutePath(normalized));
    if (resolvedCanonical.isSome()) {
      paths.insert(resolvedCanonical.get());
    } else {
      paths.insert(process::absolutePath(normalized));
    }
  }
}


Option<http::Response> DisabledEndpointsFirewallRule::apply(
    const network::inet::Socket&,
    const http::Request& request)
{
  if (rawPaths.empty() && paths.empty()) {
    return None();
  }

  Try<string> canonicalRequest = canonicalizeEndpointPath(request.url.path);
  if (canonicalRequest.isError()) {
    return http::Forbidden("Endpoint '" + request.url.path + "' is disabled");
  }

  if (paths.contains(canonicalRequest.get())) {
    return http::Forbidden("Endpoint '" + request.url.path + "' is disabled");
  }

  // Re-evaluate `process::absolutePath` against currently spawned processes so
  // rules installed before built-in actors (such as `FilesProcess`) spawn
  // still match their canonical actor paths.
  foreach (const string& rawPath, rawPaths) {
    const string resolved = process::absolutePath(rawPath);
    Try<string> canonicalResolved = canonicalizeEndpointPath(resolved);
    const string target =
      canonicalResolved.isSome() ? canonicalResolved.get() : resolved;
    if (target == canonicalRequest.get()) {
      return http::Forbidden("Endpoint '" + request.url.path + "' is disabled");
    }
  }

  return None();
}

} // namespace firewall {
} // namespace process {
