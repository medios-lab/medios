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

#ifndef __CONTROLLER_DETECTOR_STANDALONE_HPP__
#define __CONTROLLER_DETECTOR_STANDALONE_HPP__

#include <functional>
#include <string>

#include <medios/medios.hpp>

#include <medios/controller/detector.hpp>

#include <process/future.hpp>
#include <process/pid.hpp>

#include <stout/duration.hpp>
#include <stout/ip.hpp>
#include <stout/option.hpp>

namespace medios {
namespace controller {
namespace detector {

// How often a detector built from a controller hostname looks the name up
// again. Default, not measured: a controller replaced behind a stable DNS
// name (observed: about 110 s for a container service to move the name)
// is found at most this long after the name moves, well inside the
// controller's 10 minute reregistration window, for one DNS lookup per
// interval per process.
constexpr Duration DEFAULT_CONTROLLER_RESOLVE_INTERVAL = Seconds(10);

// Resolves a hostname to the IPv4 address the controller is dialled at.
// The default runs `net::getIP` off the detector's actor, because
// `getaddrinfo` blocks.
using ControllerResolver =
  std::function<process::Future<net::IP>(const std::string& hostname)>;

ControllerResolver defaultControllerResolver();

// Forward declarations.
class StandaloneControllerDetectorProcess;

// A standalone implementation of the ControllerDetector with no external
// discovery mechanism so the user has to manually appoint a leader
// to the detector for it to be detected.
class StandaloneControllerDetector : public ControllerDetector
{
public:
  StandaloneControllerDetector();
  // Use this constructor if the leader is known beforehand so it is
  // unnecessary to call 'appoint()' separately.
  explicit StandaloneControllerDetector(const ControllerInfo& leader);

  // Same as above but takes UPID as the parameter.
  explicit StandaloneControllerDetector(const process::UPID& leader);

  // For a controller named by hostname (`leader.host` is set). Every
  // `interval` the detector resolves the name again and, when the address
  // differs from the appointed one, appoints the controller at the new
  // address with the same id and port. A failed lookup keeps the current
  // controller. Only the first address of the lookup is compared, so the
  // name must carry one A record; with several, the lookup order can make
  // the detector switch between them.
  StandaloneControllerDetector(
      const process::UPID& leader,
      const Duration& interval,
      const ControllerResolver& resolver);

  ~StandaloneControllerDetector() override;

  // Appoint the leading controller so it can be *detected*.
  void appoint(const Option<ControllerInfo>& leader);

  // Same as above but takes 'UPID' as the parameter.
  void appoint(const process::UPID& leader);

  process::Future<Option<ControllerInfo>> detect(
      const Option<ControllerInfo>& previous = None()) override;

private:
  StandaloneControllerDetectorProcess* process;
};

} // namespace detector {
} // namespace controller {
} // namespace medios {

#endif // __CONTROLLER_DETECTOR_STANDALONE_HPP__
