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

#include <atomic>
#include <memory>
#include <string>

#include <gtest/gtest.h>

#include <medios/controller/detector.hpp>

#include <process/clock.hpp>
#include <process/future.hpp>
#include <process/gtest.hpp>
#include <process/pid.hpp>

#include <stout/ip.hpp>
#include <stout/option.hpp>

#include "controller/detector/standalone.hpp"

using medios::controller::detector::ControllerDetector;
using medios::controller::detector::ControllerResolver;
using medios::controller::detector::StandaloneControllerDetector;

using process::Clock;
using process::Failure;
using process::Future;
using process::UPID;

using std::string;

namespace medios {
namespace internal {
namespace tests {

namespace {

const Duration INTERVAL = Seconds(10);

// A resolver whose answer the test sets. It returns ready futures, so a
// lookup completes before `Clock::settle()` returns.
struct FakeResolver
{
  Option<net::IP> answer; // None makes the lookup fail.
  std::atomic<int> calls{0};

  ControllerResolver resolver()
  {
    return [this](const string&) -> Future<net::IP> {
      ++calls;
      if (answer.isNone()) {
        return Failure("no such name");
      }
      return answer.get();
    };
  }
};


UPID namedController(const string& ip)
{
  UPID pid("controller", net::IP::parse(ip, AF_INET).get(), 5150);
  pid.host = "controller.test";
  return pid;
}


string addressOf(const Option<ControllerInfo>& info)
{
  return info.isSome() ? info->address().ip() : "<none>";
}

} // namespace {


// After the name moves, the pending detection completes with the
// controller at the new address and the same port.
TEST(StandaloneControllerDetectorTest, NameMoveAppointsNewAddress)
{
  Clock::pause();

  FakeResolver fake;
  fake.answer = net::IP::parse("10.0.0.1", AF_INET).get();

  StandaloneControllerDetector detector(
      namedController("10.0.0.1"), INTERVAL, fake.resolver());

  Future<Option<ControllerInfo>> first = detector.detect();
  AWAIT_READY(first);
  EXPECT_EQ("10.0.0.1", addressOf(first.get()));

  Future<Option<ControllerInfo>> next = detector.detect(first.get());

  fake.answer = net::IP::parse("10.0.0.2", AF_INET).get();
  Clock::advance(INTERVAL);
  Clock::settle();

  AWAIT_READY(next);
  EXPECT_EQ("10.0.0.2", addressOf(next.get()));
  EXPECT_EQ(5150, next->get().address().port());

  Clock::resume();
}


// A lookup that returns the same address does not complete the pending
// detection. `createControllerInfo` puts a fresh UUID in `id`, so
// rebuilding the controller on every lookup would look like a new
// controller each time and force a reregistration.
TEST(StandaloneControllerDetectorTest, UnchangedAddressKeepsDetectionPending)
{
  Clock::pause();

  FakeResolver fake;
  fake.answer = net::IP::parse("10.0.0.1", AF_INET).get();

  StandaloneControllerDetector detector(
      namedController("10.0.0.1"), INTERVAL, fake.resolver());

  Future<Option<ControllerInfo>> first = detector.detect();
  AWAIT_READY(first);

  Future<Option<ControllerInfo>> next = detector.detect(first.get());

  for (int i = 0; i < 3; ++i) {
    Clock::advance(INTERVAL);
    Clock::settle();
  }

  EXPECT_EQ(3, fake.calls.load());
  EXPECT_TRUE(next.isPending());

  next.discard();
  Clock::resume();
}


// A failed lookup keeps the current controller, and the detector keeps
// looking the name up, so it follows the name once it resolves again.
TEST(StandaloneControllerDetectorTest, FailedLookupKeepsControllerAndRetries)
{
  Clock::pause();

  FakeResolver fake; // Fails until an answer is set.

  StandaloneControllerDetector detector(
      namedController("10.0.0.1"), INTERVAL, fake.resolver());

  Future<Option<ControllerInfo>> first = detector.detect();
  AWAIT_READY(first);
  EXPECT_EQ("10.0.0.1", addressOf(first.get()));

  Future<Option<ControllerInfo>> next = detector.detect(first.get());

  Clock::advance(INTERVAL);
  Clock::settle();
  EXPECT_EQ(1, fake.calls.load());
  EXPECT_TRUE(next.isPending());

  fake.answer = net::IP::parse("10.0.0.2", AF_INET).get();
  Clock::advance(INTERVAL);
  Clock::settle();

  AWAIT_READY(next);
  EXPECT_EQ("10.0.0.2", addressOf(next.get()));

  Clock::resume();
}


// Both forms of a standalone flag still detect the controller at
// startup: an IP literal as given, a hostname through the default
// resolver. `localhost` is the only name the test needs the system
// resolver for.
TEST(StandaloneControllerDetectorTest, CreateFromLiteralAndHostname)
{
  Try<ControllerDetector*> literal =
    ControllerDetector::create(string("127.0.0.1:5150"));
  ASSERT_SOME(literal);
  std::unique_ptr<ControllerDetector> literalDetector(literal.get());

  Future<Option<ControllerInfo>> fromLiteral = literalDetector->detect();
  AWAIT_READY(fromLiteral);
  EXPECT_EQ("127.0.0.1", addressOf(fromLiteral.get()));

  Try<ControllerDetector*> named =
    ControllerDetector::create(string("localhost:5150"));
  ASSERT_SOME(named);
  std::unique_ptr<ControllerDetector> namedDetector(named.get());

  Future<Option<ControllerInfo>> fromName = namedDetector->detect();
  AWAIT_READY(fromName);
  EXPECT_EQ("127.0.0.1", addressOf(fromName.get()));
}

} // namespace tests {
} // namespace internal {
} // namespace medios {
