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

// Simulation suite (Sim B) verifying External Resource Providers v2
// behavioral properties P1 through P10 and Generation G02 behavioral scenarios
// S01 through S06 against the real Controller, HierarchicalDRFAllocator,
// ExternalResourceCoordinator, ResourceProviderManager, and Node.

#include <map>
#include <mutex>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include <gmock/gmock.h>

#include <medios/v1/medios.hpp>
#include <medios/v1/resources.hpp>
#include <medios/v1/resource_provider.hpp>
#include <medios/v1/scheduler.hpp>

#include <process/clock.hpp>
#include <process/future.hpp>
#include <process/gmock.hpp>
#include <process/gtest.hpp>
#include <process/http.hpp>
#include <process/owned.hpp>

#include <stout/duration.hpp>
#include <stout/foreach.hpp>
#include <stout/json.hpp>
#include <stout/option.hpp>
#include <stout/os.hpp>
#include <stout/path.hpp>
#include <stout/protobuf.hpp>
#include <stout/stringify.hpp>
#include <stout/strings.hpp>
#include <stout/uuid.hpp>

#include "common/http.hpp"
#include "controller/controller.hpp"
#include "controller/detector/standalone.hpp"
#include "controller/flags.hpp"
#include "internal/evolve.hpp"
#include "resource_provider/external_ledger.hpp"
#include "tests/containerizer.hpp"
#include "tests/external_resource_provider_test_helpers.hpp"
#include "tests/medios.hpp"

using medios::controller::detector::StandaloneControllerDetector;
using medios::resource_provider::ExternalConsumableLedger;

using process::Clock;
using process::Future;
using process::Owned;
using process::Promise;
using process::UPID;

using std::map;
using std::mutex;
using std::pair;
using std::set;
using std::string;
using std::vector;

using testing::_;
using testing::AtMost;
using testing::DoAll;
using testing::Return;

namespace medios {
namespace internal {
namespace tests {

namespace mv1 = ::medios::v1;

using erp_test::basicAuthHeaders;
using erp_test::createExecId;
using erp_test::ProgrammableExternalScheduler;
using erp_test::ScopedProcess;
using erp_test::SimExternalPool;
using erp_test::ZeroBufferExternalScheduler;

namespace {

ExecutorID createExecutorId(const string& value)
{
  return createExecId(value);
}

void drainIo()
{
  os::sleep(Milliseconds(25));
  Clock::settle();
}

void maybeWriteG02Evidence(const string& scenarioId, const JSON::Object& doc)
{
  const Option<string> envDir = os::getenv("G02_EVIDENCE_DIR");
  if (envDir.isNone() || envDir->empty()) {
    return;
  }
  CHECK_SOME(os::mkdir(envDir.get()));
  CHECK_SOME(
      os::write(path::join(envDir.get(), scenarioId + ".json"),
                stringify(doc) + "\n"));
}

mv1::Resources carveTaskBundle(
    const mv1::Offer& nodeOffer,
    const vector<const mv1::Offer*>& extOffers,
    const vector<pair<string, double>>& nodeScalars,
    const vector<std::tuple<string, string, double>>& extProviderSlices)
{
  mv1::Resources out;
  for (const auto& req : nodeScalars) {
    for (const mv1::Resource& r : nodeOffer.resources()) {
      if (r.name() == req.first && r.type() == mv1::Value::SCALAR) {
        mv1::Resource s = r;
        s.mutable_scalar()->set_value(req.second);
        out += s;
        break;
      }
    }
  }
  for (const auto& extReq : extProviderSlices) {
    const string& resName = std::get<0>(extReq);
    const string& pid = std::get<1>(extReq);
    const double val = std::get<2>(extReq);
    for (const mv1::Offer* extOffer : extOffers) {
      for (const mv1::Resource& r : extOffer->resources()) {
        if (r.name() == resName &&
            r.has_provider_id() &&
            r.provider_id().value() == pid) {
          mv1::Resource s = r;
          s.mutable_scalar()->set_value(val);
          out += s;
          break;
        }
      }
    }
  }
  return out;
}

Option<string> extractOfferTextAttr(const mv1::Offer& offer, const string& name)
{
  for (const mv1::Attribute& attr : offer.attributes()) {
    if (attr.name() == name && attr.type() == mv1::Value::TEXT) {
      return attr.text().value();
    }
  }
  return None();
}

} // namespace


class ExternalResourceProviderSimTest : public MediosTest {};


// Scenario 1 (`P1`, `P2`, `P3`, `P5`, `P9`):
// Two competing zero-buffer frameworks contend for `4 llm_slots` (`REUSABLE`)
// and `1,000 llm_credits` (`CONSUMABLE`). Each framework runs 4 tasks needing
// `cpus:1;mem:256;llm_slots:1;llm_credits:100`, settles 70 spent credits, and
// finishes.
TEST_F(
    ExternalResourceProviderSimTest,
    TwoZeroBufferFrameworksProgressAndSettleIndependently)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);
  controllerFlags.offer_timeout = Seconds(10);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID execIdA = createExecutorId("exec-fw-alpha");
  const ExecutorID execIdB = createExecutorId("exec-fw-beta");

  MockExecutor execA1(execIdA);
  MockExecutor execB1(execIdB);
  TestContainerizer containerizer1({{execIdA, &execA1}, {execIdB, &execB1}});
  EXPECT_CALL(containerizer1, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags1 = CreateNodeFlags();
  nodeFlags1.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node1 =
    StartNode(&detector, &containerizer1, nodeFlags1);
  ASSERT_SOME(node1);

  MockExecutor execA2(execIdA);
  MockExecutor execB2(execIdB);
  TestContainerizer containerizer2({{execIdA, &execA2}, {execIdB, &execB2}});
  EXPECT_CALL(containerizer2, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags2 = CreateNodeFlags();
  nodeFlags2.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node2 =
    StartNode(&detector, &containerizer2, nodeFlags2);
  ASSERT_SOME(node2);
  Clock::advance(Seconds(2));
  Clock::settle();

  mutex execMutex;
  struct DispatchedTask
  {
    ExecutorDriver* driver;
    TaskInfo task;
  };
  vector<DispatchedTask> activeTasks;

  auto recordLaunch = [&execMutex, &activeTasks](
                          ExecutorDriver* driver, const TaskInfo& task) {
    TaskStatus running;
    running.mutable_task_id()->CopyFrom(task.task_id());
    running.set_state(TASK_RUNNING);
    driver->sendStatusUpdate(running);

    std::lock_guard<mutex> lock(execMutex);
    activeTasks.push_back(DispatchedTask{driver, task});
  };

  for (MockExecutor* ex : {&execA1, &execB1, &execA2, &execB2}) {
    EXPECT_CALL(*ex, registered(_, _, _, _)).Times(testing::AnyNumber());
    EXPECT_CALL(*ex, launchTask(_, _))
      .WillRepeatedly(testing::Invoke(recordLaunch));
    EXPECT_CALL(*ex, shutdown(_)).Times(AtMost(2));
  }

  SimExternalPool slotPool(
      "llm-concurrency-pool",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      4.0,
      None());
  ScopedProcess<SimExternalPool> slotPoolGuard(&slotPool);
  slotPool.connectTo(controller.get()->pid);

  SimExternalPool creditPool(
      "llm-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      1000.0,
      string("epoch-1"));
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  creditPool.connectTo(controller.get()->pid);

  AWAIT_READY(slotPool.subscribed());
  AWAIT_READY(creditPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec spec;
  spec.scalarRequirements = {
      {"cpus", 1.0},
      {"mem", 256.0},
      {"llm_slots", 1.0},
      {"llm_credits", 100.0}};
  spec.externalResourceNames = {"llm_slots", "llm_credits"};
  spec.targetTasks = 4;

  ZeroBufferExternalScheduler schedA("fw-alpha", controllerAddr, spec);
  ZeroBufferExternalScheduler schedB("fw-beta", controllerAddr, spec);
  ScopedProcess<ZeroBufferExternalScheduler> schedAGuard(&schedA);
  ScopedProcess<ZeroBufferExternalScheduler> schedBGuard(&schedB);

  AWAIT_READY(schedA.subscribed());
  AWAIT_READY(schedB.subscribed());
  Clock::settle();

  size_t cycles = 0;
  constexpr size_t kMaxCycles = 80;
  while ((schedA.finishedCount() < 4 || schedB.finishedCount() < 4) &&
         cycles < kMaxCycles) {
    Clock::advance(controllerFlags.allocation_interval);
    Clock::settle();
    os::sleep(Milliseconds(20));
    Clock::settle();
    ++cycles;

    vector<DispatchedTask> batch;
    {
      std::lock_guard<mutex> lock(execMutex);
      batch.swap(activeTasks);
    }

    for (const DispatchedTask& dt : batch) {
      Option<string> claimId;
      Option<string> claimEpoch;
      foreach (const Label& label, dt.task.labels().labels()) {
        if (label.key() == "medios.erp.claim_id") {
          claimId = label.value();
        } else if (label.key() == "medios.erp.accounting_epoch") {
          claimEpoch = label.value();
        }
      }

      ASSERT_SOME(claimId);
      const string& taskVal = dt.task.task_id().value();
      EXPECT_TRUE(strings::contains(
          claimId.get(),
          ":" + stringify(taskVal.size()) + ":" + taskVal + ":"))
        << "Expected length-prefixed per-launch claim_id, got '"
        << claimId.get() << "'";
      EXPECT_SOME_EQ(string("epoch-1"), claimEpoch);

      AWAIT_READY(creditPool.settleClaim(claimId.get(), 70.0));
      os::sleep(Milliseconds(10));
      Clock::settle();

      TaskStatus finished;
      finished.mutable_task_id()->CopyFrom(dt.task.task_id());
      finished.set_state(TASK_FINISHED);
      dt.driver->sendStatusUpdate(finished);
      os::sleep(Milliseconds(10));
      Clock::settle();
    }
  }

  EXPECT_EQ(4u, schedA.finishedCount()) << schedA.debugSummary();
  EXPECT_EQ(4u, schedB.finishedCount()) << schedB.debugSummary();
  AWAIT_READY(schedA.completedAllTasks());
  AWAIT_READY(schedB.completedAllTasks());

  EXPECT_EQ(0u, schedA.errorCount());
  EXPECT_EQ(0u, schedB.errorCount());
  EXPECT_EQ(0u, schedA.partialOfferEventsReceived());
  EXPECT_EQ(0u, schedB.partialOfferEventsReceived());
  EXPECT_LT(cycles, kMaxCycles);

  Future<double> finalSlots = slotPool.availableCapacity();
  Future<double> finalCredits = creditPool.availableCapacity();
  AWAIT_READY(finalSlots);
  AWAIT_READY(finalCredits);
  EXPECT_DOUBLE_EQ(4.0, finalSlots.get());
  EXPECT_DOUBLE_EQ(440.0, finalCredits.get());
}


// Scenario 2 (`P7`, `P8`):
// Heterogeneous cluster + legacy framework isolation.
TEST_F(
    ExternalResourceProviderSimTest,
    HeterogeneousHardwareAndLegacyFrameworkIsolation)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID execIdGpuLlm = createExecutorId("exec-fw-gpu-llm");
  const ExecutorID execIdCpuLlm = createExecutorId("exec-fw-cpu-llm");
  const ExecutorID execIdPureCpu = createExecutorId("exec-fw-pure-cpu");

  MockExecutor execCpu1(execIdGpuLlm);
  MockExecutor execCpu2(execIdCpuLlm);
  MockExecutor execCpu3(execIdPureCpu);
  TestContainerizer containerizerCpu({
      {execIdGpuLlm, &execCpu1},
      {execIdCpuLlm, &execCpu2},
      {execIdPureCpu, &execCpu3}});
  EXPECT_CALL(containerizerCpu, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags cpuNodeFlags = CreateNodeFlags();
  cpuNodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> cpuNode =
    StartNode(&detector, &containerizerCpu, cpuNodeFlags);
  ASSERT_SOME(cpuNode);

  MockExecutor execGpu1(execIdGpuLlm);
  MockExecutor execGpu2(execIdCpuLlm);
  MockExecutor execGpu3(execIdPureCpu);
  TestContainerizer containerizerGpu({
      {execIdGpuLlm, &execGpu1},
      {execIdCpuLlm, &execGpu2},
      {execIdPureCpu, &execGpu3}});
  EXPECT_CALL(containerizerGpu, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags gpuNodeFlags = CreateNodeFlags();
  gpuNodeFlags.resources = "cpus:4;mem:4096;disk:4096;gpus:1";
  Try<Owned<cluster::Node>> gpuNode =
    StartNode(&detector, &containerizerGpu, gpuNodeFlags);
  ASSERT_SOME(gpuNode);

  auto finishImmediately = [](ExecutorDriver* driver, const TaskInfo& task) {
    TaskStatus running;
    running.mutable_task_id()->CopyFrom(task.task_id());
    running.set_state(TASK_RUNNING);
    driver->sendStatusUpdate(running);

    TaskStatus finished;
    finished.mutable_task_id()->CopyFrom(task.task_id());
    finished.set_state(TASK_FINISHED);
    driver->sendStatusUpdate(finished);
  };

  for (MockExecutor* ex :
       {&execCpu1, &execCpu2, &execCpu3, &execGpu1, &execGpu2, &execGpu3}) {
    EXPECT_CALL(*ex, registered(_, _, _, _)).Times(testing::AnyNumber());
    EXPECT_CALL(*ex, launchTask(_, _))
      .WillRepeatedly(testing::Invoke(finishImmediately));
    EXPECT_CALL(*ex, shutdown(_)).Times(AtMost(2));
  }

  SimExternalPool slotPool(
      "llm-concurrency-pool",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      0.0,
      None());
  ScopedProcess<SimExternalPool> slotPoolGuard(&slotPool);
  slotPool.connectTo(controller.get()->pid);
  AWAIT_READY(slotPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec gpuLlmSpec;
  gpuLlmSpec.scalarRequirements = {
      {"cpus", 1.0}, {"mem", 256.0}, {"gpus", 1.0}, {"llm_slots", 1.0}};
  gpuLlmSpec.externalResourceNames = {"llm_slots"};
  gpuLlmSpec.enableGpuCapability = true;
  gpuLlmSpec.targetTasks = 1;

  ZeroBufferExternalScheduler::DemandSpec cpuLlmSpec;
  cpuLlmSpec.scalarRequirements = {
      {"cpus", 1.0}, {"mem", 256.0}, {"llm_slots", 1.0}};
  cpuLlmSpec.externalResourceNames = {"llm_slots"};
  cpuLlmSpec.targetTasks = 1;

  ZeroBufferExternalScheduler::DemandSpec pureCpuSpec;
  pureCpuSpec.scalarRequirements = {{"cpus", 1.0}, {"mem", 256.0}};
  pureCpuSpec.enableExternalCapability = false;
  pureCpuSpec.targetTasks = 1;

  ZeroBufferExternalScheduler schedGpuLlm(
      "fw-gpu-llm", controllerAddr, gpuLlmSpec);
  ZeroBufferExternalScheduler schedCpuLlm(
      "fw-cpu-llm", controllerAddr, cpuLlmSpec);
  ZeroBufferExternalScheduler schedPureCpu(
      "fw-pure-cpu", controllerAddr, pureCpuSpec);

  ScopedProcess<ZeroBufferExternalScheduler> schedGpuLlmGuard(&schedGpuLlm);
  ScopedProcess<ZeroBufferExternalScheduler> schedCpuLlmGuard(&schedCpuLlm);
  ScopedProcess<ZeroBufferExternalScheduler> schedPureCpuGuard(&schedPureCpu);

  AWAIT_READY(schedGpuLlm.subscribed());
  AWAIT_READY(schedCpuLlm.subscribed());
  AWAIT_READY(schedPureCpu.subscribed());
  Clock::settle();

  for (int i = 0; i < 4; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    Clock::settle();
  }

  AWAIT_READY(schedPureCpu.completedAllTasks());
  EXPECT_EQ(0u, schedGpuLlm.offerEventsReceived());
  EXPECT_EQ(0u, schedCpuLlm.offerEventsReceived());

  AWAIT_READY(slotPool.updateCapacity(2.0));
  Clock::settle();

  for (int i = 0; i < 6; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    Clock::settle();
  }

  AWAIT_READY(schedGpuLlm.completedAllTasks());
  AWAIT_READY(schedCpuLlm.completedAllTasks());
  EXPECT_EQ(0u, schedGpuLlm.partialOfferEventsReceived());
  EXPECT_EQ(0u, schedCpuLlm.partialOfferEventsReceived());
}


// Scenario 3 (`P1`, co-offer lease timeout):
// Hung `0%`-share framework's coordinated grant expires together with node
// cooldown so a responsive peer framework progresses cleanly.
TEST_F(
    ExternalResourceProviderSimTest,
    HungPeerCoOfferLeaseExpiryAppliesCooldownAndUnblocksPeer)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(100);
  controllerFlags.offer_timeout = Seconds(1);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  MockExecutor exec(createExecutorId("exec-fw-live"));
  TestContainerizer containerizer(&exec);
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);
  Clock::advance(Seconds(2));
  Clock::settle();

  EXPECT_CALL(exec, registered(_, _, _, _)).Times(testing::AnyNumber());
  EXPECT_CALL(exec, launchTask(_, _))
    .WillOnce(testing::Invoke([](ExecutorDriver* driver, const TaskInfo& task) {
      TaskStatus running;
      running.mutable_task_id()->CopyFrom(task.task_id());
      running.set_state(TASK_RUNNING);
      driver->sendStatusUpdate(running);

      TaskStatus finished;
      finished.mutable_task_id()->CopyFrom(task.task_id());
      finished.set_state(TASK_FINISHED);
      driver->sendStatusUpdate(finished);
    }));
  EXPECT_CALL(exec, shutdown(_)).Times(AtMost(1));

  SimExternalPool slotPool(
      "llm-concurrency-pool",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      4.0,
      None());
  SimExternalPool creditPool(
      "llm-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      1000.0,
      string("epoch-1"));
  ScopedProcess<SimExternalPool> slotPoolGuard(&slotPool);
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  slotPool.connectTo(controller.get()->pid);
  creditPool.connectTo(controller.get()->pid);
  AWAIT_READY(slotPool.subscribed());
  AWAIT_READY(creditPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec hungSpec;
  hungSpec.scalarRequirements = {
      {"cpus", 1.0}, {"llm_slots", 1.0}, {"llm_credits", 100.0}};
  hungSpec.externalResourceNames = {"llm_slots", "llm_credits"};
  hungSpec.ignoreOffers = true;

  ZeroBufferExternalScheduler hungSched("fw-hung", controllerAddr, hungSpec);
  ScopedProcess<ZeroBufferExternalScheduler> hungSchedGuard(&hungSched);
  AWAIT_READY(hungSched.subscribed());
  Clock::settle();

  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  EXPECT_EQ(1u, hungSched.offerEventsReceived());

  ZeroBufferExternalScheduler::DemandSpec liveSpec = hungSpec;
  liveSpec.ignoreOffers = false;
  liveSpec.targetTasks = 1;

  ZeroBufferExternalScheduler liveSched("fw-live", controllerAddr, liveSpec);
  ScopedProcess<ZeroBufferExternalScheduler> liveSchedGuard(&liveSched);
  AWAIT_READY(liveSched.subscribed());
  Clock::settle();

  Clock::advance(Seconds(1));
  Clock::settle();
  EXPECT_EQ(3u, hungSched.rescindedCount());

  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();

  AWAIT_READY(liveSched.completedAllTasks());
  EXPECT_EQ(0u, liveSched.partialOfferEventsReceived());
}


// Scenario 4 (`P4`, `P9`):
// Multi-pool consumable partial failure + pre-dispatch compensation.
TEST_F(
    ExternalResourceProviderSimTest,
    PartialConsumableAcquisitionCompensatesAndNeverDispatchesTask)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  MockExecutor exec(createExecutorId("exec-fw-comp"));
  TestContainerizer containerizer(&exec);
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);
  Clock::advance(Seconds(2));
  Clock::settle();

  EXPECT_CALL(exec, launchTask(_, _)).Times(0);

  SimExternalPool slotPool(
      "pool-slots",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      4.0,
      None());
  SimExternalPool creditPool(
      "pool-a-credits",
      "a_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      1000.0,
      string("epoch-1"));
  SimExternalPool queryPool(
      "pool-z-queries",
      "z_queries",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      50.0,
      string("epoch-1"));

  ScopedProcess<SimExternalPool> slotPoolGuard(&slotPool);
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  ScopedProcess<SimExternalPool> queryPoolGuard(&queryPool);
  AWAIT_READY(
      queryPool.setFailReservations(true, "Upstream search quota unavailable"));
  slotPool.connectTo(controller.get()->pid);
  creditPool.connectTo(controller.get()->pid);
  queryPool.connectTo(controller.get()->pid);

  AWAIT_READY(slotPool.subscribed());
  AWAIT_READY(creditPool.subscribed());
  AWAIT_READY(queryPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec spec;
  spec.scalarRequirements = {
      {"cpus", 1.0},
      {"mem", 256.0},
      {"llm_slots", 1.0},
      {"a_credits", 100.0},
      {"z_queries", 10.0}};
  spec.externalResourceNames = {"llm_slots", "a_credits", "z_queries"};
  spec.retryDropped = false;
  spec.targetTasks = 1;

  ZeroBufferExternalScheduler sched("fw-comp", controllerAddr, spec);
  ScopedProcess<ZeroBufferExternalScheduler> schedGuard(&sched);
  AWAIT_READY(sched.subscribed());
  Clock::settle();

  Future<mv1::TaskStatus> droppedStatus = sched.nextTerminalOrDroppedStatus();

  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();

  AWAIT_READY(droppedStatus);
  EXPECT_EQ(mv1::TASK_DROPPED, droppedStatus->state());
  drainIo();

  Future<size_t> releases = creditPool.releaseCount();
  Future<double> slotsAvail = slotPool.availableCapacity();
  Future<double> creditsAvail = creditPool.availableCapacity();
  AWAIT_READY(releases);
  AWAIT_READY(slotsAvail);
  AWAIT_READY(creditsAvail);

  EXPECT_EQ(1u, releases.get());
  EXPECT_DOUBLE_EQ(4.0, slotsAvail.get());
  EXPECT_DOUBLE_EQ(1000.0, creditsAvail.get());
}


// Scenario 5 (`P6`, `P10`):
// Controller failover fencing + conservative post-failover retention.
TEST_F(
    ExternalResourceProviderSimTest,
    ControllerFailoverFencesStaleLeaderAndRetainsPriorLeaderClaims)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller1 =
    StartController(controllerFlags);
  ASSERT_SOME(controller1);

  SimExternalPool creditPool(
      "llm-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      1000.0,
      string("epoch-1"));
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  creditPool.connectTo(controller1.get()->pid);

  AWAIT_READY(creditPool.subscribed());
  Clock::settle();

  Future<string> cid1 = creditPool.controllerId();
  AWAIT_READY(cid1);
  ASSERT_FALSE(cid1->empty());

  AWAIT_READY(creditPool.seedUnackedFinishedClaim(
      id::UUID::random(), "prior-leader-task-1", 100.0));
  Clock::settle();

  controller1->reset();
  Try<Owned<cluster::Controller>> controller2 =
    StartController(controllerFlags);
  ASSERT_SOME(controller2);

  creditPool.connectTo(controller2.get()->pid);
  AWAIT_READY(creditPool.subscribed());
  drainIo();

  Future<string> cid2 = creditPool.controllerId();
  AWAIT_READY(cid2);
  ASSERT_FALSE(cid2->empty());

  EXPECT_NE(cid1.get(), cid2.get());
  EXPECT_FALSE(creditPool.acceptsControllerId(cid1.get()));
  EXPECT_TRUE(creditPool.acceptsControllerId(cid2.get()));

  Future<size_t> releases = creditPool.releaseCount();
  Future<double> remainingCredits = creditPool.availableCapacity();
  AWAIT_READY(releases);
  AWAIT_READY(remainingCredits);
  EXPECT_EQ(0u, releases.get());
  EXPECT_DOUBLE_EQ(900.0, remainingCredits.get());
}


// Scenario 6 (`P5`, `P10`):
// Epoch rollover rescinds only the rolled-over pool's offers.
TEST_F(
    ExternalResourceProviderSimTest,
    EpochRolloverIsolatesUnrelatedPoolsAndAdvancesCleanly)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  MockExecutor exec(createExecutorId("exec-fw-epoch2"));
  TestContainerizer containerizer(&exec);
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);
  Clock::advance(Seconds(2));
  Clock::settle();

  Option<string> launchedEpochLabel;
  EXPECT_CALL(exec, registered(_, _, _, _)).Times(testing::AnyNumber());
  EXPECT_CALL(exec, launchTask(_, _))
    .WillOnce(testing::Invoke(
        [&launchedEpochLabel](ExecutorDriver* driver, const TaskInfo& task) {
          foreach (const Label& label, task.labels().labels()) {
            if (label.key() == "medios.erp.accounting_epoch") {
              launchedEpochLabel = label.value();
            }
          }
          TaskStatus running;
          running.mutable_task_id()->CopyFrom(task.task_id());
          running.set_state(TASK_RUNNING);
          driver->sendStatusUpdate(running);

          TaskStatus finished;
          finished.mutable_task_id()->CopyFrom(task.task_id());
          finished.set_state(TASK_FINISHED);
          driver->sendStatusUpdate(finished);
        }));
  EXPECT_CALL(exec, shutdown(_)).Times(AtMost(1));

  SimExternalPool slotPool(
      "llm-concurrency-pool",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      4.0,
      None());
  SimExternalPool creditPool(
      "llm-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      200.0,
      string("epoch-1"));
  ScopedProcess<SimExternalPool> slotPoolGuard(&slotPool);
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  slotPool.connectTo(controller.get()->pid);
  creditPool.connectTo(controller.get()->pid);
  AWAIT_READY(slotPool.subscribed());
  AWAIT_READY(creditPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec holdSpec;
  holdSpec.scalarRequirements = {
      {"cpus", 1.0}, {"llm_slots", 1.0}, {"llm_credits", 100.0}};
  holdSpec.externalResourceNames = {"llm_slots", "llm_credits"};
  holdSpec.ignoreOffers = true;

  ZeroBufferExternalScheduler holder("fw-holder", controllerAddr, holdSpec);
  ScopedProcess<ZeroBufferExternalScheduler> holderGuard(&holder);
  AWAIT_READY(holder.subscribed());
  Clock::settle();

  Future<Nothing> holderOffer = holder.nextOfferEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(holderOffer);
  EXPECT_EQ(1u, holder.offerEventsReceived());

  Future<mv1::OfferID> rescinded = holder.nextRescind();
  AWAIT_READY(creditPool.rolloverEpoch("epoch-2", 500.0));
  AWAIT_READY(rescinded);
  drainIo();
  EXPECT_EQ(1u, holder.rescindedCount());

  AWAIT_READY(holder.teardown());
  drainIo();
  holderGuard.stop();
  Clock::settle();

  ZeroBufferExternalScheduler::DemandSpec liveSpec = holdSpec;
  liveSpec.ignoreOffers = false;
  liveSpec.targetTasks = 1;

  ZeroBufferExternalScheduler liveSched("fw-epoch2", controllerAddr, liveSpec);
  ScopedProcess<ZeroBufferExternalScheduler> liveSchedGuard(&liveSched);
  AWAIT_READY(liveSched.subscribed());
  Clock::settle();

  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();

  AWAIT_READY(liveSched.completedAllTasks());
  EXPECT_SOME_EQ(string("epoch-2"), launchedEpochLabel);
}


// Scenario 7 (`P3`, `P9` — Cross-framework identical task name isolation):
// Two distinct frameworks both submit a task with the identical TaskID
// (`dup-job-task-1`), each requesting 20 `api_credits` from a 100-credit pool.
TEST_F(
    ExternalResourceProviderSimTest,
    SameTaskNameAcrossDistinctFrameworksDebitsIndependently)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID execId1 = createExecutorId("exec-dup-run-1");
  const ExecutorID execId2 = createExecutorId("exec-dup-run-2");
  MockExecutor exec1(execId1);
  MockExecutor exec2(execId2);
  TestContainerizer containerizer({{execId1, &exec1}, {execId2, &exec2}});
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);
  Clock::advance(Seconds(2));
  Clock::settle();

  auto finishTask = [](ExecutorDriver* driver, const TaskInfo& task) {
    TaskStatus running;
    running.mutable_task_id()->CopyFrom(task.task_id());
    running.set_state(TASK_RUNNING);
    driver->sendStatusUpdate(running);

    TaskStatus finished;
    finished.mutable_task_id()->CopyFrom(task.task_id());
    finished.set_state(TASK_FINISHED);
    driver->sendStatusUpdate(finished);
  };

  for (MockExecutor* ex : {&exec1, &exec2}) {
    EXPECT_CALL(*ex, registered(_, _, _, _)).Times(testing::AnyNumber());
    EXPECT_CALL(*ex, launchTask(_, _))
      .WillRepeatedly(testing::Invoke(finishTask));
    EXPECT_CALL(*ex, shutdown(_)).Times(AtMost(2));
  }

  SimExternalPool creditPool(
      "dup-credit-pool",
      "api_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("win-1"));
  ScopedProcess<SimExternalPool> creditPoolGuard(&creditPool);
  creditPool.connectTo(controller.get()->pid);
  AWAIT_READY(creditPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ZeroBufferExternalScheduler::DemandSpec spec1;
  spec1.scalarRequirements = {{"cpus", 1.0}, {"api_credits", 20.0}};
  spec1.externalResourceNames = {"api_credits"};
  spec1.executorId = "exec-dup-run-1";
  spec1.targetTasks = 1;

  ZeroBufferExternalScheduler::DemandSpec spec2 = spec1;
  spec2.executorId = "exec-dup-run-2";

  ZeroBufferExternalScheduler run1("dup-job", controllerAddr, spec1);
  ScopedProcess<ZeroBufferExternalScheduler> run1Guard(&run1);
  AWAIT_READY(run1.subscribed());
  Clock::settle();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(run1.completedAllTasks());
  run1Guard.stop();
  Clock::settle();

  ZeroBufferExternalScheduler run2("dup-job", controllerAddr, spec2);
  ScopedProcess<ZeroBufferExternalScheduler> run2Guard(&run2);
  AWAIT_READY(run2.subscribed());
  Clock::settle();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(run2.completedAllTasks());
  run2Guard.stop();
  Clock::settle();

  Future<double> balance = creditPool.availableCapacity();
  AWAIT_READY(balance);
  EXPECT_DOUBLE_EQ(60.0, balance.get());
}


// ============================================================================
// Generation G02 Behavioral Scenarios (`S01` - `S06`, `rev 2`)
// ============================================================================

// G02 S01 (`D1` — Complete-alternative pruning + dynamic re-projection):
// Framework registers with disjunctive `min_allocatable_resources`:
//   alt 1: `{cpus: 1, llm_credits: 100}`
//   alt 2: `{cpus: 1, gpus: 1}`
// Node A is CPU-only (`cpus:4, gpus:0`); Node B has GPU (`cpus:4, gpus:1`).
// - Phase 1 (`llm_credits = 150`): alt 1 survives, task consumes 120 credits on
//   CPU-only Node A -> `llm_credits = 30 < 100`.
// - Phase 2 (`llm_credits = 30`): alt 1 is pruned -> projected filter narrows
//   to `[{cpus: 1, gpus: 1}]`. Zero offers arrive from CPU-only Node A; GPU
//   Node B is offered immediately and holds an active GPU task (`gpus: 1` busy).
// - Phase 3 (`llm_credits` refilled `30 -> 150` while Node B's GPU stays busy):
//   projected filter widens back to `[{cpus: 1}, {cpus: 1, gpus: 1}]` and wakes
//   `generateOffers()`, immediately offering CPU-only Node A + `llm_credits`!
TEST_F(
    ExternalResourceProviderSimTest,
    G02_S01_DynamicOfferFilterPruningAndRefillReprojection)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID execId = createExecutorId("exec-g02-s01");
  MockExecutor execA(execId);
  TestContainerizer containerizerA({{execId, &execA}});
  EXPECT_CALL(containerizerA, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags flagsA = CreateNodeFlags();
  flagsA.resources = "cpus:4;mem:4096;disk:4096";
  flagsA.attributes = "tier:cpu";
  Try<Owned<cluster::Node>> nodeA =
    StartNode(&detector, &containerizerA, flagsA);
  ASSERT_SOME(nodeA);

  MockExecutor execB(execId);
  TestContainerizer containerizerB({{execId, &execB}});
  EXPECT_CALL(containerizerB, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags flagsB = CreateNodeFlags();
  flagsB.resources = "cpus:4;mem:4096;disk:4096;gpus:1";
  flagsB.attributes = "tier:gpu";
  Try<Owned<cluster::Node>> nodeB =
    StartNode(&detector, &containerizerB, flagsB);
  ASSERT_SOME(nodeB);
  Clock::advance(Seconds(2));
  Clock::settle();

  auto keepRunning = [](ExecutorDriver* driver, const TaskInfo& task) {
    TaskStatus running;
    running.mutable_task_id()->CopyFrom(task.task_id());
    running.set_state(TASK_RUNNING);
    driver->sendStatusUpdate(running);
  };
  for (MockExecutor* ex : {&execA, &execB}) {
    EXPECT_CALL(*ex, registered(_, _, _, _)).Times(testing::AnyNumber());
    EXPECT_CALL(*ex, launchTask(_, _))
      .WillRepeatedly(testing::Invoke(keepRunning));
    EXPECT_CALL(*ex, shutdown(_)).Times(AtMost(2));
  }

  SimExternalPool creditPool(
      "llm-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      150.0,
      string("epoch-1"));
  ScopedProcess<SimExternalPool> creditGuard(&creditPool);
  creditPool.connectTo(controller.get()->pid);
  Future<mv1::ResourceProviderID> creditPidFut = creditPool.subscribed();
  AWAIT_READY(creditPidFut);
  const string creditPid = creditPidFut->value();
  Clock::settle();

  ProgrammableExternalScheduler::Config cfg;
  cfg.name = "fw-g02-s01";
  cfg.role = "team";
  cfg.executorId = "exec-g02-s01";
  cfg.enableExternal = true;
  cfg.enableGpu = true;
  cfg.externalResourceNames = {"llm_credits"};
  cfg.minAllocatableDisjuncts = {
      {{"cpus", 1.0}, {"llm_credits", 100.0}},
      {{"cpus", 1.0}, {"gpus", 1.0}}};

  const string controllerAddr = stringify(controller.get()->pid.address);
  ProgrammableExternalScheduler sched(controllerAddr, cfg);
  ScopedProcess<ProgrammableExternalScheduler> schedGuard(&sched);
  AWAIT_READY(sched.subscribed());
  Clock::settle();

  // Phase 1: Consume 120 `llm_credits` so remaining credits drop to 30 (< 100).
  Future<mv1::scheduler::Event::Offers> offers1 = sched.nextOffersEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(offers1);

  const mv1::Offer* nodeA1 = nullptr;
  const mv1::Offer* ext1 = nullptr;
  vector<mv1::OfferID> unused1;
  for (const mv1::Offer& o : offers1->offers()) {
    if (!o.has_node_id()) {
      ext1 = &o;
    } else if (extractOfferTextAttr(o, "tier") == Option<string>("cpu")) {
      nodeA1 = &o;
    } else {
      unused1.push_back(o.id());
    }
  }
  ASSERT_NE(nullptr, nodeA1);
  ASSERT_NE(nullptr, ext1);

  Future<mv1::TaskStatus> run1 = sched.nextStatus();
  AWAIT_READY(sched.sendAcceptTask(
      {nodeA1->id(), ext1->id()},
      nodeA1->node_id(),
      "s01-cpu-ext-1",
      carveTaskBundle(
          *nodeA1, {ext1}, {{"cpus", 1.0}}, {{"llm_credits", creditPid, 120.0}}),
      0.0));
  AWAIT_READY(sched.sendDecline(unused1, 0.0));
  AWAIT_READY(run1);
  EXPECT_EQ(mv1::TASK_RUNNING, run1->state());
  drainIo();

  Future<double> remAfter1 = creditPool.availableCapacity();
  AWAIT_READY(remAfter1);
  EXPECT_DOUBLE_EQ(30.0, remAfter1.get());

  // Phase 2 (`llm_credits = 30 < 100`): CPU-only Node A must NOT be offered;
  // only GPU Node B (`gpus: 1`) matches the pruned filter `[{cpus:1, gpus:1}]`.
  Future<mv1::scheduler::Event::Offers> offers2 = sched.nextOffersEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(offers2);

  size_t phase2CpuOnlyOffers = 0;
  const mv1::Offer* nodeB2 = nullptr;
  vector<mv1::OfferID> unused2;
  for (const mv1::Offer& o : offers2->offers()) {
    if (o.has_node_id()) {
      if (extractOfferTextAttr(o, "tier") == Option<string>("cpu")) {
        ++phase2CpuOnlyOffers;
      } else if (extractOfferTextAttr(o, "tier") == Option<string>("gpu")) {
        nodeB2 = &o;
      }
    } else {
      unused2.push_back(o.id());
    }
  }
  EXPECT_EQ(0u, phase2CpuOnlyOffers);
  ASSERT_NE(nullptr, nodeB2);

  // Occupy Node B's sole GPU (`gpus: 1`) and verify zero offers arrive while
  // `llm_credits == 30` and Node B's GPU is held.
  Future<mv1::TaskStatus> run2 = sched.nextStatus();
  AWAIT_READY(sched.sendAcceptTask(
      {nodeB2->id()},
      nodeB2->node_id(),
      "s01-gpu-fallback-2",
      carveTaskBundle(*nodeB2, {}, {{"cpus", 1.0}, {"gpus", 1.0}}, {}),
      0.0));
  AWAIT_READY(sched.sendDecline(unused2, 0.0));
  AWAIT_READY(run2);
  EXPECT_EQ(mv1::TASK_RUNNING, run2->state());
  drainIo();

  const size_t offersBeforeIdleTicks = sched.offerEventsCount();
  for (int i = 0; i < 3; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    drainIo();
  }
  EXPECT_EQ(offersBeforeIdleTicks, sched.offerEventsCount());

  // Phase 3: Refill `llm_credits` gross capacity from 150 -> 270 (so available
  // rises `30 -> 150 >= 100`) WITHOUT advancing the clock! Dynamic re-projection
  // widens `min_allocatable_resources` and wakes `generateOffers()` immediately!
  Future<mv1::scheduler::Event::Offers> offers3 = sched.nextOffersEvent();
  AWAIT_READY(creditPool.updateCapacity(270.0));
  AWAIT_READY(offers3);

  const mv1::Offer* nodeA3 = nullptr;
  const mv1::Offer* ext3 = nullptr;
  for (const mv1::Offer& o : offers3->offers()) {
    if (!o.has_node_id()) {
      ext3 = &o;
    } else if (extractOfferTextAttr(o, "tier") == Option<string>("cpu")) {
      nodeA3 = &o;
    }
  }
  ASSERT_NE(nullptr, nodeA3);
  ASSERT_NE(nullptr, ext3);

  Future<mv1::TaskStatus> run3 = sched.nextStatus();
  AWAIT_READY(sched.sendAcceptTask(
      {nodeA3->id(), ext3->id()},
      nodeA3->node_id(),
      "s01-cpu-refilled-3",
      carveTaskBundle(
          *nodeA3, {ext3}, {{"cpus", 1.0}}, {{"llm_credits", creditPid, 100.0}}),
      0.0));
  AWAIT_READY(run3);
  EXPECT_EQ(mv1::TASK_RUNNING, run3->state());
  drainIo();

  // Phase 4 (`G02-Bug-1` regression check): After reserving 100 more credits,
  // available `llm_credits` is `50.0 < 100.0` (narrowed projection). Framework
  // sends empty-`roles` `Call::SUPPRESS` ("suppress all roles"); refilling
  // `llm_credits` from `50 -> 130 >= 100` (`projectedChanged == true`) must NOT
  // revive the suppressed framework until `Call::REVIVE` is sent!
  AWAIT_READY(sched.sendSuppress());
  drainIo();
  const size_t offersWhileSuppressedBeforeRefill = sched.offerEventsCount();
  AWAIT_READY(creditPool.updateCapacity(350.0));
  drainIo();
  for (int i = 0; i < 3; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    drainIo();
  }
  const size_t unsolicitedSuppressedOffers =
    sched.offerEventsCount() - offersWhileSuppressedBeforeRefill;
  EXPECT_EQ(0u, unsolicitedSuppressedOffers);

  Future<mv1::scheduler::Event::Offers> offersAfterRevive =
    sched.nextOffersEvent();
  AWAIT_READY(sched.sendRevive());
  AWAIT_READY(offersAfterRevive);

  JSON::Object ev;
  ev.values["scenario_id"] = "S01";
  ev.values["phase2_cpu_only_offers"] = phase2CpuOnlyOffers;
  ev.values["phase3_refill_woke_cpu_node_without_clock_tick"] = true;
  ev.values["phase4_unsolicited_offers_while_suppressed"] =
    unsolicitedSuppressedOffers;
  maybeWriteG02Evidence("S01", ev);
}


// G02 S02 (`D2` — Multi-role DRF compute-share ordering + remaining-horizon progress):
// Pure-compute `role_compute` holds 2 active tasks (`2/8 = 25%` compute share)
// while `role_ext_a` and `role_ext_b` wait on `llm_slots` (`REUSABLE`).
// - With `llm_slots = 2` and deterministic DRF `offerOrder` callback dispatch,
//   both `0%`-share external roles receive 1 slot (`12.5%` share each, `2/2` conserved).
// - Once `llm_slots` increases to `3`, the lower/tied external role (`12.5% < 25%`
//   `role_compute`) immediately progresses (`2 + 1 = 3` slots conserved).
TEST_F(
    ExternalResourceProviderSimTest,
    G02_S02_MultiRoleDrfComputeCatchupAndRemainingHorizonProgress)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID exComp = createExecutorId("exec-role-compute");
  const ExecutorID exExtA = createExecutorId("exec-role-ext-a");
  const ExecutorID exExtB = createExecutorId("exec-role-ext-b");

  MockExecutor m1(exComp), m2(exExtA), m3(exExtB);
  TestContainerizer containerizer1(
      {{exComp, &m1}, {exExtA, &m2}, {exExtB, &m3}});
  EXPECT_CALL(containerizer1, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nf1 = CreateNodeFlags();
  nf1.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node1 = StartNode(&detector, &containerizer1, nf1);
  ASSERT_SOME(node1);

  MockExecutor m4(exComp), m5(exExtA), m6(exExtB);
  TestContainerizer containerizer2(
      {{exComp, &m4}, {exExtA, &m5}, {exExtB, &m6}});
  EXPECT_CALL(containerizer2, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nf2 = CreateNodeFlags();
  nf2.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node2 = StartNode(&detector, &containerizer2, nf2);
  ASSERT_SOME(node2);
  Clock::advance(Seconds(2));
  Clock::settle();

  auto keepRunning = [](ExecutorDriver* driver, const TaskInfo& task) {
    TaskStatus running;
    running.mutable_task_id()->CopyFrom(task.task_id());
    running.set_state(TASK_RUNNING);
    driver->sendStatusUpdate(running);
  };
  for (MockExecutor* ex : {&m1, &m2, &m3, &m4, &m5, &m6}) {
    EXPECT_CALL(*ex, registered(_, _, _, _)).Times(testing::AnyNumber());
    EXPECT_CALL(*ex, launchTask(_, _))
      .WillRepeatedly(testing::Invoke(keepRunning));
    EXPECT_CALL(*ex, shutdown(_)).Times(AtMost(2));
  }

  SimExternalPool slotPool(
      "llm-slots-pool",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      0.0,
      None());
  ScopedProcess<SimExternalPool> slotGuard(&slotPool);
  slotPool.connectTo(controller.get()->pid);
  AWAIT_READY(slotPool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  ProgrammableExternalScheduler::Config cfgComp;
  cfgComp.name = "fw-compute";
  cfgComp.role = "role_compute";
  cfgComp.executorId = "exec-role-compute";
  cfgComp.enableExternal = false;
  cfgComp.autoHandleOffers = true;
  cfgComp.maxTasks = 2;
  cfgComp.taskSliceReqs = {{"cpus", None(), 1.0}};
  cfgComp.minAllocatableDisjuncts = {{{"cpus", 1.0}}};

  ProgrammableExternalScheduler::Config cfgExtA;
  cfgExtA.name = "fw-ext-a";
  cfgExtA.role = "role_ext_a";
  cfgExtA.executorId = "exec-role-ext-a";
  cfgExtA.enableExternal = true;
  cfgExtA.externalResourceNames = {"llm_slots"};
  cfgExtA.autoHandleOffers = true;
  cfgExtA.maxTasks = 3;
  cfgExtA.taskSliceReqs = {{"cpus", None(), 1.0}, {"llm_slots", None(), 1.0}};
  cfgExtA.minAllocatableDisjuncts = {{{"cpus", 1.0}, {"llm_slots", 1.0}}};

  ProgrammableExternalScheduler::Config cfgExtB = cfgExtA;
  cfgExtB.name = "fw-ext-b";
  cfgExtB.role = "role_ext_b";
  cfgExtB.executorId = "exec-role-ext-b";

  ProgrammableExternalScheduler schedComp(controllerAddr, cfgComp);
  ProgrammableExternalScheduler schedExtA(controllerAddr, cfgExtA);
  ProgrammableExternalScheduler schedExtB(controllerAddr, cfgExtB);
  ScopedProcess<ProgrammableExternalScheduler> gComp(&schedComp);
  ScopedProcess<ProgrammableExternalScheduler> gExtA(&schedExtA);
  ScopedProcess<ProgrammableExternalScheduler> gExtB(&schedExtB);

  AWAIT_READY(schedComp.subscribed());
  AWAIT_READY(schedExtA.subscribed());
  AWAIT_READY(schedExtB.subscribed());
  Clock::settle();

  // While `llm_slots == 0`, `role_compute` launches 2 tasks (`2/8` share);
  // gated `role_ext_a` and `role_ext_b` receive 0 offers.
  for (int i = 0; i < 4; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    drainIo();
  }
  EXPECT_EQ(2u, schedComp.tasksRunningCount());
  EXPECT_EQ(0u, schedExtA.offerEventsCount());
  EXPECT_EQ(0u, schedExtB.offerEventsCount());

  // Set `llm_slots = 2`: with deterministic DRF `offerCallback` ordering,
  // both `0%`-share external roles (`role_ext_a`, `role_ext_b`) receive 1 slot
  // (`1/8 = 12.5%` share each, `2/2` slots conserved).
  AWAIT_READY(slotPool.updateCapacity(2.0));
  for (int i = 0; i < 6; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    drainIo();
  }
  const size_t extAAtTwoSlots = schedExtA.tasksRunningCount();
  const size_t extBAtTwoSlots = schedExtB.tasksRunningCount();
  const size_t totalAtTwoSlots = extAAtTwoSlots + extBAtTwoSlots;
  EXPECT_EQ(1u, extAAtTwoSlots);
  EXPECT_EQ(1u, extBAtTwoSlots);
  EXPECT_EQ(2u, totalAtTwoSlots);

  // Set `llm_slots = 3`: the lower/tied external role (`12.5% < 25%`
  // `role_compute`) progresses immediately (`2 + 1 = 3` active slots conserved).
  AWAIT_READY(slotPool.updateCapacity(3.0));
  for (int i = 0; i < 6; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    drainIo();
  }
  EXPECT_GE(schedExtA.tasksRunningCount(), 1u);
  EXPECT_GE(schedExtB.tasksRunningCount(), 1u);
  EXPECT_EQ(
      3u, schedExtA.tasksRunningCount() + schedExtB.tasksRunningCount());

  JSON::Object ev;
  ev.values["scenario_id"] = "S02";
  ev.values["ext_a_running_at_2_slots"] = extAAtTwoSlots;
  ev.values["ext_b_running_at_2_slots"] = extBAtTwoSlots;
  ev.values["ext_a_running_at_3_slots"] = schedExtA.tasksRunningCount();
  ev.values["ext_b_running_at_3_slots"] = schedExtB.tasksRunningCount();
  maybeWriteG02Evidence("S02", ev);
}


// G02 S03 (`A1` + `D3-2` — Provider-qualified selectors, non-summing, and
// duplicate/invalid `ResourceProviderInfo.name` rejection):
TEST_F(
    ExternalResourceProviderSimTest,
    G02_S03_ProviderQualifiedSelectorsNonSummingAndDuplicateNameRejection)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID exA = createExecutorId("exec-s03-a");
  const ExecutorID exB = createExecutorId("exec-s03-b");
  const ExecutorID exC = createExecutorId("exec-s03-c");
  MockExecutor mA(exA), mB(exB), mC(exC);
  TestContainerizer containerizer({{exA, &mA}, {exB, &mB}, {exC, &mC}});
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);
  Clock::advance(Seconds(2));
  Clock::settle();

  auto keepRunning = [](ExecutorDriver* driver, const TaskInfo& task) {
    TaskStatus running;
    running.mutable_task_id()->CopyFrom(task.task_id());
    running.set_state(TASK_RUNNING);
    driver->sendStatusUpdate(running);
  };
  for (MockExecutor* ex : {&mA, &mB, &mC}) {
    EXPECT_CALL(*ex, registered(_, _, _, _)).Times(testing::AnyNumber());
    EXPECT_CALL(*ex, launchTask(_, _))
      .WillRepeatedly(testing::Invoke(keepRunning));
    EXPECT_CALL(*ex, shutdown(_)).Times(AtMost(2));
  }

  // Register `provider_x` (0 credits initially) and `provider_y` (100 credits).
  SimExternalPool poolX(
      "provider_x",
      "credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      0.0,
      string("x-1"));
  SimExternalPool poolY(
      "provider_y",
      "credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("y-1"));
  ScopedProcess<SimExternalPool> guardX(&poolX);
  ScopedProcess<SimExternalPool> guardY(&poolY);
  poolX.connectTo(controller.get()->pid);
  poolY.connectTo(controller.get()->pid);
  Future<mv1::ResourceProviderID> pidXFut = poolX.subscribed();
  Future<mv1::ResourceProviderID> pidYFut = poolY.subscribed();
  AWAIT_READY(pidXFut);
  AWAIT_READY(pidYFut);
  const string pidX = pidXFut->value();
  Clock::settle();

  // 1. Verify duplicate external `ResourceProviderInfo.name` ("provider_x") and
  //    '/'-containing name ("bad/name") are rejected with HTTP 400 BadRequest!
  auto postRawRpSubscribe = [&](const string& rpName) {
    mv1::resource_provider::Call call;
    call.set_type(mv1::resource_provider::Call::SUBSCRIBE);
    auto* info = call.mutable_subscribe()->mutable_resource_provider_info();
    info->set_type("org.medios.rp.external.credits");
    info->set_name(rpName);
    info->mutable_external()->set_lifecycle(
        mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE);
    info->mutable_external()->set_requires_node_publish(false);
    return process::http::post(
        controller.get()->pid,
        "api/v1/resource_provider",
        basicAuthHeaders(),
        stringify(JSON::protobuf(call)),
        APPLICATION_JSON);
  };

  Future<process::http::Response> dupResp = postRawRpSubscribe("provider_x");
  AWAIT_EXPECT_RESPONSE_STATUS_EQ(
      process::http::BadRequest().status, dupResp);

  Future<process::http::Response> slashResp = postRawRpSubscribe("bad/name");
  AWAIT_EXPECT_RESPONSE_STATUS_EQ(
      process::http::BadRequest().status, slashResp);

  const string controllerAddr = stringify(controller.get()->pid.address);

  // 2. A1 check: Non-external Framework C declaring `min_allocatable_resources`
  //    `{"credits": 10}` (a node-local resource absent on `node`) MUST NOT have
  //    `"credits"` stripped and receives 0 offers!
  ProgrammableExternalScheduler::Config cfgC;
  cfgC.name = "fw-non-ext-c";
  cfgC.role = "role_c";
  cfgC.executorId = "exec-s03-c";
  cfgC.enableExternal = false;
  cfgC.minAllocatableDisjuncts = {{{"credits", 10.0}}};

  // 3. D3-2 check: Framework A targeting `"provider_x/credits"` (`50`) stays
  //    gated while `provider_x == 0` even though `provider_y == 100`!
  ProgrammableExternalScheduler::Config cfgA;
  cfgA.name = "fw-prov-x-a";
  cfgA.role = "role_a";
  cfgA.executorId = "exec-s03-a";
  cfgA.enableExternal = true;
  cfgA.externalResourceNames = {"provider_x/credits"};
  cfgA.minAllocatableDisjuncts = {{{"cpus", 1.0}, {"provider_x/credits", 50.0}}};

  // 4. D3-2 single-pool non-summing check: Bare-name Framework B requesting
  //    `{"cpus": 1, "credits": 50}` must NOT sum `25@provider_x + 25@provider_y`!
  ProgrammableExternalScheduler::Config cfgB;
  cfgB.name = "fw-bare-b";
  cfgB.role = "role_b";
  cfgB.executorId = "exec-s03-b";
  cfgB.enableExternal = true;
  cfgB.externalResourceNames = {"credits"};
  cfgB.minAllocatableDisjuncts = {{{"cpus", 1.0}, {"credits", 50.0}}};

  ProgrammableExternalScheduler schedC(controllerAddr, cfgC);
  ProgrammableExternalScheduler schedA(controllerAddr, cfgA);
  ScopedProcess<ProgrammableExternalScheduler> gC(&schedC);
  ScopedProcess<ProgrammableExternalScheduler> gA(&schedA);
  AWAIT_READY(schedC.subscribed());
  AWAIT_READY(schedA.subscribed());
  Clock::settle();

  for (int i = 0; i < 4; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    drainIo();
  }
  EXPECT_EQ(0u, schedC.offerEventsCount());
  EXPECT_EQ(0u, schedA.offerEventsCount());

  // Set `provider_x = 25` and `provider_y = 25` (`sum = 50`, `max_p = 25 < 50`),
  // then subscribe bare-name `schedB`: BOTH `schedA` and `schedB` stay gated!
  AWAIT_READY(poolX.updateCapacity(25.0));
  AWAIT_READY(poolY.updateCapacity(25.0));
  os::sleep(Milliseconds(50));
  Clock::settle();
  os::sleep(Milliseconds(50));
  Clock::settle();

  ProgrammableExternalScheduler schedB(controllerAddr, cfgB);
  ScopedProcess<ProgrammableExternalScheduler> gB(&schedB);
  AWAIT_READY(schedB.subscribed());
  Clock::settle();

  for (int i = 0; i < 4; ++i) {
    Clock::advance(controllerFlags.allocation_interval);
    drainIo();
  }
  EXPECT_EQ(0u, schedC.offerEventsCount());
  EXPECT_EQ(0u, schedA.offerEventsCount());
  EXPECT_EQ(0u, schedB.offerEventsCount());

  // Stop bare-name `schedB` now that `25 + 25 < 50` single-pool non-summing is
  // verified so `schedB` (`autoHandleOffers = false`) does not win and hold the
  // sole compute node once `provider_x` reaches `60 >= 50`.
  gB.stop();
  drainIo();

  // Now refill `provider_x` to `60`: `schedA` wakes up, receives `provider_x`'s
  // external offer carrying `medios.erp.provider_name = "provider_x"` (and zero
  // offer from `provider_y`), and launches cleanly!
  Future<mv1::scheduler::Event::Offers> offersA = schedA.nextOffersEvent();
  AWAIT_READY(poolX.updateCapacity(60.0));
  AWAIT_READY(offersA);

  const mv1::Offer* nodeOffA = nullptr;
  const mv1::Offer* extOffA = nullptr;
  size_t extOfferCountA = 0;
  for (const mv1::Offer& o : offersA->offers()) {
    if (o.has_node_id()) {
      nodeOffA = &o;
    } else {
      extOffA = &o;
      ++extOfferCountA;
    }
  }
  ASSERT_NE(nullptr, nodeOffA);
  ASSERT_NE(nullptr, extOffA);
  EXPECT_EQ(1u, extOfferCountA);
  EXPECT_SOME_EQ(
      string("provider_x"),
      extractOfferTextAttr(*extOffA, "medios.erp.provider_name"));

  Future<mv1::TaskStatus> runA = schedA.nextStatus();
  AWAIT_READY(schedA.sendAcceptTask(
      {nodeOffA->id(), extOffA->id()},
      nodeOffA->node_id(),
      "s03-qualified-task",
      carveTaskBundle(
          *nodeOffA, {extOffA}, {{"cpus", 1.0}}, {{"credits", pidX, 50.0}}),
      0.0));
  AWAIT_READY(runA);
  EXPECT_EQ(mv1::TASK_RUNNING, runA->state());
  EXPECT_EQ(0u, schedC.offerEventsCount());

  JSON::Object ev;
  ev.values["scenario_id"] = "S03";
  ev.values["non_external_fw_c_offers"] = schedC.offerEventsCount();
  ev.values["duplicate_provider_name_http_status"] = dupResp->code;
  ev.values["provider_x_attr"] =
    extractOfferTextAttr(*extOffA, "medios.erp.provider_name").getOrElse("");
  maybeWriteG02Evidence("S03", ev);
}


// G02 S04 (`A2` + `D4` — Length-prefixed `:` isolation, same-framework TaskID
// reuse fresh per-launch debit, RP retry idempotency, and 409 settle conflict):
TEST_F(
    ExternalResourceProviderSimTest,
    G02_S04_ColonDelimiterTaskIdReuseAndSettleConflict)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID ex1 = createExecutorId("exec-s04-1");
  const ExecutorID ex2 = createExecutorId("exec-s04-2");
  MockExecutor m1(ex1), m2(ex2);
  TestContainerizer containerizer({{ex1, &m1}, {ex2, &m2}});
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);
  Clock::advance(Seconds(2));
  Clock::settle();

  mutex claimMutex;
  vector<string> observedClaimIds;
  auto runAndFinish = [&claimMutex, &observedClaimIds](
                          ExecutorDriver* driver, const TaskInfo& task) {
    foreach (const Label& label, task.labels().labels()) {
      if (label.key() == "medios.erp.claim_id") {
        std::lock_guard<mutex> lock(claimMutex);
        observedClaimIds.push_back(label.value());
      }
    }
    TaskStatus running;
    running.mutable_task_id()->CopyFrom(task.task_id());
    running.set_state(TASK_RUNNING);
    driver->sendStatusUpdate(running);

    TaskStatus finished;
    finished.mutable_task_id()->CopyFrom(task.task_id());
    finished.set_state(TASK_FINISHED);
    driver->sendStatusUpdate(finished);
  };

  for (MockExecutor* ex : {&m1, &m2}) {
    EXPECT_CALL(*ex, registered(_, _, _, _)).Times(testing::AnyNumber());
    EXPECT_CALL(*ex, launchTask(_, _))
      .WillRepeatedly(testing::Invoke(runAndFinish));
    EXPECT_CALL(*ex, shutdown(_)).Times(AtMost(2));
  }

  SimExternalPool pool(
      "api-credit-pool",
      "api_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("win-1"));
  ScopedProcess<SimExternalPool> poolGuard(&pool);
  pool.connectTo(controller.get()->pid);
  AWAIT_READY(pool.subscribed());
  Clock::settle();

  const string controllerAddr = stringify(controller.get()->pid.address);

  // 1. A2 delimiter test: FrameworkID "team:a" + TaskID "x" vs FrameworkID
  //    "team" + TaskID "a:x" (`100 -> 60`).
  ProgrammableExternalScheduler::Config cfgColon1;
  cfgColon1.name = "fw-colon-1";
  cfgColon1.explicitFrameworkId = "team:a";
  cfgColon1.executorId = "exec-s04-1";
  cfgColon1.externalResourceNames = {"api_credits"};
  cfgColon1.minAllocatableDisjuncts = {{{"cpus", 1.0}, {"api_credits", 20.0}}};
  cfgColon1.autoHandleOffers = true;
  cfgColon1.maxTasks = 1;
  cfgColon1.fixedTaskId = "x";
  cfgColon1.taskSliceReqs = {{"cpus", None(), 1.0}, {"api_credits", None(), 20.0}};

  ProgrammableExternalScheduler schedColon1(controllerAddr, cfgColon1);
  ScopedProcess<ProgrammableExternalScheduler> gColon1(&schedColon1);
  AWAIT_READY(schedColon1.subscribed());
  Future<mv1::TaskStatus> c1Run = schedColon1.nextStatus();
  Future<mv1::TaskStatus> c1Fin = schedColon1.nextStatus();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(c1Run);
  AWAIT_READY(c1Fin);
  EXPECT_EQ(mv1::TASK_FINISHED, c1Fin->state());
  gColon1.stop();
  drainIo();

  ProgrammableExternalScheduler::Config cfgColon2 = cfgColon1;
  cfgColon2.name = "fw-colon-2";
  cfgColon2.explicitFrameworkId = "team";
  cfgColon2.executorId = "exec-s04-2";
  cfgColon2.fixedTaskId = "a:x";

  ProgrammableExternalScheduler schedColon2(controllerAddr, cfgColon2);
  ScopedProcess<ProgrammableExternalScheduler> gColon2(&schedColon2);
  AWAIT_READY(schedColon2.subscribed());
  Future<mv1::TaskStatus> c2Run = schedColon2.nextStatus();
  Future<mv1::TaskStatus> c2Fin = schedColon2.nextStatus();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(c2Run);
  AWAIT_READY(c2Fin);
  EXPECT_EQ(mv1::TASK_FINISHED, c2Fin->state());
  drainIo();

  Future<double> afterColon = pool.availableCapacity();
  AWAIT_READY(afterColon);
  EXPECT_DOUBLE_EQ(60.0, afterColon.get());

  // 2. D4 same-framework TaskID reuse: `schedColon2` (still subscribed as
  //    `FrameworkID = "team"`) launches a SECOND task reusing `TaskID = "a:x"`!
  //    Fresh per-launch `claim_id` debits another 20 (`60 -> 40`)!
  Future<mv1::TaskStatus> reuseRun = schedColon2.nextStatus();
  Future<mv1::TaskStatus> reuseFin = schedColon2.nextStatus();
  AWAIT_READY(schedColon2.setMaxTasks(2));
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(reuseRun);
  AWAIT_READY(reuseFin);
  EXPECT_EQ(mv1::TASK_FINISHED, reuseFin->state());
  drainIo();

  Future<double> afterReuse = pool.availableCapacity();
  AWAIT_READY(afterReuse);
  EXPECT_DOUBLE_EQ(40.0, afterReuse.get());

  // 3. Verify RP retry idempotency on the most recent `APPLY_OPERATION` (`0`
  //    extra debit -> balance stays `40`).
  Future<vector<mv1::resource_provider::Event::ApplyOperation>> hist =
    pool.applyHistory();
  AWAIT_READY(hist);
  ASSERT_EQ(3u, hist->size());
  Future<mv1::OperationState> replayRes = pool.replayApplyEvent(hist.get()[2]);
  AWAIT_READY(replayRes);
  EXPECT_EQ(mv1::OPERATION_FINISHED, replayRes.get());

  Future<double> afterReplay = pool.availableCapacity();
  AWAIT_READY(afterReplay);
  EXPECT_DOUBLE_EQ(40.0, afterReplay.get());

  // 4. Verify settlement idempotency + conflict (`D4`):
  //    - Settle claim #3 with `spent = 12` -> `OK_NEW`, balance `40 -> 48`.
  //    - Repeat `spent = 12` -> `OK_IDEMPOTENT`, balance `48`.
  //    - Mismatched `spent = 5` -> `CONFLICT` (`409`), balance stays `48`!
  string thirdClaimId;
  {
    std::lock_guard<mutex> lock(claimMutex);
    ASSERT_EQ(3u, observedClaimIds.size());
    EXPECT_NE(observedClaimIds[0], observedClaimIds[1]);
    EXPECT_NE(observedClaimIds[1], observedClaimIds[2]);

    // The claim begins with the launching framework's length-prefixed ID,
    // then the task's.
    EXPECT_TRUE(strings::startsWith(observedClaimIds[0], "6:team:a:1:x:"))
      << observedClaimIds[0];
    EXPECT_TRUE(strings::startsWith(observedClaimIds[1], "4:team:3:a:x:"))
      << observedClaimIds[1];
    EXPECT_TRUE(strings::startsWith(observedClaimIds[2], "4:team:3:a:x:"))
      << observedClaimIds[2];
    thirdClaimId = observedClaimIds[2];
  }

  Future<ExternalConsumableLedger::SettleOutcome> s1 =
    pool.settleClaimWithStatus(thirdClaimId, 12.0);
  AWAIT_READY(s1);
  EXPECT_EQ(ExternalConsumableLedger::SettleStatus::OK_NEW, s1->status);

  Future<ExternalConsumableLedger::SettleOutcome> s2 =
    pool.settleClaimWithStatus(thirdClaimId, 12.0);
  AWAIT_READY(s2);
  EXPECT_EQ(ExternalConsumableLedger::SettleStatus::OK_IDEMPOTENT, s2->status);

  Future<ExternalConsumableLedger::SettleOutcome> s3 =
    pool.settleClaimWithStatus(thirdClaimId, 5.0);
  AWAIT_READY(s3);
  EXPECT_EQ(ExternalConsumableLedger::SettleStatus::CONFLICT, s3->status);

  Future<double> finalAvail = pool.availableCapacity();
  AWAIT_READY(finalAvail);
  EXPECT_DOUBLE_EQ(48.0, finalAvail.get());

  JSON::Object ev;
  ev.values["scenario_id"] = "S04";
  ev.values["balance_after_colon_pair"] = afterColon.get();
  ev.values["balance_after_same_fw_taskid_reuse"] = afterReuse.get();
  ev.values["balance_after_settle_and_conflict"] = finalAvail.get();
  maybeWriteG02Evidence("S04", ev);
}


// G02 S05 (`D5-1` — Pre-dispatch crash retention, Controller `/state`
// `unverified_external_claims` diagnostic exposure, and `spent: 0` recovery):
TEST_F(
    ExternalResourceProviderSimTest,
    G02_S05_CrashWindowRetentionUnverifiedStateExposureAndZeroSpendReconcile)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller1 =
    StartController(controllerFlags);
  ASSERT_SOME(controller1);

  StandaloneControllerDetector detector1(controller1.get()->pid);

  const ExecutorID exId = createExecutorId("exec-s05");
  MockExecutor exec(exId);
  TestContainerizer containerizer({{exId, &exec}});
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  EXPECT_CALL(exec, launchTask(_, _)).Times(0);

  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector1, &containerizer, nodeFlags);
  ASSERT_SOME(node);

  // Epochless consumable pool (`None()` epoch) where retention would be
  // permanent without operator `/state` visibility + `spent: 0` settlement.
  SimExternalPool pool(
      "epochless-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      1000.0,
      None());
  ScopedProcess<SimExternalPool> poolGuard(&pool);
  AWAIT_READY(pool.setHoldApply(true));
  AWAIT_READY(pool.setIgnoreAcks(true));
  pool.connectTo(controller1.get()->pid);
  Future<mv1::ResourceProviderID> pidFut = pool.subscribed();
  AWAIT_READY(pidFut);
  const string poolPid = pidFut->value();
  Clock::settle();

  ProgrammableExternalScheduler::Config cfg;
  cfg.name = "fw-s05";
  cfg.executorId = "exec-s05";
  cfg.externalResourceNames = {"llm_credits"};
  cfg.minAllocatableDisjuncts = {{{"cpus", 1.0}, {"llm_credits", 100.0}}};

  const string controllerAddr1 = stringify(controller1.get()->pid.address);
  ProgrammableExternalScheduler sched(controllerAddr1, cfg);
  ScopedProcess<ProgrammableExternalScheduler> schedGuard(&sched);
  Future<mv1::FrameworkID> fwIdFut = sched.subscribed();
  AWAIT_READY(fwIdFut);
  Clock::settle();

  Future<mv1::scheduler::Event::Offers> offers = sched.nextOffersEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(offers);

  const mv1::Offer* nodeOff = nullptr;
  const mv1::Offer* extOff = nullptr;
  for (const mv1::Offer& o : offers->offers()) {
    if (o.has_node_id()) {
      nodeOff = &o;
    } else {
      extOff = &o;
    }
  }
  ASSERT_NE(nullptr, nodeOff);
  ASSERT_NE(nullptr, extOff);

  Future<mv1::resource_provider::Event::ApplyOperation> heldApply =
    pool.waitForHeldApply();
  AWAIT_READY(sched.sendAcceptTask(
      {nodeOff->id(), extOff->id()},
      nodeOff->node_id(),
      "s05-crash-task",
      carveTaskBundle(
          *nodeOff, {extOff}, {{"cpus", 1.0}}, {{"llm_credits", poolPid, 100.0}}),
      0.0));
  AWAIT_READY(heldApply);

  const string mintedClaimId =
    heldApply->info().reserve_consumable().claim_id();
  ASSERT_FALSE(mintedClaimId.empty());

  // Commit the 100-credit claim at the provider (`1000 -> 900`), then crash
  // Controller 1 BEFORE `RunTaskMessage` reaches the node (`ignoreAcks == true`
  // keeps the finished operation in `unackedOps_` across failover).
  schedGuard.stop();
  controller1->reset();
  Future<mv1::OperationState> committed = pool.processNextHeldApply();
  AWAIT_READY(committed);
  EXPECT_EQ(mv1::OPERATION_FINISHED, committed.get());

  // Start Controller 2, re-enable ACK processing on `pool`, and reconnect.
  AWAIT_READY(pool.setHoldApply(false));
  AWAIT_READY(pool.setIgnoreAcks(false));
  Try<Owned<cluster::Controller>> controller2 =
    StartController(controllerFlags);
  ASSERT_SOME(controller2);

  pool.connectTo(controller2.get()->pid);
  AWAIT_READY(pool.subscribed());
  drainIo();

  // P6: Controller 2 retains the 100-credit reservation (`900` available, `0`
  // auto-releases) AND acknowledges the replayed operation (`unackedOpCount=0`).
  Future<double> retainedAvail = pool.availableCapacity();
  Future<size_t> releases = pool.releaseCount();
  Future<size_t> unacked = pool.unackedOpCount();
  AWAIT_READY(retainedAvail);
  AWAIT_READY(releases);
  AWAIT_READY(unacked);
  EXPECT_DOUBLE_EQ(900.0, retainedAvail.get());
  EXPECT_EQ(0u, releases.get());
  EXPECT_EQ(0u, unacked.get());

  // D5-1: Verify Controller 2 exposes the retained claim in `GET /state` under
  // `unverified_external_claims`!
  Future<process::http::Response> stateResp = process::http::get(
      controller2.get()->pid, "state", None(), basicAuthHeaders());
  AWAIT_EXPECT_RESPONSE_STATUS_EQ(process::http::OK().status, stateResp);

  Try<JSON::Object> stateJson = JSON::parse<JSON::Object>(stateResp->body);
  ASSERT_SOME(stateJson);
  Result<JSON::Array> unverifiedArr =
    stateJson->at<JSON::Array>("unverified_external_claims");
  ASSERT_SOME(unverifiedArr);
  ASSERT_EQ(1u, unverifiedArr->values.size());

  const JSON::Object& rec = unverifiedArr->values[0].as<JSON::Object>();
  EXPECT_SOME_EQ(
      JSON::String("epochless-credit-pool"),
      rec.at<JSON::String>("pool_name"));
  EXPECT_SOME_EQ(JSON::String(poolPid), rec.at<JSON::String>("provider_id"));
  EXPECT_SOME_EQ(
      JSON::String(mintedClaimId), rec.at<JSON::String>("claim_id"));
  EXPECT_SOME_EQ(
      JSON::String(fwIdFut->value()), rec.at<JSON::String>("framework_id"));

  // Operator upstream verification confirms zero spend and reconciles via
  // `spent = 0.0` settlement -> all `1,000` credits recovered!
  Future<ExternalConsumableLedger::SettleOutcome> reconciled =
    pool.settleClaimWithStatus(mintedClaimId, 0.0);
  AWAIT_READY(reconciled);
  EXPECT_EQ(ExternalConsumableLedger::SettleStatus::OK_NEW, reconciled->status);

  Future<double> recoveredAvail = pool.availableCapacity();
  AWAIT_READY(recoveredAvail);
  EXPECT_DOUBLE_EQ(1000.0, recoveredAvail.get());

  JSON::Object ev;
  ev.values["scenario_id"] = "S05";
  ev.values["unverified_claims_exposed_count"] = unverifiedArr->values.size();
  ev.values["retained_balance_before_reconcile"] = retainedAvail.get();
  ev.values["balance_after_zero_spend_settle"] = recoveredAvail.get();
  maybeWriteG02Evidence("S05", ev);
}


// A provider can list a finished claim in `UPDATE_STATE` again before it
// processes the controller's acknowledgement. The controller that issued the
// claim acknowledges it again and does not record it under
// `unverified_external_claims`, which holds only prior leaders' claims (`P6`).
TEST_F(
    ExternalResourceProviderSimTest,
    OwnClaimReportedAgainBeforeAckIsNotUnverified)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID exId = createExecutorId("exec-own-claim");
  MockExecutor exec(exId);
  TestContainerizer containerizer({{exId, &exec}});
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));
  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);
  Clock::advance(Seconds(2));
  Clock::settle();

  EXPECT_CALL(exec, registered(_, _, _, _)).Times(testing::AnyNumber());
  EXPECT_CALL(exec, launchTask(_, _))
    .WillOnce(testing::Invoke([](ExecutorDriver* driver, const TaskInfo& task) {
      TaskStatus running;
      running.mutable_task_id()->CopyFrom(task.task_id());
      running.set_state(TASK_RUNNING);
      driver->sendStatusUpdate(running);

      TaskStatus finished;
      finished.mutable_task_id()->CopyFrom(task.task_id());
      finished.set_state(TASK_FINISHED);
      driver->sendStatusUpdate(finished);
    }));
  EXPECT_CALL(exec, shutdown(_)).Times(AtMost(1));

  // The pool drops acknowledgements, so every later `UPDATE_STATE` still
  // lists the finished claim.
  SimExternalPool pool(
      "own-claim-pool",
      "api_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("win-1"));
  ScopedProcess<SimExternalPool> poolGuard(&pool);
  AWAIT_READY(pool.setIgnoreAcks(true));
  pool.connectTo(controller.get()->pid);
  AWAIT_READY(pool.subscribed());
  Clock::settle();

  ProgrammableExternalScheduler::Config cfg;
  cfg.name = "fw-own-claim";
  cfg.executorId = "exec-own-claim";
  cfg.externalResourceNames = {"api_credits"};
  cfg.minAllocatableDisjuncts = {{{"cpus", 1.0}, {"api_credits", 20.0}}};
  cfg.autoHandleOffers = true;
  cfg.maxTasks = 1;
  cfg.taskSliceReqs = {{"cpus", None(), 1.0}, {"api_credits", None(), 20.0}};

  ProgrammableExternalScheduler sched(
      stringify(controller.get()->pid.address), cfg);
  ScopedProcess<ProgrammableExternalScheduler> schedGuard(&sched);
  AWAIT_READY(sched.subscribed());
  Future<mv1::TaskStatus> run = sched.nextStatus();
  Future<mv1::TaskStatus> fin = sched.nextStatus();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(run);
  AWAIT_READY(fin);
  EXPECT_EQ(mv1::TASK_FINISHED, fin->state());
  drainIo();

  // Force a report that lists the claim after the controller acknowledged it.
  AWAIT_READY(pool.updateCapacity(100.0));
  drainIo();

  Future<size_t> stillUnacked = pool.unackedOpCount();
  AWAIT_READY(stillUnacked);
  EXPECT_EQ(1u, stillUnacked.get());

  Future<process::http::Response> stateResp = process::http::get(
      controller.get()->pid, "state", None(), basicAuthHeaders());
  AWAIT_EXPECT_RESPONSE_STATUS_EQ(process::http::OK().status, stateResp);
  Try<JSON::Object> stateJson = JSON::parse<JSON::Object>(stateResp->body);
  ASSERT_SOME(stateJson);
  Result<JSON::Array> unverifiedArr =
    stateJson->at<JSON::Array>("unverified_external_claims");
  ASSERT_SOME(unverifiedArr);
  EXPECT_TRUE(unverifiedArr->values.empty()) << stringify(unverifiedArr.get());

  // Once the pool processes acknowledgements, the next report is acknowledged
  // again and the claim leaves the pool's unacknowledged set.
  AWAIT_READY(pool.setIgnoreAcks(false));
  AWAIT_READY(pool.updateCapacity(100.0));
  drainIo();

  Future<size_t> unacked = pool.unackedOpCount();
  AWAIT_READY(unacked);
  EXPECT_EQ(0u, unacked.get());

  Future<double> avail = pool.availableCapacity();
  AWAIT_READY(avail);
  EXPECT_DOUBLE_EQ(80.0, avail.get());
}


// G02 S06 (`A3` + `A4` + `D6` — Epoch rollover Order 1 ungating, Order 2a
// single-pool held claim, and $K = 2$ multi-pool mid-flight rollover
// compensation):
TEST_F(
    ExternalResourceProviderSimTest,
    G02_S06_EpochRolloverOrderingsUngatingAndMultiPoolMidFlightCompensation)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID exId = createExecutorId("exec-s06");
  MockExecutor exec(exId);
  TestContainerizer containerizer({{exId, &exec}});
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));

  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:1;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);
  Clock::advance(Seconds(2));
  Clock::settle();

  size_t dispatchedCount = 0;
  EXPECT_CALL(exec, registered(_, _, _, _)).Times(testing::AnyNumber());
  EXPECT_CALL(exec, launchTask(_, _))
    .WillRepeatedly(testing::Invoke(
        [&dispatchedCount](ExecutorDriver* driver, const TaskInfo& task) {
          ++dispatchedCount;
          TaskStatus running;
          running.mutable_task_id()->CopyFrom(task.task_id());
          running.set_state(TASK_RUNNING);
          driver->sendStatusUpdate(running);
        }));
  EXPECT_CALL(exec, shutdown(_)).Times(AtMost(2));

  SimExternalPool poolA(
      "alpha-budget",
      "alpha_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("a-win-1"));
  SimExternalPool poolB(
      "beta-budget",
      "beta_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("b-win-1"));
  ScopedProcess<SimExternalPool> guardA(&poolA);
  ScopedProcess<SimExternalPool> guardB(&poolB);
  poolA.connectTo(controller.get()->pid);
  poolB.connectTo(controller.get()->pid);
  Future<mv1::ResourceProviderID> pidAFut = poolA.subscribed();
  Future<mv1::ResourceProviderID> pidBFut = poolB.subscribed();
  AWAIT_READY(pidAFut);
  AWAIT_READY(pidBFut);
  const string pidA = pidAFut->value();
  const string pidB = pidBFut->value();
  Clock::settle();

  ProgrammableExternalScheduler::Config cfg;
  cfg.name = "fw-s06";
  cfg.executorId = "exec-s06";
  cfg.externalResourceNames = {"alpha_credits", "beta_credits"};
  cfg.minAllocatableDisjuncts = {
      {{"cpus", 1.0}, {"alpha_credits", 40.0}, {"beta_credits", 30.0}}};

  const string controllerAddr = stringify(controller.get()->pid.address);
  ProgrammableExternalScheduler sched(controllerAddr, cfg);
  ScopedProcess<ProgrammableExternalScheduler> schedGuard(&sched);
  AWAIT_READY(sched.subscribed());
  Clock::settle();

  // --- Sub-scenario 1 (Order 1 + `A3` ungating):
  // Receive `[node, a-win-1, b-win-1]`, roll over `poolA` to `a-win-2` (which
  // rescinds `a-win-1` and leaves `b-win-1` held -> role becomes gated because
  // `b-win-1` holds all 100 `beta_credits`!). Then submit stale `ACCEPT` with
  // `[node, a-win-1, b-win-1]`: Controller rejects (`TASK_DROPPED` /
  // `REASON_INVALID_OFFERS`), discards `[node, b-win-1]`, AND `A3` calls
  // `syncAllFrameworksRoleGating(true)` so a fresh `[node, a-win-2, b-win-1]`
  // co-offer is immediately emitted WITHOUT advancing the clock!
  Future<mv1::scheduler::Event::Offers> offers1 = sched.nextOffersEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(offers1);

  const mv1::Offer* n1 = nullptr;
  const mv1::Offer* a1 = nullptr;
  const mv1::Offer* b1 = nullptr;
  for (const mv1::Offer& o : offers1->offers()) {
    if (o.has_node_id()) {
      n1 = &o;
    } else if (
        extractOfferTextAttr(o, "medios.erp.provider_name") ==
        Option<string>("alpha-budget")) {
      a1 = &o;
    } else {
      b1 = &o;
    }
  }
  ASSERT_NE(nullptr, n1);
  ASSERT_NE(nullptr, a1);
  ASSERT_NE(nullptr, b1);

  Future<mv1::OfferID> rescindA1 = sched.nextRescind();
  AWAIT_READY(poolA.rolloverEpoch("a-win-2", 100.0));
  AWAIT_READY(rescindA1);
  EXPECT_EQ(a1->id(), rescindA1.get());
  drainIo();

  Future<mv1::TaskStatus> drop1 = sched.nextStatus();
  Future<mv1::scheduler::Event::Offers> freshOffersAfterOrder1 =
    sched.nextOffersEvent();

  AWAIT_READY(sched.sendAcceptTask(
      {n1->id(), a1->id(), b1->id()},
      n1->node_id(),
      "s06-order1-stale-task",
      carveTaskBundle(
          *n1,
          {a1, b1},
          {{"cpus", 1.0}},
          {{"alpha_credits", pidA, 40.0}, {"beta_credits", pidB, 30.0}}),
      0.0));

  AWAIT_READY(drop1);
  EXPECT_EQ(mv1::TASK_DROPPED, drop1->state());
  EXPECT_EQ(mv1::TaskStatus::REASON_INVALID_OFFERS, drop1->reason());
  EXPECT_EQ(0u, dispatchedCount);

  // `freshOffersAfterOrder1` arrives without needing `Clock::advance` (`A3`)!
  AWAIT_READY(freshOffersAfterOrder1);

  // --- Sub-scenario 2 ($K = 2$ mid-flight rollover + `A4` compensation):
  // Hold `APPLY_OPERATION` at `poolA`, accept `freshOffersAfterOrder1`
  // (`[n2, a-win-2, b-win-1]`), then roll over `poolB` (`b-win-1 -> b-win-2`)
  // while `poolA`'s claim is in flight!
  const mv1::Offer* n2 = nullptr;
  const mv1::Offer* a2 = nullptr;
  const mv1::Offer* b2 = nullptr;
  for (const mv1::Offer& o : freshOffersAfterOrder1->offers()) {
    if (o.has_node_id()) {
      n2 = &o;
    } else if (
        extractOfferTextAttr(o, "medios.erp.provider_name") ==
        Option<string>("alpha-budget")) {
      a2 = &o;
    } else {
      b2 = &o;
    }
  }
  ASSERT_NE(nullptr, n2);
  ASSERT_NE(nullptr, a2);
  ASSERT_NE(nullptr, b2);

  AWAIT_READY(poolA.setHoldApply(true));
  Future<mv1::resource_provider::Event::ApplyOperation> heldAlpha =
    poolA.waitForHeldApply();

  Future<mv1::TaskStatus> drop2 = sched.nextStatus();
  AWAIT_READY(sched.sendAcceptTask(
      {n2->id(), a2->id(), b2->id()},
      n2->node_id(),
      "s06-multipool-midflight-task",
      carveTaskBundle(
          *n2,
          {a2, b2},
          {{"cpus", 1.0}},
          {{"alpha_credits", pidA, 40.0}, {"beta_credits", pidB, 30.0}}),
      0.0));

  AWAIT_READY(heldAlpha);
  EXPECT_EQ(
      "a-win-2",
      heldAlpha->info().reserve_consumable().accounting_epoch());

  // Roll over `poolB` to `b-win-2` while `poolA`'s claim is still held!
  AWAIT_READY(poolB.rolloverEpoch("b-win-2", 100.0));
  drainIo();

  // Release `poolA`'s held `RESERVE_CONSUMABLE` (`OPERATION_FINISHED`):
  // Controller advances to `poolB`, sends `targetEpoch = "b-win-1"` (`A4`),
  // `poolB` drops it (`OPERATION_DROPPED`), Controller sends
  // `RELEASE_CONSUMABLE` to `poolA`, and emits `TASK_DROPPED` (`0` dispatch)!
  AWAIT_READY(poolA.setHoldApply(false));
  Future<mv1::OperationState> alphaState = poolA.processNextHeldApply();
  AWAIT_READY(alphaState);
  EXPECT_EQ(mv1::OPERATION_FINISHED, alphaState.get());

  AWAIT_READY(drop2);
  EXPECT_EQ(mv1::TASK_DROPPED, drop2->state());
  EXPECT_EQ(mv1::TaskStatus::REASON_RESOURCES_UNKNOWN, drop2->reason());
  EXPECT_EQ(0u, dispatchedCount);
  drainIo();

  Future<size_t> alphaReleases = poolA.releaseCount();
  Future<double> alphaAvail = poolA.availableCapacity();
  Future<double> betaAvail = poolB.availableCapacity();
  Future<vector<mv1::resource_provider::Event::ApplyOperation>> betaHist =
    poolB.applyHistory();
  AWAIT_READY(alphaReleases);
  AWAIT_READY(alphaAvail);
  AWAIT_READY(betaAvail);
  AWAIT_READY(betaHist);

  EXPECT_EQ(1u, alphaReleases.get());
  EXPECT_DOUBLE_EQ(100.0, alphaAvail.get());
  EXPECT_DOUBLE_EQ(100.0, betaAvail.get());
  ASSERT_EQ(1u, betaHist->size());
  EXPECT_EQ(
      "b-win-1",
      betaHist.get()[0].info().reserve_consumable().accounting_epoch());

  // Finally verify a clean post-rollover task under `(a-win-2, b-win-2)` runs!
  Future<mv1::scheduler::Event::Offers> offers3 = sched.nextOffersEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(offers3);

  const mv1::Offer* n3 = nullptr;
  const mv1::Offer* a3 = nullptr;
  const mv1::Offer* b3 = nullptr;
  for (const mv1::Offer& o : offers3->offers()) {
    if (o.has_node_id()) {
      n3 = &o;
    } else if (
        extractOfferTextAttr(o, "medios.erp.provider_name") ==
        Option<string>("alpha-budget")) {
      a3 = &o;
    } else {
      b3 = &o;
    }
  }
  ASSERT_NE(nullptr, n3);
  ASSERT_NE(nullptr, a3);
  ASSERT_NE(nullptr, b3);

  Future<mv1::TaskStatus> run3 = sched.nextStatus();
  AWAIT_READY(sched.sendAcceptTask(
      {n3->id(), a3->id(), b3->id()},
      n3->node_id(),
      "s06-post-rollover-ok",
      carveTaskBundle(
          *n3,
          {a3, b3},
          {{"cpus", 1.0}},
          {{"alpha_credits", pidA, 40.0}, {"beta_credits", pidB, 30.0}}),
      0.0));
  AWAIT_READY(run3);
  EXPECT_EQ(mv1::TASK_RUNNING, run3->state());
  EXPECT_EQ(1u, dispatchedCount);

  JSON::Object ev;
  ev.values["scenario_id"] = "S06";
  ev.values["order1_auto_ungated_without_clock_tick"] = true;
  ev.values["multipool_beta_sent_epoch"] =
    betaHist.get()[0].info().reserve_consumable().accounting_epoch();
  ev.values["multipool_alpha_releases"] = alphaReleases.get();
  ev.values["multipool_beta_win2_balance"] = betaAvail.get();
  maybeWriteG02Evidence("S06", ev);
}


// PR #60 C2 (BDD: reconciled OPERATION_UNKNOWN fails closed with P4
// compensation rather than stranding PendingLaunch compute/reusable slices).
TEST_F(
    ExternalResourceProviderSimTest,
    PR60_C2_ReconciledOperationUnknownCompensatesAndDropsTask)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID exId = createExecutorId("exec-c2");
  MockExecutor exec(exId);
  TestContainerizer containerizer({{exId, &exec}});
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));

  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:1;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);
  Clock::advance(Seconds(2));
  Clock::settle();

  size_t dispatchedCount = 0;
  EXPECT_CALL(exec, registered(_, _, _, _)).Times(testing::AnyNumber());
  EXPECT_CALL(exec, launchTask(_, _))
    .WillRepeatedly(testing::Invoke(
        [&dispatchedCount](ExecutorDriver*, const TaskInfo&) {
          ++dispatchedCount;
        }));
  EXPECT_CALL(exec, shutdown(_)).Times(AtMost(2));

  SimExternalPool poolSlots(
      "c2-slot-pool",
      "llm_slots",
      mv1::ResourceProviderInfo::ExternalInfo::REUSABLE,
      1.0,
      None());
  SimExternalPool poolCredits(
      "c2-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      100.0,
      string("c2-epoch-1"));
  ScopedProcess<SimExternalPool> guardSlots(&poolSlots);
  ScopedProcess<SimExternalPool> guardCredits(&poolCredits);
  poolSlots.connectTo(controller.get()->pid);
  poolCredits.connectTo(controller.get()->pid);
  Future<mv1::ResourceProviderID> pidSlotsFut = poolSlots.subscribed();
  Future<mv1::ResourceProviderID> pidCreditsFut = poolCredits.subscribed();
  AWAIT_READY(pidSlotsFut);
  AWAIT_READY(pidCreditsFut);
  const string pidSlots = pidSlotsFut->value();
  const string pidCredits = pidCreditsFut->value();
  Clock::settle();

  ProgrammableExternalScheduler::Config cfg;
  cfg.name = "fw-c2";
  cfg.executorId = "exec-c2";
  cfg.externalResourceNames = {"llm_slots", "llm_credits"};
  cfg.minAllocatableDisjuncts = {
      {{"cpus", 1.0}, {"llm_slots", 1.0}, {"llm_credits", 50.0}}};

  const string controllerAddr = stringify(controller.get()->pid.address);
  ProgrammableExternalScheduler sched(controllerAddr, cfg);
  ScopedProcess<ProgrammableExternalScheduler> schedGuard(&sched);
  AWAIT_READY(sched.subscribed());
  Clock::settle();

  Future<mv1::scheduler::Event::Offers> offers1 = sched.nextOffersEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(offers1);

  const mv1::Offer* n1 = nullptr;
  const mv1::Offer* s1 = nullptr;
  const mv1::Offer* c1 = nullptr;
  for (const mv1::Offer& o : offers1->offers()) {
    if (o.has_node_id()) {
      n1 = &o;
    } else if (
        extractOfferTextAttr(o, "medios.erp.provider_name") ==
        Option<string>("c2-slot-pool")) {
      s1 = &o;
    } else {
      c1 = &o;
    }
  }
  ASSERT_NE(nullptr, n1);
  ASSERT_NE(nullptr, s1);
  ASSERT_NE(nullptr, c1);

  // Hold APPLY_OPERATION so the credit provider never commits it (simulating
  // an APPLY_OPERATION lost before commit across a provider restart).
  AWAIT_READY(poolCredits.setHoldApply(true));
  Future<mv1::resource_provider::Event::ApplyOperation> heldApply =
    poolCredits.waitForHeldApply();

  Future<mv1::TaskStatus> dropped = sched.nextStatus();
  Future<mv1::scheduler::Event::Offers> recoveredOffers =
    sched.nextOffersEvent();

  AWAIT_READY(sched.sendAcceptTask(
      {n1->id(), s1->id(), c1->id()},
      n1->node_id(),
      "c2-unknown-task",
      carveTaskBundle(
          *n1,
          {s1, c1},
          {{"cpus", 1.0}},
          {{"llm_slots", pidSlots, 1.0}, {"llm_credits", pidCredits, 50.0}}),
      0.0));

  AWAIT_READY(heldApply);

  // Provider reconciles the lost operation as OPERATION_UNKNOWN.
  AWAIT_READY(
      poolCredits.sendUnknownOperationStatus(heldApply->operation_uuid()));

  // Controller must fail closed: emit TASK_DROPPED, never dispatch the task,
  // and recover both node CPUs and reusable llm_slots for a fresh offer batch.
  AWAIT_READY(dropped);
  EXPECT_EQ(mv1::TASK_DROPPED, dropped->state());
  EXPECT_EQ(mv1::TaskStatus::REASON_RESOURCES_UNKNOWN, dropped->reason());
  EXPECT_EQ(0u, dispatchedCount);

  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(recoveredOffers);
  EXPECT_GE(recoveredOffers->offers_size(), 3);
}


// PR #60 C3 (BDD: deferred custom executor registration across pending
// consumable claims preserves launch ordering and recovers executor resources
// when all pending launches for an unlaunched executor abort).
TEST_F(
    ExternalResourceProviderSimTest,
    PR60_C3_DeferredCustomExecutorOrderingAcrossPendingConsumableLaunch)
{
  Clock::pause();

  controller::Flags controllerFlags = CreateControllerFlags();
  controllerFlags.allocation_interval = Milliseconds(50);

  Try<Owned<cluster::Controller>> controller =
    StartController(controllerFlags);
  ASSERT_SOME(controller);

  StandaloneControllerDetector detector(controller.get()->pid);

  const ExecutorID exShared = createExecutorId("exec-c3-shared");
  const ExecutorID exAbort = createExecutorId("exec-c3-abort");
  MockExecutor mockShared(exShared);
  MockExecutor mockAbort(exAbort);
  TestContainerizer containerizer({{exShared, &mockShared}, {exAbort, &mockAbort}});
  EXPECT_CALL(containerizer, update(_, _, _))
    .WillRepeatedly(Return(Nothing()));

  node::Flags nodeFlags = CreateNodeFlags();
  nodeFlags.resources = "cpus:4;mem:4096;disk:4096";
  Try<Owned<cluster::Node>> node =
    StartNode(&detector, &containerizer, nodeFlags);
  ASSERT_SOME(node);
  Clock::advance(Seconds(2));
  Clock::settle();

  vector<string> launchedOrder;
  EXPECT_CALL(mockShared, registered(_, _, _, _)).Times(testing::AnyNumber());
  EXPECT_CALL(mockShared, launchTask(_, _))
    .WillRepeatedly(testing::Invoke(
        [&launchedOrder](ExecutorDriver* driver, const TaskInfo& task) {
          launchedOrder.push_back(task.task_id().value());
          TaskStatus running;
          running.mutable_task_id()->CopyFrom(task.task_id());
          running.set_state(TASK_RUNNING);
          driver->sendStatusUpdate(running);
        }));
  EXPECT_CALL(mockShared, shutdown(_)).Times(AtMost(2));
  EXPECT_CALL(mockAbort, registered(_, _, _, _)).Times(0);
  EXPECT_CALL(mockAbort, launchTask(_, _)).Times(0);
  EXPECT_CALL(mockAbort, shutdown(_)).Times(0);

  SimExternalPool poolCredits(
      "c3-credit-pool",
      "llm_credits",
      mv1::ResourceProviderInfo::ExternalInfo::CONSUMABLE,
      200.0,
      string("c3-epoch-1"));
  ScopedProcess<SimExternalPool> guardCredits(&poolCredits);
  poolCredits.connectTo(controller.get()->pid);
  Future<mv1::ResourceProviderID> pidCreditsFut = poolCredits.subscribed();
  AWAIT_READY(pidCreditsFut);
  const string pidCredits = pidCreditsFut->value();
  Clock::settle();

  ProgrammableExternalScheduler::Config cfg;
  cfg.name = "fw-c3";
  cfg.executorId = "exec-c3-shared";
  cfg.externalResourceNames = {"llm_credits"};
  cfg.minAllocatableDisjuncts = {{{"cpus", 1.0}}};

  const string controllerAddr = stringify(controller.get()->pid.address);
  ProgrammableExternalScheduler sched(controllerAddr, cfg);
  ScopedProcess<ProgrammableExternalScheduler> schedGuard(&sched);
  AWAIT_READY(sched.subscribed());
  Clock::settle();

  Future<mv1::scheduler::Event::Offers> offers1 = sched.nextOffersEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(offers1);

  const mv1::Offer* n1 = nullptr;
  const mv1::Offer* c1 = nullptr;
  for (const mv1::Offer& o : offers1->offers()) {
    if (o.has_node_id()) {
      n1 = &o;
    } else {
      c1 = &o;
    }
  }
  ASSERT_NE(nullptr, n1);
  ASSERT_NE(nullptr, c1);

  // Hold Task 1's consumable claim so Task 1 stays parked in PendingLaunch.
  AWAIT_READY(poolCredits.setHoldApply(true));
  Future<mv1::resource_provider::Event::ApplyOperation> heldTask1 =
    poolCredits.waitForHeldApply();

  const mv1::Resources execRes =
    carveTaskBundle(*n1, {}, {{"cpus", 0.5}, {"mem", 64.0}}, {});
  const mv1::Resources task1Res = carveTaskBundle(
      *n1, {c1}, {{"cpus", 1.0}}, {{"llm_credits", pidCredits, 50.0}});

  // Submit Task 1 (consumable) with brand-new custom executor `exec-c3-shared`.
  AWAIT_READY(sched.sendAcceptTaskWithExecutor(
      {n1->id(), c1->id()},
      n1->node_id(),
      "c3-task-1-consumable",
      task1Res,
      "exec-c3-shared",
      execRes,
      0.0));
  AWAIT_READY(heldTask1);

  // Next allocation offers remaining node CPUs (4 - 1.5 = 2.5 CPUs).
  Future<mv1::scheduler::Event::Offers> offers2 = sched.nextOffersEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(offers2);

  const mv1::Offer* n2 = nullptr;
  vector<mv1::OfferID> extOffersToDecline;
  for (const mv1::Offer& o : offers2->offers()) {
    if (o.has_node_id()) {
      n2 = &o;
    } else {
      extOffersToDecline.push_back(o.id());
    }
  }
  ASSERT_NE(nullptr, n2);
  if (!extOffersToDecline.empty()) {
    AWAIT_READY(sched.sendDecline(extOffersToDecline, 0.0));
  }

  // Submit Task 2 (pure compute, immediate dispatch) sharing `exec-c3-shared`.
  // Because `addExecutor` was deferred for Task 1, Task 2 creates the executor
  // cleanly (`launch_executor=true`) and reaches TASK_RUNNING without being
  // dropped by Node::__run.
  Future<mv1::TaskStatus> task2Running = sched.nextStatus();
  const mv1::Resources task2Res =
    carveTaskBundle(*n2, {}, {{"cpus", 1.0}}, {});
  AWAIT_READY(sched.sendAcceptTaskWithExecutor(
      {n2->id()},
      n2->node_id(),
      "c3-task-2-immediate",
      task2Res,
      "exec-c3-shared",
      carveTaskBundle(*n2, {}, {{"cpus", 0.5}, {"mem", 64.0}}, {}),
      0.0));

  AWAIT_READY(task2Running);
  EXPECT_EQ("c3-task-2-immediate", task2Running->task_id().value());
  EXPECT_EQ(mv1::TASK_RUNNING, task2Running->state());

  // Now release Task 1's held consumable claim; Task 1 dispatches with
  // `launch_executor=false` and attaches to the already-running executor.
  Future<mv1::TaskStatus> task1Running = sched.nextStatus();
  AWAIT_READY(poolCredits.setHoldApply(false));
  Future<mv1::OperationState> task1Op = poolCredits.processNextHeldApply();
  AWAIT_READY(task1Op);
  EXPECT_EQ(mv1::OPERATION_FINISHED, task1Op.get());

  AWAIT_READY(task1Running);
  EXPECT_EQ("c3-task-1-consumable", task1Running->task_id().value());
  EXPECT_EQ(mv1::TASK_RUNNING, task1Running->state());
  ASSERT_EQ(2u, launchedOrder.size());
  EXPECT_EQ("c3-task-2-immediate", launchedOrder[0]);
  EXPECT_EQ("c3-task-1-consumable", launchedOrder[1]);

  // Verify abort recovery for an unlaunched custom executor (`exec-c3-abort`):
  // Task 1 (1 CPU) + Task 2 (1 CPU) + exec-c3-shared (0.5 CPU) = 2.5 CPUs used,
  // leaving 1.5 CPUs free. Launch Task 3 (1 CPU) + exec-c3-abort (0.5 CPU) and
  // fail its consumable reservation; all 1.5 CPUs must return on the next tick.
  Future<mv1::scheduler::Event::Offers> offers3 = sched.nextOffersEvent();
  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(offers3);

  const mv1::Offer* n3 = nullptr;
  const mv1::Offer* c3 = nullptr;
  for (const mv1::Offer& o : offers3->offers()) {
    if (o.has_node_id()) {
      n3 = &o;
    } else {
      c3 = &o;
    }
  }
  ASSERT_NE(nullptr, n3);
  ASSERT_NE(nullptr, c3);

  AWAIT_READY(poolCredits.setFailReservations(true, "c3-abort-test"));
  Future<mv1::TaskStatus> task3Dropped = sched.nextStatus();
  Future<mv1::scheduler::Event::Offers> offersAfterAbort =
    sched.nextOffersEvent();

  AWAIT_READY(sched.sendAcceptTaskWithExecutor(
      {n3->id(), c3->id()},
      n3->node_id(),
      "c3-task-3-abort",
      carveTaskBundle(
          *n3, {c3}, {{"cpus", 1.0}}, {{"llm_credits", pidCredits, 50.0}}),
      "exec-c3-abort",
      carveTaskBundle(*n3, {}, {{"cpus", 0.5}, {"mem", 64.0}}, {}),
      0.0));

  AWAIT_READY(task3Dropped);
  EXPECT_EQ(mv1::TASK_DROPPED, task3Dropped->state());

  Clock::advance(controllerFlags.allocation_interval);
  Clock::settle();
  AWAIT_READY(offersAfterAbort);

  double recoveredCpus = 0.0;
  for (const mv1::Offer& o : offersAfterAbort->offers()) {
    if (o.has_node_id()) {
      for (const mv1::Resource& r : o.resources()) {
        if (r.name() == "cpus") {
          recoveredCpus += r.scalar().value();
        }
      }
    }
  }
  EXPECT_NEAR(1.5, recoveredCpus, 1e-6);
}


// Verifies that `/api/v1/resource_provider` enforces:
// 1. `MODIFY_RESOURCE_PROVIDER_CONFIG` authorization,
// 2. Principal-bound ownership of `ResourceProviderID` across `SUBSCRIBE` and
//    `UPDATE_STATE` (blocking cross-principal takeover while allowing the owner
//    principal to update and reconnect), and
// 3. Finite non-negative scalar validation on `UPDATE_STATE`.
TEST_F(
    ExternalResourceProviderSimTest,
    EnforcesPrincipalOwnershipAuthorizationAndFiniteScalarsOnProviderApi)
{
  controller::Flags controllerFlags = CreateControllerFlags();

  Credential ownerCred;
  ownerCred.set_principal("rp-owner-principal");
  ownerCred.set_secret("owner-secret");

  Credential otherCred;
  otherCred.set_principal("rp-other-principal");
  otherCred.set_secret("other-secret");

  Credential deniedCred;
  deniedCred.set_principal("rp-denied-principal");
  deniedCred.set_secret("denied-secret");

  Credentials credentials;
  credentials.add_credentials()->CopyFrom(ownerCred);
  credentials.add_credentials()->CopyFrom(otherCred);
  credentials.add_credentials()->CopyFrom(deniedCred);

  const string credsPath = path::join(os::getcwd(), "rp-test-credentials");
  ASSERT_SOME(os::write(credsPath, stringify(JSON::protobuf(credentials))));
  ASSERT_SOME(os::chmod(credsPath, S_IRUSR | S_IWUSR));
  controllerFlags.credentials = Path(credsPath);

  ACLs acls;
  acls.set_permissive(true);
  {
    ACL::ModifyResourceProviderConfig* denyAcl =
      acls.add_modify_resource_provider_configs();
    denyAcl->mutable_principals()->add_values(deniedCred.principal());
    denyAcl->mutable_resource_providers()->set_type(ACL::Entity::NONE);
  }
  controllerFlags.acls = acls;

  Try<Owned<cluster::Controller>> controller = StartController(controllerFlags);
  ASSERT_SOME(controller);

  auto makeAuthHeaders = [](const Credential& cred,
                            const Option<string>& streamId = None()) {
    process::http::Headers headers = createBasicAuthHeaders(cred);
    headers["Accept"] = APPLICATION_JSON;
    if (streamId.isSome()) {
      headers["Medios-Stream-Id"] = streamId.get();
    }
    return headers;
  };

  auto makeSubscribeBody = [](const string& poolName,
                              const Option<string>& providerId = None()) {
    mv1::resource_provider::Call call;
    call.set_type(mv1::resource_provider::Call::SUBSCRIBE);
    mv1::ResourceProviderInfo* info =
      call.mutable_subscribe()->mutable_resource_provider_info();
    info->set_type("org.apache.medios.rp.external");
    info->set_name(poolName);
    info->mutable_external()->set_lifecycle(
        mv1::ResourceProviderInfo::ExternalInfo::REUSABLE);
    if (providerId.isSome()) {
      info->mutable_id()->set_value(providerId.get());
    }
    return stringify(JSON::protobuf(call));
  };

  auto makeUpdateStateBody = [](const string& providerId, double scalarVal) {
    mv1::resource_provider::Call call;
    call.set_type(mv1::resource_provider::Call::UPDATE_STATE);
    call.mutable_resource_provider_id()->set_value(providerId);
    mv1::resource_provider::Call::UpdateState* update =
      call.mutable_update_state();
    update->mutable_resource_version_uuid()->set_value(
        id::UUID::random().toBytes());
    mv1::Resource* res = update->add_resources();
    res->set_name("llm_slots");
    res->set_type(mv1::Value::SCALAR);
    res->mutable_provider_id()->set_value(providerId);
    res->mutable_scalar()->set_value(scalarVal);
    return stringify(JSON::protobuf(call));
  };

  auto readFirstSubscribedId =
    [](process::http::Pipe::Reader reader) -> Future<string> {
    return reader.read().then([reader](const string& chunk) -> Future<string> {
      const size_t nl = chunk.find('\n');
      if (nl == string::npos) {
        return process::Failure("Missing RecordIO length newline: " + chunk);
      }
      Try<size_t> len = numify<size_t>(chunk.substr(0, nl));
      if (len.isError()) {
        return process::Failure(len.error());
      }
      const string jsonPayload = chunk.substr(nl + 1, *len);
      Try<JSON::Object> parsed = JSON::parse<JSON::Object>(jsonPayload);
      if (parsed.isError()) {
        return process::Failure(parsed.error());
      }
      Try<mv1::resource_provider::Event> ev =
        ::protobuf::parse<mv1::resource_provider::Event>(*parsed);
      if (ev.isError()) {
        return process::Failure(ev.error());
      }
      return ev->subscribed().provider_id().value();
    });
  };

  // 1. Unauthorized principal is rejected with 403 Forbidden by ACLs.
  {
    Future<process::http::Response> deniedResp = process::http::post(
        controller.get()->pid,
        "api/v1/resource_provider",
        makeAuthHeaders(deniedCred),
        makeSubscribeBody("denied-pool"),
        APPLICATION_JSON);
    AWAIT_EXPECT_RESPONSE_STATUS_EQ(
        process::http::Forbidden().status, deniedResp);
  }

  // 2. Owner principal subscribes `owned-pool` and obtains `providerId`.
  Future<process::http::Response> ownerSubResp =
    process::http::streaming::post(
        controller.get()->pid,
        "api/v1/resource_provider",
        makeAuthHeaders(ownerCred),
        makeSubscribeBody("owned-pool"),
        APPLICATION_JSON);
  AWAIT_ASSERT_RESPONSE_STATUS_EQ(process::http::OK().status, ownerSubResp);
  ASSERT_TRUE(ownerSubResp->headers.contains("Medios-Stream-Id"));
  const string ownerStreamId = ownerSubResp->headers.at("Medios-Stream-Id");
  ASSERT_SOME(ownerSubResp->reader);
  process::http::Pipe::Reader ownerReader = ownerSubResp->reader.get();

  Future<string> subscribedId = readFirstSubscribedId(ownerReader);
  AWAIT_READY(subscribedId);
  const string providerId = subscribedId.get();
  ASSERT_FALSE(providerId.empty());

  // 3. Different authenticated principal (`otherCred`) cannot take over
  //    `providerId` via `SUBSCRIBE` or `UPDATE_STATE` (both return 403).
  {
    Future<process::http::Response> hijackSub = process::http::post(
        controller.get()->pid,
        "api/v1/resource_provider",
        makeAuthHeaders(otherCred),
        makeSubscribeBody("owned-pool", providerId),
        APPLICATION_JSON);
    AWAIT_EXPECT_RESPONSE_STATUS_EQ(
        process::http::Forbidden().status, hijackSub);

    Future<process::http::Response> hijackUpdate = process::http::post(
        controller.get()->pid,
        "api/v1/resource_provider",
        makeAuthHeaders(otherCred, ownerStreamId),
        makeUpdateStateBody(providerId, 4.0),
        APPLICATION_JSON);
    AWAIT_EXPECT_RESPONSE_STATUS_EQ(
        process::http::Forbidden().status, hijackUpdate);
  }

  // 4. Owner principal's existing connection remains intact (`202 Accepted` on
  //    valid capacity, `400 Bad Request` on out-of-range `1e20` capacity).
  {
    Future<process::http::Response> validUpdate = process::http::post(
        controller.get()->pid,
        "api/v1/resource_provider",
        makeAuthHeaders(ownerCred, ownerStreamId),
        makeUpdateStateBody(providerId, 4.0),
        APPLICATION_JSON);
    AWAIT_EXPECT_RESPONSE_STATUS_EQ(
        process::http::Accepted().status, validUpdate);

    Future<process::http::Response> hugeUpdate = process::http::post(
        controller.get()->pid,
        "api/v1/resource_provider",
        makeAuthHeaders(ownerCred, ownerStreamId),
        makeUpdateStateBody(providerId, 1e20),
        APPLICATION_JSON);
    AWAIT_EXPECT_RESPONSE_STATUS_EQ(
        process::http::BadRequest().status, hugeUpdate);
  }

  // 5. Owner principal can still reconnect with `providerId` and update state.
  ownerReader.close();
  Future<process::http::Response> ownerResubResp =
    process::http::streaming::post(
        controller.get()->pid,
        "api/v1/resource_provider",
        makeAuthHeaders(ownerCred),
        makeSubscribeBody("owned-pool", providerId),
        APPLICATION_JSON);
  AWAIT_ASSERT_RESPONSE_STATUS_EQ(process::http::OK().status, ownerResubResp);
  ASSERT_TRUE(ownerResubResp->headers.contains("Medios-Stream-Id"));
  const string newStreamId = ownerResubResp->headers.at("Medios-Stream-Id");
  ASSERT_SOME(ownerResubResp->reader);
  process::http::Pipe::Reader newReader = ownerResubResp->reader.get();
  AWAIT_READY(readFirstSubscribedId(newReader));

  Future<process::http::Response> postResubUpdate = process::http::post(
      controller.get()->pid,
      "api/v1/resource_provider",
      makeAuthHeaders(ownerCred, newStreamId),
      makeUpdateStateBody(providerId, 8.0),
      APPLICATION_JSON);
  AWAIT_EXPECT_RESPONSE_STATUS_EQ(
      process::http::Accepted().status, postResubUpdate);

  newReader.close();
}

} // namespace tests {
} // namespace internal {
} // namespace medios {
