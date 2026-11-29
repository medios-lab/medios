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

// End-to-end test for External Resource Providers v2 (#57):
// Spawns real subprocesses:
//   1. medios-controller
//   2. medios-node
//   3. medios-external-provider hosting BOTH:
//        - llm-concurrency-pool (4 REUSABLE llm_slots)
//        - llm-credit-pool (1,000 CONSUMABLE llm_credits, epoch-1)
//   4. medios-execute with --external_resources="llm_slots:1;llm_credits:100"
//      whose task settles 70 spent credits via POST /provider/settle.
// Verifies coordinated single-event task execution (TASK_FINISHED) and
// independent post-settlement pool balances (4 slots, 930 credits).

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <optional>
#include <string>
#include <unistd.h>
#include <vector>

#include <gtest/gtest.h>

#include "cluster_harness.hpp"

using std::chrono::steady_clock;
using std::optional;
using std::string;
using std::vector;

using namespace medios::tests::e2e;

namespace {

class ExternalResourceProviderE2ETest : public ClusterFixture
{
protected:
  void TearDown() override
  {
    stopChild(providerPid);
    providerPid = -1;
    if (providerLogFd != -1) {
      ::close(providerLogFd);
      providerLogFd = -1;
    }
    if (!providerWorkDir.empty()) {
      std::filesystem::remove_all(providerWorkDir);
    }

    ClusterFixture::TearDown();
  }

  int startExternalProvider(int controllerPort, const string& poolsSpec)
  {
    providerWorkDir =
      testRoot() / ("external-provider-" + std::to_string(::getpid()));
    std::filesystem::remove_all(providerWorkDir);
    std::filesystem::create_directories(providerWorkDir);

    const vector<string> args = {
      MEDIOS_EXTERNAL_PROVIDER_BINARY,
      "--controller=127.0.0.1:" + std::to_string(controllerPort),
      "--work_dir=" + providerWorkDir.string(),
      "--logbufsecs=0",
      "--pools=" + poolsSpec
    };

    const vector<string> env = {
      "LIBPROCESS_IP=127.0.0.1",
      "LIBPROCESS_PORT=0"
    };

    providerExitStatus.reset();
    providerPid = spawnSubprocess(args, &providerLogFd, env);
    if (providerPid < 0) {
      return 0;
    }

    const steady_clock::time_point deadline =
      steady_clock::now() + DAEMON_STARTUP_TIMEOUT;

    int boundPort = 0;
    const bool started = waitForLog(
        providerPid,
        providerLogFd,
        providerLogs,
        [&boundPort](const string& logs) {
          optional<int> port = parseBoundPort(logs);
          if (port.has_value() &&
              logs.find(
                  "Subscribed external resource provider 'llm-concurrency-pool'") !=
                string::npos &&
              logs.find(
                  "Subscribed external resource provider 'llm-credit-pool'") !=
                string::npos) {
            boundPort = *port;
            return true;
          }
          return false;
        },
        deadline,
        providerExitStatus);

    if (providerExitStatus.has_value()) {
      providerPid = -1;
    }

    return started ? boundPort : 0;
  }

  static string httpGetProvider(int providerPort, const string& path)
  {
    const string cmd =
      "curl -sS --fail --max-time 10 http://127.0.0.1:" +
      std::to_string(providerPort) + path;

    FILE* pipe = ::popen(cmd.c_str(), "r");
    if (pipe == nullptr) {
      return "";
    }

    string body;
    char buf[4096];
    while (::fgets(buf, sizeof(buf), pipe) != nullptr) {
      body += buf;
    }
    if (::pclose(pipe) != 0) {
      return "";
    }
    return body;
  }

  static int httpPostSettleStatus(
      int providerPort,
      const string& pool,
      const string& claimId,
      double spent)
  {
    const string cmd =
      "curl -sS -o /dev/null -w '%{http_code}' --max-time 10 -X POST "
      "http://127.0.0.1:" + std::to_string(providerPort) +
      "/provider/settle -H 'Content-Type: application/json' -d "
      "'{\"pool\":\"" + pool + "\",\"claim_id\":\"" + claimId +
      "\",\"spent\":" + std::to_string(spent) + "}'";

    FILE* pipe = ::popen(cmd.c_str(), "r");
    if (pipe == nullptr) {
      return -1;
    }

    string out;
    char buf[128];
    while (::fgets(buf, sizeof(buf), pipe) != nullptr) {
      out += buf;
    }
    ::pclose(pipe);
    return out.empty() ? -1 : std::stoi(out);
  }

  int runExecuteWithLoopbackEnv(
      int controllerPort,
      const vector<string>& extraArgs,
      string& output)
  {
    vector<string> args = {
      MEDIOS_EXECUTE_BINARY,
      "--controller=127.0.0.1:" + std::to_string(controllerPort)
    };
    for (const string& a : extraArgs) {
      args.push_back(a);
    }

    int logFd = -1;
    const pid_t pid = spawnSubprocess(
        args, logFd ? &logFd : &logFd, {"LIBPROCESS_IP=127.0.0.1"});
    if (pid < 0) {
      return -1;
    }

    const steady_clock::time_point deadline =
      steady_clock::now() + EXECUTE_TIMEOUT;
    optional<int> status = waitForExit(pid, logFd, output, deadline);
    ::close(logFd);
    if (!status.has_value()) {
      stopChild(pid);
      return -1;
    }
    return *status;
  }

  pid_t providerPid = -1;
  int providerLogFd = -1;
  optional<int> providerExitStatus;
  string providerLogs;
  std::filesystem::path providerWorkDir;
};


TEST_F(ExternalResourceProviderE2ETest, MultiPoolLlmTaskSettlesAndReturnsReusableSlot)
{
  const int controllerPort = startController({"LIBPROCESS_IP=127.0.0.1"});
  ASSERT_GT(controllerPort, 0) << "controller failed to start:\n"
                               << controllerLogs;

  ASSERT_TRUE(startNode(
      controllerPort,
      {
        "--containerizers=medios",
        "--launcher=posix",
        "--isolation="
      },
      {"LIBPROCESS_IP=127.0.0.1"}))
    << "--- node logs ---\n" << nodeLogs
    << "\n--- controller logs ---\n" << controllerLogs;

  const string poolsSpec =
    "name=llm-concurrency-pool,resource=llm_slots,lifecycle=REUSABLE,capacity=4;"
    "name=llm-credit-pool,resource=llm_credits,lifecycle=CONSUMABLE,"
    "capacity=1000,epoch=epoch-1";

  const int providerPort = startExternalProvider(controllerPort, poolsSpec);
  ASSERT_GT(providerPort, 0)
    << "--- provider logs ---\n" << providerLogs
    << "\n--- controller logs ---\n" << controllerLogs;

  const std::filesystem::path claimFile = testRoot() / "captured_claim_id.txt";
  std::filesystem::remove(claimFile);

  const string settleCmd =
    "printf '%s' \"$MEDIOS_ERP_CLAIM_ID\" > '" + claimFile.string() +
    "' && curl -sS --fail -X POST http://127.0.0.1:" +
    std::to_string(providerPort) +
    "/provider/settle -H 'Content-Type: application/json' "
    "-d \"{\\\"pool\\\":\\\"llm-credit-pool\\\",\\\"claim_id\\\":\\\"$MEDIOS_ERP_CLAIM_ID\\\","
    "\\\"spent\\\":70}\" && echo settled-ok";

  string executeOutput;
  const int exitCode = runExecuteWithLoopbackEnv(
      controllerPort,
      {
        "--name=erp-llm-job",
        "--resources=cpus:0.5;mem:64",
        "--external_resources=llm-concurrency-pool/llm_slots:1;llm-credit-pool/llm_credits:100",
        "--command=" + settleCmd
      },
      executeOutput);

  const auto diagnostics = [&]() {
    providerLogs += readAvailable(providerLogFd);
    nodeLogs += readAvailable(nodeLogFd);
    controllerLogs += readAvailable(controllerLogFd);
    return "--- medios-execute (exit " + std::to_string(exitCode) + ") ---\n" +
           executeOutput +
           "\n--- provider logs ---\n" + providerLogs +
           "\n--- node logs ---\n" + nodeLogs +
           "\n--- controller logs ---\n" + controllerLogs;
  };

  EXPECT_EQ(0, exitCode) << diagnostics();
  EXPECT_NE(string::npos, executeOutput.find("TASK_RUNNING")) << diagnostics();
  EXPECT_NE(string::npos, executeOutput.find("TASK_FINISHED")) << diagnostics();

  // Verify D4 idempotent repeat (`200 OK`) vs mismatched re-settle (`409 Conflict`).
  string capturedClaimId;
  {
    FILE* f = ::fopen(claimFile.c_str(), "r");
    ASSERT_NE(nullptr, f) << diagnostics();
    char buf[512];
    if (::fgets(buf, sizeof(buf), f) != nullptr) {
      capturedClaimId = buf;
    }
    ::fclose(f);
  }
  ASSERT_FALSE(capturedClaimId.empty()) << diagnostics();
  EXPECT_EQ(
      200,
      httpPostSettleStatus(
          providerPort, "llm-credit-pool", capturedClaimId, 70.0))
    << diagnostics();
  EXPECT_EQ(
      409,
      httpPostSettleStatus(
          providerPort, "llm-credit-pool", capturedClaimId, 10.0))
    << diagnostics();

  const string stateJson = httpGetProvider(providerPort, "/provider/state");
  ASSERT_FALSE(stateJson.empty()) << diagnostics();

  // Verify independent lifecycles after task completion + settlement:
  // - llm_slots (REUSABLE): all 4 slots available.
  // - llm_credits (CONSUMABLE): 930 credits available (1000 - 70 spent;
  //   unused 30 released).
  EXPECT_NE(string::npos, stateJson.find("\"available_capacity\":4"))
    << "Provider state JSON:\n" << stateJson << "\n" << diagnostics();
  EXPECT_NE(string::npos, stateJson.find("\"available_capacity\":930"))
    << "Provider state JSON:\n" << stateJson << "\n" << diagnostics();
}

} // namespace
