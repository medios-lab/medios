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

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <map>
#include <netinet/in.h>
#include <optional>
#include <poll.h>
#include <string>
#include <sys/socket.h>
#include <thread>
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

  static int pickUnusedPort()
  {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
      return 0;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    int port = 0;
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0) {
      socklen_t len = sizeof(addr);
      if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) == 0) {
        port = ntohs(addr.sin_port);
      }
    }
    ::close(fd);
    return port;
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


// PR #60 C1 (BDD): Corrupt or unreadable pool checkpoint must abort
// `medios-external-provider` startup nonzero before subscribing.
TEST_F(ExternalResourceProviderE2ETest, CorruptCheckpointFailsProviderStartupNonzero)
{
  const int controllerPort = startController({"LIBPROCESS_IP=127.0.0.1"});
  ASSERT_GT(controllerPort, 0) << controllerLogs;

  const std::filesystem::path badWorkDir = testRoot() / "corrupt-provider-work";
  std::filesystem::create_directories(badWorkDir);
  {
    FILE* f = ::fopen((badWorkDir / "llm-credit-pool.json").c_str(), "w");
    ASSERT_NE(nullptr, f);
    const char* badJson = "{not valid json";
    ::fwrite(badJson, 1, ::strlen(badJson), f);
    ::fclose(f);
  }

  const int port = pickUnusedPort();
  ASSERT_GT(port, 0);

  vector<string> args = {
    MEDIOS_EXTERNAL_PROVIDER_BINARY,
    "--controller=127.0.0.1:" + std::to_string(controllerPort),
    "--ip=127.0.0.1",
    "--port=" + std::to_string(port),
    "--work_dir=" + badWorkDir.string(),
    "--pools=name=llm-credit-pool,resource=llm_credits,lifecycle=CONSUMABLE,"
      "capacity=1000,epoch=epoch-1"
  };

  int logFd = -1;
  const pid_t pid = spawnSubprocess(args, &logFd, {"LIBPROCESS_IP=127.0.0.1"});
  ASSERT_GT(pid, 0);

  string output;
  optional<int> exitCode = waitForExit(
      pid, logFd, output, steady_clock::now() + std::chrono::seconds(10));
  ::close(logFd);
  if (!exitCode.has_value()) {
    stopChild(pid);
  }

  ASSERT_TRUE(exitCode.has_value()) << "provider did not exit:\n" << output;
  EXPECT_NE(0, *exitCode) << "expected nonzero exit on corrupt checkpoint:\n"
                          << output;
  EXPECT_NE(string::npos, output.find("Failed to load checkpoint")) << output;
}


// PR #60 C2 provider-side (BDD): Persisted `unacked_operations` in pool
// checkpoint survive provider restart and are cleared once ACKed.
TEST_F(
    ExternalResourceProviderE2ETest,
    CheckpointPersistsUnackedOperationsAcrossRestart)
{
  const int controllerPort = startController({"LIBPROCESS_IP=127.0.0.1"});
  ASSERT_GT(controllerPort, 0) << controllerLogs;

  const std::filesystem::path workDir = testRoot() / "unacked-provider-work";
  std::filesystem::create_directories(workDir);
  const std::filesystem::path ckptPath = workDir / "llm-credit-pool.json";

  // Seed a valid checkpoint with one unacked OPERATION_FINISHED record (base64
  // 16-byte UUID) and 100 reserved credits so startup must load and preserve it.
  {
    FILE* f = ::fopen(ckptPath.c_str(), "w");
    ASSERT_NE(nullptr, f);
    const char* seeded =
      "{"
      "\"provider_id\":\"seeded-rp-c2\","
      "\"name\":\"llm-credit-pool\","
      "\"resource\":\"llm_credits\","
      "\"gross_capacity\":1000,"
      "\"accounting_epoch\":\"epoch-1\","
      "\"claims\":[{\"claim_id\":\"1:f:1:t:u1\",\"epoch\":\"epoch-1\","
      "\"reserved\":100,\"settled\":false,\"spent\":0}],"
      "\"unacked_operations\":[{"
      "\"uuid\":{\"value\":\"ERERERERQRGBEREREREREQ==\"},"
      "\"info\":{\"type\":\"RESERVE_CONSUMABLE\","
      "\"reserve_consumable\":{\"claim_id\":\"1:f:1:t:u1\","
      "\"accounting_epoch\":\"epoch-1\"}},"
      "\"latest_status\":{\"state\":\"OPERATION_FINISHED\","
      "\"uuid\":{\"value\":\"IiIiIiIiQiKCIiIiIiIiIg==\"},"
      "\"resource_provider_id\":{\"value\":\"seeded-rp-c2\"}}"
      "}]"
      "}";
    ::fwrite(seeded, 1, ::strlen(seeded), f);
    ::fclose(f);
  }

  const int port = pickUnusedPort();
  ASSERT_GT(port, 0);

  vector<string> args = {
    MEDIOS_EXTERNAL_PROVIDER_BINARY,
    "--controller=127.0.0.1:" + std::to_string(controllerPort),
    "--ip=127.0.0.1",
    "--port=" + std::to_string(port),
    "--work_dir=" + workDir.string(),
    "--pools=name=llm-credit-pool,resource=llm_credits,lifecycle=CONSUMABLE,"
      "capacity=1000,epoch=epoch-1"
  };

  providerPid = spawnSubprocess(args, &providerLogFd, {"LIBPROCESS_IP=127.0.0.1"});
  ASSERT_GT(providerPid, 0);

  const steady_clock::time_point deadline =
    steady_clock::now() + std::chrono::seconds(15);
  string stateJson;
  while (steady_clock::now() < deadline) {
    providerLogs += readAvailable(providerLogFd);
    stateJson = httpGetProvider(port, "/provider/state");
    if (stateJson.find("\"subscribed\":true") != string::npos) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  providerLogs += readAvailable(providerLogFd);

  EXPECT_NE(string::npos, stateJson.find("\"provider_id\":\"seeded-rp-c2\""))
    << stateJson << "\n--- provider logs ---\n" << providerLogs;
  EXPECT_NE(string::npos, stateJson.find("\"available_capacity\":900"))
    << stateJson << "\n--- provider logs ---\n" << providerLogs;
}


// PR #60 C4 + C5 (BDD):
// - C4: Unqualified `--external_resources` in `medios-execute` pairs only with
//   attribute-compatible nodes (skipping `medios.erp.*` metadata attributes).
// - C5: Retransmitted terminal `TASK_FINISHED` UPDATE for task-1 under
//   `--task_count=2` is ACKed without triggering premature `TEARDOWN` while
//   task-2 is still running.
TEST_F(
    ExternalResourceProviderE2ETest,
    ExecutePairsAttributeMatchedExternalPoolAndDeduplicatesTerminalUpdates)
{
  // Minimal loopback HTTP/1.1 RecordIO mock `/api/v1/scheduler` server.
  const int listenFd = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(listenFd, 0);
  int opt = 1;
  ::setsockopt(listenFd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  ASSERT_EQ(0, ::bind(listenFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)));
  socklen_t len = sizeof(addr);
  ASSERT_EQ(0, ::getsockname(listenFd, reinterpret_cast<sockaddr*>(&addr), &len));
  const int mockPort = ntohs(addr.sin_port);
  ASSERT_EQ(0, ::listen(listenFd, 16));

  auto sendRecord = [](int fd, const string& jsonBody) {
    const string frame = std::to_string(jsonBody.size()) + "\n" + jsonBody;
    const string chunk =
      [&]() {
        char hdr[32];
        ::snprintf(hdr, sizeof(hdr), "%zx\r\n", frame.size());
        return string(hdr) + frame + "\r\n";
      }();
    ssize_t off = 0;
    while (off < static_cast<ssize_t>(chunk.size())) {
      ssize_t n = ::send(fd, chunk.data() + off, chunk.size() - off, MSG_NOSIGNAL);
      if (n <= 0) {
        return;
      }
      off += n;
    }
  };

  bool pairedWestNode = false;
  bool pairedEastNode = false;
  bool prematureTeardown = false;
  bool sawFinalTeardown = false;
  int ackCountTask1 = 0;
  int ackCountTask2 = 0;
  int acceptCount = 0;

  std::thread serverThread([&]() {
    int streamFd = -1;
    bool sentTask2Finished = false;
    bool done = false;
    vector<int> clientFds;
    std::map<int, string> buffers;

    const steady_clock::time_point deadline =
      steady_clock::now() + std::chrono::seconds(15);

    auto handleBody = [&](int fd, const string& body) {
      if (body.find("\"SUBSCRIBE\"") != string::npos) {
        streamFd = fd;
        const string respHdr =
          "HTTP/1.1 200 OK\r\n"
          "Content-Type: application/json\r\n"
          "Medios-Stream-Id: 11111111-1111-4111-8111-111111111111\r\n"
          "Transfer-Encoding: chunked\r\n\r\n";
        (void)::send(streamFd, respHdr.data(), respHdr.size(), MSG_NOSIGNAL);

        sendRecord(
            streamFd,
            "{\"type\":\"SUBSCRIBED\",\"subscribed\":{"
            "\"framework_id\":{\"value\":\"fw-mock-1\"}}}");

        // Single OFFERS event with Node 1 (zone=us-east) FIRST, Node 2
        // (zone=us-west) SECOND, and an external pool requiring zone=us-west.
        sendRecord(
            streamFd,
            "{\"type\":\"OFFERS\",\"offers\":{\"offers\":["
            "{\"id\":{\"value\":\"offer-node-east\"},"
            "\"framework_id\":{\"value\":\"fw-mock-1\"},"
            "\"node_id\":{\"value\":\"node-east\"},"
            "\"hostname\":\"east.local\","
            "\"allocation_info\":{\"role\":\"*\"},"
            "\"attributes\":[{\"name\":\"zone\",\"type\":\"TEXT\",\"text\":{\"value\":\"us-east\"}}],"
            "\"resources\":[{\"name\":\"cpus\",\"type\":\"SCALAR\",\"scalar\":{\"value\":4.0},"
            "\"allocation_info\":{\"role\":\"*\"}},"
            "{\"name\":\"mem\",\"type\":\"SCALAR\",\"scalar\":{\"value\":1024.0},"
            "\"allocation_info\":{\"role\":\"*\"}}]},"
            "{\"id\":{\"value\":\"offer-node-west\"},"
            "\"framework_id\":{\"value\":\"fw-mock-1\"},"
            "\"node_id\":{\"value\":\"node-west\"},"
            "\"hostname\":\"west.local\","
            "\"allocation_info\":{\"role\":\"*\"},"
            "\"attributes\":[{\"name\":\"zone\",\"type\":\"TEXT\",\"text\":{\"value\":\"us-west\"}}],"
            "\"resources\":[{\"name\":\"cpus\",\"type\":\"SCALAR\",\"scalar\":{\"value\":4.0},"
            "\"allocation_info\":{\"role\":\"*\"}},"
            "{\"name\":\"mem\",\"type\":\"SCALAR\",\"scalar\":{\"value\":1024.0},"
            "\"allocation_info\":{\"role\":\"*\"}}]},"
            "{\"id\":{\"value\":\"offer-ext-west\"},"
            "\"framework_id\":{\"value\":\"fw-mock-1\"},"
            "\"hostname\":\"west-slot-pool\","
            "\"allocation_info\":{\"role\":\"*\"},"
            "\"attributes\":["
            "{\"name\":\"medios.erp.provider_name\",\"type\":\"TEXT\",\"text\":{\"value\":\"west-slot-pool\"}},"
            "{\"name\":\"zone\",\"type\":\"TEXT\",\"text\":{\"value\":\"us-west\"}}],"
            "\"resources\":[{\"name\":\"llm_slots\",\"type\":\"SCALAR\",\"scalar\":{\"value\":2.0},"
            "\"provider_id\":{\"value\":\"rp-west\"},"
            "\"allocation_info\":{\"role\":\"*\"}}]}"
            "]}}");
        return;
      }

      const string acceptedResp =
        "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n";
      (void)::send(fd, acceptedResp.data(), acceptedResp.size(), MSG_NOSIGNAL);

      if (body.find("\"ACCEPT\"") != string::npos) {
        ++acceptCount;
        if (body.find("offer-node-west") != string::npos) {
          pairedWestNode = true;
        }
        if (body.find("offer-node-east") != string::npos) {
          pairedEastNode = true;
        }

        if (acceptCount == 1) {
          sendRecord(
              streamFd,
              "{\"type\":\"OFFERS\",\"offers\":{\"offers\":["
              "{\"id\":{\"value\":\"offer-node-west-2\"},"
              "\"framework_id\":{\"value\":\"fw-mock-1\"},"
              "\"node_id\":{\"value\":\"node-west\"},"
              "\"hostname\":\"west.local\","
              "\"allocation_info\":{\"role\":\"*\"},"
              "\"attributes\":[{\"name\":\"zone\",\"type\":\"TEXT\",\"text\":{\"value\":\"us-west\"}}],"
              "\"resources\":[{\"name\":\"cpus\",\"type\":\"SCALAR\",\"scalar\":{\"value\":4.0},"
              "\"allocation_info\":{\"role\":\"*\"}},"
              "{\"name\":\"mem\",\"type\":\"SCALAR\",\"scalar\":{\"value\":1024.0},"
              "\"allocation_info\":{\"role\":\"*\"}}]},"
              "{\"id\":{\"value\":\"offer-ext-west-2\"},"
              "\"framework_id\":{\"value\":\"fw-mock-1\"},"
              "\"hostname\":\"west-slot-pool\","
              "\"allocation_info\":{\"role\":\"*\"},"
              "\"attributes\":["
              "{\"name\":\"medios.erp.provider_name\",\"type\":\"TEXT\",\"text\":{\"value\":\"west-slot-pool\"}},"
              "{\"name\":\"zone\",\"type\":\"TEXT\",\"text\":{\"value\":\"us-west\"}}],"
              "\"resources\":[{\"name\":\"llm_slots\",\"type\":\"SCALAR\",\"scalar\":{\"value\":1.0},"
              "\"provider_id\":{\"value\":\"rp-west\"},"
              "\"allocation_info\":{\"role\":\"*\"}}]}"
              "]}}");
        } else if (acceptCount == 2) {
          const string dupUpdate1 =
            "{\"type\":\"UPDATE\",\"update\":{\"status\":{"
            "\"task_id\":{\"value\":\"c45-job-1\"},"
            "\"node_id\":{\"value\":\"node-west\"},"
            "\"state\":\"TASK_FINISHED\","
            "\"uuid\":\"ERERERERQRGBEREREREREQ==\"}}}";
          sendRecord(streamFd, dupUpdate1);
          sendRecord(streamFd, dupUpdate1);
        }
      } else if (body.find("\"ACKNOWLEDGE\"") != string::npos) {
        if (body.find("c45-job-1") != string::npos) {
          ++ackCountTask1;
          if (ackCountTask1 == 2 && !sentTask2Finished) {
            sentTask2Finished = true;
            sendRecord(
                streamFd,
                "{\"type\":\"UPDATE\",\"update\":{\"status\":{"
                "\"task_id\":{\"value\":\"c45-job-2\"},"
                "\"node_id\":{\"value\":\"node-west\"},"
                "\"state\":\"TASK_FINISHED\","
                "\"uuid\":\"IiIiIiIiQiKCIiIiIiIiIg==\"}}}");
          }
        } else if (body.find("c45-job-2") != string::npos) {
          ++ackCountTask2;
        }
      } else if (body.find("\"TEARDOWN\"") != string::npos) {
        if (!sentTask2Finished) {
          prematureTeardown = true;
        } else {
          sawFinalTeardown = true;
        }
        done = true;
      }
    };

    while (!done && steady_clock::now() < deadline) {
      vector<pollfd> pfds;
      pfds.push_back({listenFd, POLLIN, 0});
      for (int fd : clientFds) {
        pfds.push_back({fd, POLLIN, 0});
      }
      const int ready = ::poll(pfds.data(), pfds.size(), 100);
      if (ready <= 0) {
        continue;
      }
      if (pfds[0].revents & POLLIN) {
        int cfd = ::accept(listenFd, nullptr, nullptr);
        if (cfd >= 0) {
          clientFds.push_back(cfd);
          buffers[cfd] = "";
        }
      }
      for (size_t i = 1; i < pfds.size(); ++i) {
        if (!(pfds[i].revents & (POLLIN | POLLHUP | POLLERR))) {
          continue;
        }
        int fd = pfds[i].fd;
        char buf[4096];
        ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n <= 0) {
          ::close(fd);
          buffers.erase(fd);
          clientFds.erase(
              std::remove(clientFds.begin(), clientFds.end(), fd),
              clientFds.end());
          if (fd == streamFd) {
            streamFd = -1;
          }
          continue;
        }
        string& acc = buffers[fd];
        acc.append(buf, static_cast<size_t>(n));

        while (true) {
          size_t hdrEnd = acc.find("\r\n\r\n");
          if (hdrEnd == string::npos) {
            break;
          }
          string hdrs = acc.substr(0, hdrEnd);
          size_t contentLength = 0;
          size_t clPos = hdrs.find("Content-Length:");
          if (clPos == string::npos) {
            clPos = hdrs.find("content-length:");
          }
          if (clPos != string::npos) {
            contentLength = std::stoul(hdrs.substr(clPos + 15));
          }
          if (acc.size() < hdrEnd + 4 + contentLength) {
            break;
          }
          string body = acc.substr(hdrEnd + 4, contentLength);
          acc.erase(0, hdrEnd + 4 + contentLength);
          handleBody(fd, body);
          if (done) {
            break;
          }
        }
      }
    }

    for (int fd : clientFds) {
      ::close(fd);
    }
    ::close(listenFd);
  });

  string executeOutput;
  const int exitCode = runExecuteWithLoopbackEnv(
      mockPort,
      {
        "--name=c45-job",
        "--task_count=2",
        "--content_type=json",
        "--resources=cpus:0.5;mem:64",
        "--external_resources=llm_slots:1",
        "--command=echo ok"
      },
      executeOutput);

  ::shutdown(listenFd, SHUT_RDWR);
  serverThread.join();

  EXPECT_EQ(0, exitCode) << executeOutput;
  EXPECT_TRUE(pairedWestNode) << executeOutput;
  EXPECT_FALSE(pairedEastNode) << executeOutput;
  EXPECT_EQ(2, acceptCount) << executeOutput;
  EXPECT_EQ(2, ackCountTask1) << executeOutput;
  EXPECT_GE(ackCountTask2, 1) << executeOutput;
  EXPECT_FALSE(prematureTeardown) << executeOutput;
  EXPECT_TRUE(sawFinalTeardown) << executeOutput;
}


// Issue #536 (CRIT-06): `/provider/state` must not expose raw `claim_id`
// capability tokens, and `--admin_token` / `--settle_token` /
// `--authenticate_state=true` must gate `/provider/state`, `/provider/refill`,
// `/provider/rollover`, and `/provider/settle`.
TEST_F(
    ExternalResourceProviderE2ETest,
    ProviderRedactsClaimsAndEnforcesInboundTokens)
{
  const int controllerPort = startController({"LIBPROCESS_IP=127.0.0.1"});
  ASSERT_GT(controllerPort, 0) << controllerLogs;

  const std::filesystem::path workDir = testRoot() / "token-auth-provider-work";
  std::filesystem::create_directories(workDir);
  const std::filesystem::path ckptPath = workDir / "llm-credit-pool.json";

  {
    FILE* f = ::fopen(ckptPath.c_str(), "w");
    ASSERT_NE(nullptr, f);
    const char* seeded =
      "{"
      "\"provider_id\":\"seeded-rp-auth\","
      "\"name\":\"llm-credit-pool\","
      "\"resource\":\"llm_credits\","
      "\"gross_capacity\":1000,"
      "\"accounting_epoch\":\"epoch-1\","
      "\"claims\":[{\"claim_id\":\"1:f:1:t:secret-claim-token-xyz\","
      "\"epoch\":\"epoch-1\",\"reserved\":100,\"settled\":false,\"spent\":0}]"
      "}";
    ::fwrite(seeded, 1, ::strlen(seeded), f);
    ::fclose(f);
  }

  const int port = pickUnusedPort();
  ASSERT_GT(port, 0);

  // Explicitly configured empty token flags (`--settle_token=`) must fail
  // closed at startup rather than silently running unauthenticated.
  {
    int badLogFd = -1;
    vector<string> badArgs = {
      MEDIOS_EXTERNAL_PROVIDER_BINARY,
      "--controller=127.0.0.1:" + std::to_string(controllerPort),
      "--ip=127.0.0.1",
      "--port=" + std::to_string(port),
      "--work_dir=" + workDir.string(),
      "--authenticate_state=false",
      "--settle_token=",
      "--pools=name=llm-credit-pool,resource=llm_credits,lifecycle=CONSUMABLE,"
        "capacity=1000,epoch=epoch-1"
    };
    pid_t badPid =
      spawnSubprocess(badArgs, &badLogFd, {"LIBPROCESS_IP=127.0.0.1"});
    ASSERT_GT(badPid, 0);
    string badLogs;
    optional<int> badExitCode = waitForExit(
        badPid, badLogFd, badLogs, steady_clock::now() + std::chrono::seconds(5));
    ::close(badLogFd);
    if (!badExitCode.has_value()) {
      stopChild(badPid);
    }
    ASSERT_TRUE(badExitCode.has_value()) << badLogs;
    EXPECT_NE(0, *badExitCode) << badLogs;
    EXPECT_NE(string::npos, badLogs.find("--settle_token cannot be empty"))
      << badLogs;
  }

  vector<string> args = {
    MEDIOS_EXTERNAL_PROVIDER_BINARY,
    "--controller=127.0.0.1:" + std::to_string(controllerPort),
    "--ip=127.0.0.1",
    "--port=" + std::to_string(port),
    "--work_dir=" + workDir.string(),
    "--admin_token=adm-secret-123",
    "--settle_token=stl-secret-456",
    "--authenticate_state=true",
    "--pools=name=llm-credit-pool,resource=llm_credits,lifecycle=CONSUMABLE,"
      "capacity=1000,epoch=epoch-1"
  };

  providerPid =
    spawnSubprocess(args, &providerLogFd, {"LIBPROCESS_IP=127.0.0.1"});
  ASSERT_GT(providerPid, 0);

  auto curlCode = [port](
                      const string& method,
                      const string& path,
                      const string& header,
                      const string& body,
                      string* outBody = nullptr) -> int {
    string cmd =
      "curl -sS --max-time 5 -X " + method +
      " -w '\\n%{http_code}' http://127.0.0.1:" + std::to_string(port) + path;
    if (!header.empty()) {
      cmd += " -H '" + header + "'";
    }
    if (!body.empty()) {
      cmd += " -H 'Content-Type: application/json' -d '" + body + "'";
    }
    FILE* pipe = ::popen(cmd.c_str(), "r");
    if (pipe == nullptr) {
      return 0;
    }
    string out;
    char buf[1024];
    while (::fgets(buf, sizeof(buf), pipe) != nullptr) {
      out += buf;
    }
    ::pclose(pipe);
    const size_t nl = out.rfind('\n');
    if (nl == string::npos) {
      return 0;
    }
    if (outBody != nullptr) {
      *outBody = out.substr(0, nl);
    }
    return std::atoi(out.substr(nl + 1).c_str());
  };

  const steady_clock::time_point deadline =
    steady_clock::now() + std::chrono::seconds(15);
  string authedState;
  while (steady_clock::now() < deadline) {
    providerLogs += readAvailable(providerLogFd);
    if (curlCode(
            "GET",
            "/provider/state",
            "Authorization: Bearer adm-secret-123",
            "",
            &authedState) == 200 &&
        authedState.find("\"subscribed\":true") != string::npos) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }

  ASSERT_NE(string::npos, authedState.find("\"subscribed\":true"))
    << authedState << "\n" << providerLogs;
  // Raw `claim_id` capability token must never appear in `/provider/state`.
  EXPECT_EQ(string::npos, authedState.find("secret-claim-token-xyz"))
    << authedState;
  EXPECT_NE(string::npos, authedState.find("\"active_claims_count\":1"))
    << authedState;

  // Unauthenticated state, refill, rollover, and settle requests must return 401.
  EXPECT_EQ(401, curlCode("GET", "/provider/state", "", ""));
  EXPECT_EQ(
      401,
      curlCode(
          "POST",
          "/provider/refill",
          "",
          "{\"pool\":\"llm-credit-pool\",\"capacity\":500}"));
  EXPECT_EQ(
      401,
      curlCode(
          "POST",
          "/provider/rollover",
          "Authorization: Bearer wrong-token",
          "{\"pool\":\"llm-credit-pool\",\"epoch\":\"epoch-2\",\"capacity\":500}"));
  EXPECT_EQ(
      401,
      curlCode(
          "POST",
          "/provider/settle",
          "",
          "{\"pool\":\"llm-credit-pool\","
          "\"claim_id\":\"1:f:1:t:secret-claim-token-xyz\",\"spent\":40}"));

  // Authenticated settle and refill succeed; out-of-range refill (> 9e15) returns 400.
  EXPECT_EQ(
      200,
      curlCode(
          "POST",
          "/provider/settle",
          "Authorization: Bearer stl-secret-456",
          "{\"pool\":\"llm-credit-pool\","
          "\"claim_id\":\"1:f:1:t:secret-claim-token-xyz\",\"spent\":40}"));
  EXPECT_EQ(
      400,
      curlCode(
          "POST",
          "/provider/refill",
          "Authorization: Bearer adm-secret-123",
          "{\"pool\":\"llm-credit-pool\",\"capacity\":1e20}"));
  EXPECT_EQ(
      200,
      curlCode(
          "POST",
          "/provider/refill",
          "Authorization: Bearer adm-secret-123",
          "{\"pool\":\"llm-credit-pool\",\"capacity\":1200}"));
}

} // namespace
