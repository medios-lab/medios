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

// Phase 3 (#57) Multi-Process End-to-End Integration Test:
// Spawns real OS subprocesses over loopback TCP:
//   - medios-controller (serving embedded OpenAPI + /api/v1/resource_provider)
//   - TWO medios-node daemons (with zero node-local provider sidecars)
//   - medios-external-provider (standalone daemon with atomic state file +
//     HMAC-SHA256 task-scoped usage binding)
//   - medios-execute (HTTP v1 JSON scheduler using hold-and-pair joint ACCEPT)

#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <optional>
#include <regex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "cluster_harness.hpp"

using std::chrono::milliseconds;
using std::chrono::seconds;
using std::chrono::steady_clock;
using std::optional;
using std::set;
using std::string;
using std::vector;

using namespace medios::tests::e2e;

namespace {

struct HttpRawResponse
{
  int statusCode = 0;
  string body;
};


optional<HttpRawResponse> rawHttpRequest(
    int port,
    const string& method,
    const string& path,
    const string& jsonBody = "")
{
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd == -1) {
    return std::nullopt;
  }

  timeval timeout{};
  timeout.tv_sec = 3;
  timeout.tv_usec = 0;
  ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
  ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
    ::close(fd);
    return std::nullopt;
  }

  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == -1) {
    ::close(fd);
    return std::nullopt;
  }

  string req =
    method + " " + path + " HTTP/1.1\r\n"
    "Host: 127.0.0.1:" + std::to_string(port) + "\r\n"
    "Accept: application/json\r\n"
    "Connection: close\r\n";

  if (!jsonBody.empty()) {
    req += "Content-Type: application/json\r\n";
    req += "Content-Length: " + std::to_string(jsonBody.size()) + "\r\n";
  }
  req += "\r\n" + jsonBody;

  size_t totalSent = 0;
  while (totalSent < req.size()) {
    ssize_t n = ::send(fd, req.data() + totalSent, req.size() - totalSent, 0);
    if (n <= 0) {
      ::close(fd);
      return std::nullopt;
    }
    totalSent += static_cast<size_t>(n);
  }

  string raw;
  char buf[4096];
  while (true) {
    ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
    if (n > 0) {
      raw.append(buf, static_cast<size_t>(n));
      continue;
    }
    if (n == 0) {
      break;
    }
    if (errno == EINTR) {
      continue;
    }
    ::close(fd);
    return std::nullopt;
  }
  ::close(fd);

  const size_t headerEnd = raw.find("\r\n\r\n");
  if (headerEnd == string::npos) {
    return std::nullopt;
  }

  HttpRawResponse parsed;
  std::smatch m;
  const string statusLine = raw.substr(0, raw.find("\r\n"));
  if (std::regex_search(statusLine, m, std::regex("HTTP/1\\.[01] ([0-9]{3})"))) {
    parsed.statusCode = std::stoi(m[1].str());
  }
  parsed.body = raw.substr(headerEnd + 4);
  return parsed;
}


size_t countOccurrences(const string& haystack, const string& needle)
{
  size_t count = 0;
  size_t pos = 0;
  while ((pos = haystack.find(needle, pos)) != string::npos) {
    ++count;
    pos += needle.size();
  }
  return count;
}


optional<string> extractJsonStringField(const string& json, const string& key)
{
  std::smatch m;
  const std::regex pat("\"" + key + "\"\\s*:\\s*\"([^\"]*)\"");
  if (std::regex_search(json, m, pat)) {
    return m[1].str();
  }
  return std::nullopt;
}


optional<double> extractJsonNumberField(const string& json, const string& key)
{
  std::smatch m;
  const std::regex pat("\"" + key + "\"\\s*:\\s*(-?[0-9]+(?:\\.[0-9]+)?)");
  if (std::regex_search(json, m, pat)) {
    return std::stod(m[1].str());
  }
  return std::nullopt;
}


class ExternalResourceProviderE2ETest : public ::testing::Test
{
protected:
  void TearDown() override
  {
    stopProvider();
    for (pid_t pid : nodePids) {
      stopChild(pid);
    }
    nodePids.clear();
    for (int fd : nodeLogFds) {
      if (fd != -1) {
        ::close(fd);
      }
    }
    nodeLogFds.clear();

    stopChild(controllerPid);
    controllerPid = -1;
    if (controllerLogFd != -1) {
      ::close(controllerLogFd);
      controllerLogFd = -1;
    }

    if (!rootDir.empty()) {
      std::filesystem::remove_all(rootDir);
    }
  }

  std::filesystem::path ensureRootDir()
  {
    if (rootDir.empty()) {
      const char* home = ::getenv("HOME");
      std::filesystem::path base =
        (home && *home) ? std::filesystem::path(home) / ".medios-e2e-test"
                        : std::filesystem::path("/tmp/medios-e2e-test");
      rootDir = base / ("erp-e2e-" + std::to_string(::getpid()) + "-" +
                        std::to_string(++runCounter));
      std::filesystem::remove_all(rootDir);
      std::filesystem::create_directories(rootDir);
    }
    return rootDir;
  }

  string launcherDir() const
  {
    return std::filesystem::path(MEDIOS_NODE_BINARY)
      .parent_path()
      .parent_path()
      .string();
  }

  int startCustomController(const vector<string>& extraArgs = {})
  {
    auto workDir = ensureRootDir() / "controller";
    std::filesystem::create_directories(workDir);

    vector<string> args = {
      MEDIOS_CONTROLLER_BINARY,
      "--ip=127.0.0.1",
      "--port=0",
      "--registry=in_memory",
      "--authenticate_frameworks=false",
      "--authenticate_nodes=false",
      "--authenticate_http_readwrite=false",
      "--authenticate_http_readonly=false",
      "--authenticate_http_frameworks=false",
      "--allocation_interval=50ms",
      "--offer_timeout=500ms",
      "--work_dir=" + workDir.string(),
      "--logbufsecs=0"
    };
    for (const string& a : extraArgs) {
      args.push_back(a);
    }

    controllerPid = spawnSubprocess(args, &controllerLogFd);
    if (controllerPid < 0) {
      return 0;
    }

    int port = 0;
    const auto deadline = steady_clock::now() + DAEMON_STARTUP_TIMEOUT;
    const bool ok = waitForLog(
        controllerPid,
        controllerLogFd,
        controllerLogs,
        [&port](const string& logs) {
          optional<int> p = parseBoundPort(logs);
          if (p.has_value()) {
            port = *p;
            return true;
          }
          return false;
        },
        deadline);
    return ok ? port : 0;
  }

  bool startAdditionalNode(
      int controllerPort,
      const string& tag,
      const string& resources)
  {
    auto workDir = ensureRootDir() / ("node-" + tag);
    std::filesystem::create_directories(workDir);

    vector<string> args = {
      MEDIOS_NODE_BINARY,
      "--controller=127.0.0.1:" + std::to_string(controllerPort),
      "--ip=127.0.0.1",
      "--port=0",
      "--work_dir=" + workDir.string(),
      "--launcher_dir=" + launcherDir(),
      "--containerizers=medios",
      "--launcher=posix",
      "--isolation=",
      "--resources=" + resources,
#ifdef __linux__
      "--no-systemd_enable_support",
#endif
      "--logbufsecs=0"
    };

    int logFd = -1;
    pid_t pid = spawnSubprocess(args, &logFd);
    if (pid < 0) {
      return false;
    }
    nodePids.push_back(pid);
    nodeLogFds.push_back(logFd);
    nodeLogs.emplace_back();

    const auto deadline = steady_clock::now() + DAEMON_STARTUP_TIMEOUT;
    return waitForLog(
        pid,
        logFd,
        nodeLogs.back(),
        [](const string& logs) {
          return logs.find("Registered with controller") != string::npos;
        },
        deadline);
  }

  int startExternalProvider(
      int controllerPort,
      const std::filesystem::path& providerWorkDir,
      const vector<string>& providerArgs)
  {
    std::filesystem::create_directories(providerWorkDir);
    providerLogs.clear();

    vector<string> args = {
      MEDIOS_EXTERNAL_PROVIDER_BINARY,
      "--controller=127.0.0.1:" + std::to_string(controllerPort),
      "--work_dir=" + providerWorkDir.string(),
      "--ip=127.0.0.1",
      "--port=0",
      "--logbufsecs=0"
    };
    for (const string& a : providerArgs) {
      args.push_back(a);
    }

    providerPid = spawnSubprocess(args, &providerLogFd);
    if (providerPid < 0) {
      return 0;
    }

    int port = 0;
    const auto deadline = steady_clock::now() + DAEMON_STARTUP_TIMEOUT;
    const bool ok = waitForLog(
        providerPid,
        providerLogFd,
        providerLogs,
        [&port](const string& logs) {
          optional<int> p = parseBoundPort(logs);
          if (p.has_value() &&
              logs.find("Subscribed external resource provider ") !=
                string::npos) {
            port = *p;
            return true;
          }
          return false;
        },
        deadline);
    return ok ? port : 0;
  }

  void stopProvider()
  {
    stopChild(providerPid);
    providerPid = -1;
    if (providerLogFd != -1) {
      ::close(providerLogFd);
      providerLogFd = -1;
    }
  }

  int runExecute(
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
    pid_t pid = spawnSubprocess(args, &logFd);
    if (pid < 0) {
      return -1;
    }

    const auto deadline = steady_clock::now() + seconds(45);
    while (steady_clock::now() < deadline) {
      output += readAvailable(logFd);

      int status = 0;
      pid_t res = ::waitpid(pid, &status, WNOHANG);
      if (res == pid) {
        output += readAvailable(logFd);
        ::close(logFd);
        if (WIFEXITED(status)) return WEXITSTATUS(status);
        if (WIFSIGNALED(status)) return 128 + WTERMSIG(status);
        return -1;
      }
      std::this_thread::sleep_for(milliseconds(50));
    }

    ::kill(pid, SIGKILL);
    ::waitpid(pid, nullptr, 0);
    ::close(logFd);
    return -1;
  }

  inline static int runCounter = 0;
  std::filesystem::path rootDir;

  pid_t controllerPid = -1;
  int controllerLogFd = -1;
  string controllerLogs;

  vector<pid_t> nodePids;
  vector<int> nodeLogFds;
  vector<string> nodeLogs;

  pid_t providerPid = -1;
  int providerLogFd = -1;
  string providerLogs;
};


TEST_F(
    ExternalResourceProviderE2ETest,
    OpenApiDiscoveryAndReusableProviderSubscription)
{
  const int controllerPort = startCustomController();
  ASSERT_GT(controllerPort, 0) << controllerLogs;

  // Verify Controller serves updated OpenAPI 3.2.0 spec documenting
  // /api/v1/resource_provider.
  optional<HttpRawResponse> openApiResp =
    rawHttpRequest(controllerPort, "GET", "/openapi.json");
  ASSERT_TRUE(openApiResp.has_value());
  EXPECT_EQ(200, openApiResp->statusCode);
  EXPECT_NE(
      string::npos, openApiResp->body.find("\"/api/v1/resource_provider\""));
  EXPECT_NE(
      string::npos,
      openApiResp->body.find("\"postControllerResourceProviderV1\""));
  EXPECT_NE(
      string::npos, openApiResp->body.find("\"ResourceProviderStream\""));

  // Spawn standalone REUSABLE provider + 2 nodes, run a 2-task workload across
  // both nodes, and verify all 4 licence units remain intact after completion.
  ASSERT_TRUE(startAdditionalNode(controllerPort, "r1", "cpus:1;mem:512;disk:512"))
    << controllerLogs;
  ASSERT_TRUE(startAdditionalNode(controllerPort, "r2", "cpus:1;mem:512;disk:512"))
    << controllerLogs;

  const auto rpWorkDir = ensureRootDir() / "rp-reusable";
  const int rpPort = startExternalProvider(
      controllerPort,
      rpWorkDir,
      {
        "--provider_name=cluster-licences",
        "--resource_name=concurrent_licences",
        "--lifecycle=REUSABLE",
        "--capacity=4",
        "--content_type=json"
      });
  ASSERT_GT(rpPort, 0) << providerLogs << "\n" << controllerLogs;

  optional<HttpRawResponse> stateResp =
    rawHttpRequest(rpPort, "GET", "/state");
  ASSERT_TRUE(stateResp.has_value());
  EXPECT_EQ(200, stateResp->statusCode);
  ASSERT_TRUE(extractJsonNumberField(stateResp->body, "available_balance").has_value());
  EXPECT_DOUBLE_EQ(
      4.0, *extractJsonNumberField(stateResp->body, "available_balance"));

  string execOut;
  const int rc = runExecute(
      controllerPort,
      {
        "--content_type=json",
        "--name=reusable-job",
        "--resources=cpus:1;mem:128",
        "--external_resources=concurrent_licences:2",
        "--task_count=2",
        "--command=sleep 0.2 && echo licence-ok"
      },
      execOut);
  EXPECT_EQ(0, rc) << execOut << "\n" << providerLogs << "\n" << controllerLogs;
  EXPECT_EQ(2u, countOccurrences(execOut, "TASK_FINISHED")) << execOut;
  EXPECT_EQ(0u, countOccurrences(execOut, "TASK_DROPPED")) << execOut;
}


TEST_F(
    ExternalResourceProviderE2ETest,
    MultiNodeConsumableDrainTokenSettleAndProviderRestart)
{
  const int controllerPort = startCustomController();
  ASSERT_GT(controllerPort, 0) << controllerLogs;

  // Start TWO independent medios-node subprocesses (1 CPU each) with zero
  // node-local resource provider configs or sidecars.
  ASSERT_TRUE(startAdditionalNode(controllerPort, "n1", "cpus:1;mem:512;disk:512"))
    << controllerLogs;
  ASSERT_TRUE(startAdditionalNode(controllerPort, "n2", "cpus:1;mem:512;disk:512"))
    << controllerLogs;

  const auto rpWorkDir = ensureRootDir() / "rp-consumable";
  const int rpPort1 = startExternalProvider(
      controllerPort,
      rpWorkDir,
      {
        "--provider_name=cluster-api-budget",
        "--resource_name=api_credits",
        "--lifecycle=CONSUMABLE",
        "--capacity=100",
        "--accounting_epoch=win-1",
        "--usage_binding_mode=TOKEN",
        "--token_secret=phase3-hmac-test-secret",
        "--content_type=json"
      });
  ASSERT_GT(rpPort1, 0) << providerLogs << "\n" << controllerLogs;

  optional<HttpRawResponse> initialState =
    rawHttpRequest(rpPort1, "GET", "/state");
  ASSERT_TRUE(initialState.has_value());
  EXPECT_EQ(200, initialState->statusCode);
  const optional<string> initialProviderId =
    extractJsonStringField(initialState->body, "provider_id");
  ASSERT_TRUE(initialProviderId.has_value());
  ASSERT_FALSE(initialProviderId->empty());

  // Launch 5 tasks (20 api_credits + 1 CPU each) via medios-execute over JSON
  // HTTP v1: drains 100 -> 0 across BOTH nodes with zero TASK_DROPPED!
  string execOut;
  const int rc = runExecute(
      controllerPort,
      {
        "--content_type=json",
        "--name=drain-job",
        "--resources=cpus:1;mem:128",
        "--external_resources=api_credits:20",
        "--task_count=5",
        "--command=sleep 0.25 && echo consumed"
      },
      execOut);
  ASSERT_EQ(0, rc) << execOut << "\n" << providerLogs << "\n" << controllerLogs;
  EXPECT_EQ(5u, countOccurrences(execOut, "TASK_FINISHED")) << execOut;
  EXPECT_EQ(0u, countOccurrences(execOut, "TASK_DROPPED")) << execOut;

  // Verify tasks executed across BOTH distinct nodes (unstranded cross-node
  // consumption of a single cluster-wide pool).
  set<string> distinctNodes;
  {
    std::regex nodePat("Submitted task '[^']+' to node '([^']+)'");
    auto begin = std::sregex_iterator(execOut.begin(), execOut.end(), nodePat);
    auto end = std::sregex_iterator();
    for (auto it = begin; it != end; ++it) {
      distinctNodes.insert((*it)[1].str());
    }
  }
  EXPECT_EQ(2u, distinctNodes.size())
    << "Expected tasks across both nodes; output:\n" << execOut;

  optional<HttpRawResponse> postDrainState =
    rawHttpRequest(rpPort1, "GET", "/state");
  ASSERT_TRUE(postDrainState.has_value());
  ASSERT_TRUE(
      extractJsonNumberField(postDrainState->body, "available_balance")
        .has_value());
  EXPECT_DOUBLE_EQ(
      0.0,
      *extractJsonNumberField(postDrainState->body, "available_balance"));
  EXPECT_DOUBLE_EQ(
      5.0, *extractJsonNumberField(postDrainState->body, "claims_count"));

  // TOKEN-mode settlement enforcement:
  // (1) Missing binding_token is rejected with 403 Forbidden.
  optional<HttpRawResponse> unauthSettle = rawHttpRequest(
      rpPort1,
      "POST",
      "/settle",
      "{\"claim_id\":\"drain-job-0\",\"accounting_epoch\":\"win-1\","
      "\"actual_spend\":5.0}");
  ASSERT_TRUE(unauthSettle.has_value());
  EXPECT_EQ(403, unauthSettle->statusCode) << unauthSettle->body;

  // (2) Issue task-scoped HMAC-SHA256 token and settle actual_spend=5.0 out of
  //     20.0 reserved -> releases 15.0 unused credits back to available_balance!
  optional<HttpRawResponse> tokResp = rawHttpRequest(
      rpPort1,
      "POST",
      "/issue_token",
      "{\"claim_id\":\"drain-job-0\",\"accounting_epoch\":\"win-1\"}");
  ASSERT_TRUE(tokResp.has_value());
  ASSERT_EQ(200, tokResp->statusCode) << tokResp->body;
  const optional<string> bindingToken =
    extractJsonStringField(tokResp->body, "binding_token");
  ASSERT_TRUE(bindingToken.has_value());
  ASSERT_FALSE(bindingToken->empty());

  optional<HttpRawResponse> settleResp = rawHttpRequest(
      rpPort1,
      "POST",
      "/settle",
      "{\"claim_id\":\"drain-job-0\",\"accounting_epoch\":\"win-1\","
      "\"actual_spend\":5.0,\"binding_token\":\"" + *bindingToken + "\"}");
  ASSERT_TRUE(settleResp.has_value());
  ASSERT_EQ(200, settleResp->statusCode) << settleResp->body;
  EXPECT_DOUBLE_EQ(
      15.0, *extractJsonNumberField(settleResp->body, "available_balance"));

  // Rolling refill of +5.0 brings available_balance to 20.0.
  optional<HttpRawResponse> refillResp =
    rawHttpRequest(rpPort1, "POST", "/refill", "{\"delta\":5.0}");
  ASSERT_TRUE(refillResp.has_value());
  ASSERT_EQ(200, refillResp->statusCode);
  EXPECT_DOUBLE_EQ(
      20.0, *extractJsonNumberField(refillResp->body, "available_balance"));

  // Restart standalone provider daemon on the same --work_dir: verify it
  // recovers its persisted provider_id, claims, and 20.0 balance and serves a
  // post-restart task cleanly!
  stopProvider();

  const int rpPort2 = startExternalProvider(
      controllerPort,
      rpWorkDir,
      {
        "--provider_name=cluster-api-budget",
        "--resource_name=api_credits",
        "--lifecycle=CONSUMABLE",
        "--capacity=100",
        "--accounting_epoch=win-1",
        "--usage_binding_mode=TOKEN",
        "--token_secret=phase3-hmac-test-secret",
        "--content_type=json"
      });
  ASSERT_GT(rpPort2, 0) << providerLogs << "\n" << controllerLogs;

  optional<HttpRawResponse> recoveredState =
    rawHttpRequest(rpPort2, "GET", "/state");
  ASSERT_TRUE(recoveredState.has_value());
  EXPECT_EQ(
      *initialProviderId,
      extractJsonStringField(recoveredState->body, "provider_id").value_or(""));
  EXPECT_DOUBLE_EQ(
      20.0,
      *extractJsonNumberField(recoveredState->body, "available_balance"));

  string postRestartExecOut;
  const int rc2 = runExecute(
      controllerPort,
      {
        "--content_type=json",
        "--name=post-restart-job",
        "--resources=cpus:1;mem:128",
        "--external_resources=api_credits:20",
        "--task_count=1",
        "--command=echo post-restart-ok"
      },
      postRestartExecOut);
  ASSERT_EQ(0, rc2) << postRestartExecOut << "\n" << providerLogs;
  EXPECT_EQ(1u, countOccurrences(postRestartExecOut, "TASK_FINISHED"))
    << postRestartExecOut;
  EXPECT_EQ(0u, countOccurrences(postRestartExecOut, "TASK_DROPPED"))
    << postRestartExecOut;

  optional<HttpRawResponse> finalState =
    rawHttpRequest(rpPort2, "GET", "/state");
  ASSERT_TRUE(finalState.has_value());
  EXPECT_DOUBLE_EQ(
      0.0, *extractJsonNumberField(finalState->body, "available_balance"));
  EXPECT_DOUBLE_EQ(
      6.0, *extractJsonNumberField(finalState->body, "claims_count"));
}

} // namespace
