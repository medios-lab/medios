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

// PHASE-A acceptance test: hello-world end-to-end (BUILD-006 / #56).
//
// Spawns medios-controller + medios-node, runs medios-execute with an
// `echo` command, asserts the TASK_STARTING → TASK_RUNNING → TASK_FINISHED
// status sequence and a clean exit.
//
// Subprocess / log / lifecycle helpers live in cluster_harness.hpp.

#include <sys/stat.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "cluster_harness.hpp"

using std::string;
using std::vector;

using namespace medios::tests::e2e;

namespace {

class HelloWorldTest : public ClusterFixture {};


TEST_F(HelloWorldTest, TaskFinishesSuccessfully)
{
  const int controllerPort = startController();
  ASSERT_GT(controllerPort, 0) << "controller failed to bind a port:\n"
                                << controllerLogs;

  // Hello-world uses the legacy medios containerizer with posix launcher
  // and no isolation (PHASE-A dev shape).
  ASSERT_TRUE(startNode(controllerPort, {
        "--containerizers=medios",
        "--launcher=posix",
        "--isolation="
      }))
      << "node failed to register with controller:\n"
      << "--- node logs ---\n" << nodeLogs
      << "--- controller logs ---\n" << controllerLogs;

  string executeOutput;
  const int exitCode = runMediosExecute(controllerPort, {
        "--name=hello-medios",
        "--command=echo hello-medios"
      }, executeOutput);

  const auto diagnostics = [&]() {
    return "--- medios-execute (exit " + std::to_string(exitCode) + ") ---\n"
         + executeOutput
         + "\n--- node logs ---\n" + nodeLogs
         + "\n--- controller logs ---\n" + controllerLogs;
  };

  EXPECT_EQ(0, exitCode) << diagnostics();
  EXPECT_NE(string::npos, executeOutput.find("TASK_STARTING")) << diagnostics();
  EXPECT_NE(string::npos, executeOutput.find("TASK_RUNNING")) << diagnostics();
  EXPECT_NE(string::npos, executeOutput.find("TASK_FINISHED")) << diagnostics();
}


TEST_F(HelloWorldTest, RelocatedInstallDiscoversLibexecWithoutLauncherDirFlag)
{
  const int controllerPort = startController();
  ASSERT_GT(controllerPort, 0) << "controller failed to bind a port:\n"
                               << controllerLogs;

  const std::filesystem::path relocatedRoot =
    testRoot() / ("relocated-" + std::to_string(::getpid()));
  std::filesystem::remove_all(relocatedRoot);

  struct RelocatedCleanup
  {
    std::filesystem::path root;
    ~RelocatedCleanup()
    {
      std::error_code ec;
      std::filesystem::remove_all(root, ec);
    }
  } relocatedCleanup{relocatedRoot};

  const std::filesystem::path binDir = relocatedRoot / "bin";
  const std::filesystem::path libexecDir =
    relocatedRoot / "libexec" / "medios";
  const std::filesystem::path workDir = relocatedRoot / "work";
  const std::filesystem::path runtimeDir = relocatedRoot / "runtime";
  std::filesystem::create_directories(binDir);
  std::filesystem::create_directories(libexecDir);
  std::filesystem::create_directories(workDir);
  std::filesystem::create_directories(runtimeDir);

  const std::filesystem::path relocatedNode = binDir / "medios-node";
  std::filesystem::copy_file(
      MEDIOS_NODE_BINARY,
      relocatedNode,
      std::filesystem::copy_options::overwrite_existing);
  std::filesystem::copy_file(
      MEDIOS_EXECUTOR_BINARY,
      libexecDir / "medios-executor",
      std::filesystem::copy_options::overwrite_existing);
  std::filesystem::copy_file(
      MEDIOS_FETCHER_BINARY,
      libexecDir / "medios-fetcher",
      std::filesystem::copy_options::overwrite_existing);
  std::filesystem::copy_file(
      MEDIOS_CONTAINERIZER_BINARY,
      libexecDir / "medios-containerizer",
      std::filesystem::copy_options::overwrite_existing);

  const string canonicalLibexec =
    std::filesystem::canonical(libexecDir).string();

  // Launch the relocated `bin/medios-node` WITHOUT `--launcher_dir`; it must
  // discover `../libexec/medios` relative to its own resolved executable path.
  vector<string> nodeArgs = {
    relocatedNode.string(),
    "--controller=127.0.0.1:" + std::to_string(controllerPort),
    "--ip=127.0.0.1",
    "--port=0",
    "--work_dir=" + workDir.string(),
    "--runtime_dir=" + runtimeDir.string(),
    "--resources=cpus:2;mem:1024;disk:1024",
    "--containerizers=medios",
    "--launcher=posix",
    "--isolation=",
#ifdef __linux__
    "--no-systemd_enable_support",
#endif
    "--logbufsecs=0"
  };

  nodeExitStatus.reset();
  nodePid = spawnSubprocess(nodeArgs, &nodeLogFd);
  ASSERT_GT(nodePid, 0);

  const auto deadline =
    std::chrono::steady_clock::now() + DAEMON_STARTUP_TIMEOUT;
  ASSERT_TRUE(waitForLog(
      nodePid,
      nodeLogFd,
      nodeLogs,
      [](const string& logs) {
        return logs.find("Registered with controller") != string::npos;
      },
      deadline,
      nodeExitStatus))
    << "--- relocated node logs ---\n" << nodeLogs;

  const std::optional<int> nodePort = parseBoundPort(nodeLogs);
  ASSERT_TRUE(nodePort.has_value()) << nodeLogs;

  const string flagsJson = httpGet(*nodePort, "/node(1)/flags");
  EXPECT_NE(
      string::npos,
      flagsJson.find("\"launcher_dir\":\"" + canonicalLibexec + "\""))
    << "--- /node(1)/flags did not report relocated libexec '"
    << canonicalLibexec << "' ---\n" << flagsJson;

  string executeOutput;
  const int exitCode = runMediosExecute(
      controllerPort,
      {"--name=relocated-hello", "--command=echo relocated-ok"},
      executeOutput);
  nodeLogs += readAvailable(nodeLogFd);

  EXPECT_EQ(0, exitCode)
    << "--- execute ---\n" << executeOutput
    << "\n--- node logs ---\n" << nodeLogs;
  EXPECT_NE(string::npos, executeOutput.find("TASK_FINISHED"))
    << executeOutput;
}


TEST_F(HelloWorldTest, ROOT_RefusesWorldWritableLauncherDir)
{
  if (::geteuid() != 0) {
    GTEST_SKIP() << "Root-only world-writable --launcher_dir daemon check";
  }

  const std::filesystem::path badRoot =
    testRoot() / ("world-writable-launcher-" + std::to_string(::getpid()));
  std::filesystem::remove_all(badRoot);

  struct Cleanup
  {
    std::filesystem::path root;
    ~Cleanup()
    {
      std::error_code ec;
      std::filesystem::remove_all(root, ec);
    }
  } cleanup{badRoot};

  const std::filesystem::path badLauncherDir = badRoot / "helpers";
  const std::filesystem::path workDir = badRoot / "work";
  const std::filesystem::path runtimeDir = badRoot / "runtime";
  std::filesystem::create_directories(badLauncherDir);
  std::filesystem::create_directories(workDir);
  std::filesystem::create_directories(runtimeDir);
  ASSERT_EQ(0, ::chmod(badLauncherDir.c_str(), 0777));

  int logFd = -1;
  vector<string> nodeArgs = {
    MEDIOS_NODE_BINARY,
    "--controller=127.0.0.1:5050",
    "--ip=127.0.0.1",
    "--port=0",
    "--work_dir=" + workDir.string(),
    "--runtime_dir=" + runtimeDir.string(),
    "--launcher_dir=" + badLauncherDir.string(),
    "--containerizers=medios",
    "--launcher=posix",
    "--isolation=",
#ifdef __linux__
    "--no-systemd_enable_support",
#endif
    "--logbufsecs=0"
  };

  const pid_t child = spawnSubprocess(nodeArgs, &logFd);
  ASSERT_GT(child, 0);

  string logs;
  const std::optional<int> status = waitForExit(
      child,
      logFd,
      logs,
      std::chrono::steady_clock::now() + std::chrono::seconds(10));
  ::close(logFd);

  if (!status.has_value()) {
    stopChild(child);
  }
  ASSERT_TRUE(status.has_value()) << logs;
  EXPECT_NE(0, *status) << logs;
  EXPECT_NE(
      string::npos,
      logs.find(
          "Refusing to start medios-node as root with world-writable "
          "--launcher_dir"))
    << logs;
}

} // namespace
