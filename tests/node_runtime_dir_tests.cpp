// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

// The runtime directory a node uses when `--runtime_dir` is unset, and the
// check that stops it from abandoning containers it started under the
// directory that earlier releases shared between all nodes on a host.

#include <string>

#include <gtest/gtest.h>

#include <medios/medios.hpp>

#include <stout/fs.hpp>
#include <stout/gtest.hpp>
#include <stout/os.hpp>
#include <stout/path.hpp>
#include <stout/strings.hpp>

#include <stout/tests/utils.hpp>

#include "node/paths.hpp"
#include "node/runtime_dir.hpp"

#include "node/containerizer/medios/paths.hpp"

using std::string;

namespace medios {
namespace internal {
namespace tests {

using node::checkSharedRuntimeDir;
using node::derivedRuntimeDir;

namespace {

constexpr char NODE_ID[] = "node-id-1";
constexpr char FRAMEWORK_ID[] = "framework-1";
constexpr char EXECUTOR_ID[] = "executor-1";


// Creates `<base>/containers/<containerId>` the way the containerizer does.
void createRuntimeContainer(const string& base, const string& containerId)
{
  ContainerID id;
  id.set_value(containerId);
  ASSERT_SOME(os::mkdir(
      node::containerizer::paths::getRuntimePath(base, id)));
}


// Checkpoints an executor run for `containerId` under `workDir` and points
// the latest-node symlink at its node.
void checkpointRun(const string& workDir, const string& containerId)
{
  const string metaDir = node::paths::getMetaRootDir(workDir);

  NodeID nodeId;
  nodeId.set_value(NODE_ID);
  FrameworkID frameworkId;
  frameworkId.set_value(FRAMEWORK_ID);
  ExecutorID executorId;
  executorId.set_value(EXECUTOR_ID);
  ContainerID id;
  id.set_value(containerId);

  ASSERT_SOME(os::mkdir(node::paths::getExecutorRunPath(
      metaDir, nodeId, frameworkId, executorId, id)));

  const string latest = node::paths::getLatestNodePath(metaDir);
  if (!os::exists(latest)) {
    ASSERT_SOME(fs::symlink(node::paths::getNodePath(metaDir, nodeId), latest));
  }
}

} // namespace {


class NodeRuntimeDirTest : public TemporaryDirectoryTest
{
protected:
  string base() const { return path::join(sandbox.get(), "run"); }
  string workDir() const { return path::join(sandbox.get(), "work"); }
};


TEST(NodeRuntimeDirDerivationTest, StableAndDistinctPerWorkDir)
{
  const string a = derivedRuntimeDir("/var/run/medios", "/var/lib/medios/a");
  const string b = derivedRuntimeDir("/var/run/medios", "/var/lib/medios/b");

  EXPECT_EQ(a, derivedRuntimeDir("/var/run/medios", "/var/lib/medios/a"));
  EXPECT_NE(a, b);
  EXPECT_TRUE(strings::startsWith(a, "/var/run/medios/node-"));
  EXPECT_EQ(string("/var/run/medios/node-").size() + 16, a.size());

  // 64-bit FNV-1a of the empty string is its offset basis. A change here
  // moves every node's runtime directory on upgrade.
  EXPECT_EQ(
      "/var/run/medios/node-cbf29ce484222325",
      derivedRuntimeDir("/var/run/medios", ""));
}


TEST_F(NodeRuntimeDirTest, MissingBaseIsAccepted)
{
  ASSERT_FALSE(os::exists(base()));
  EXPECT_SOME(checkSharedRuntimeDir(base(), workDir()));
  EXPECT_FALSE(os::exists(base()));
}


TEST_F(NodeRuntimeDirTest, OtherNodesContainersAreIgnored)
{
  createRuntimeContainer(base(), "container-of-another-node");
  checkpointRun(workDir(), "container-of-this-node");

  EXPECT_SOME(checkSharedRuntimeDir(base(), workDir()));
}


TEST_F(NodeRuntimeDirTest, ContainersWithoutCheckpointedNodeAreIgnored)
{
  createRuntimeContainer(base(), "container-of-another-node");
  ASSERT_SOME(os::mkdir(workDir()));

  EXPECT_SOME(checkSharedRuntimeDir(base(), workDir()));
}


TEST_F(NodeRuntimeDirTest, OwnContainerIsRefused)
{
  createRuntimeContainer(base(), "container-of-another-node");
  createRuntimeContainer(base(), "container-of-this-node");
  checkpointRun(workDir(), "container-of-this-node");

  Try<Nothing> check = checkSharedRuntimeDir(base(), workDir());
  ASSERT_ERROR(check);
  EXPECT_TRUE(strings::contains(check.error(), base()));
  EXPECT_TRUE(strings::contains(check.error(), "container-of-this-node"));
}

} // namespace tests {
} // namespace internal {
} // namespace medios {
