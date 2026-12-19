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

#include <sys/stat.h>
#include <unistd.h>

#include <cstdint>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include <curl/curl.h>

#include <process/future.hpp>
#include <process/gmock.hpp>
#include <process/gtest.hpp>
#include <process/http.hpp>
#include <process/subprocess.hpp>

#include <stout/base64.hpp>
#include <stout/fs.hpp>
#include <stout/gtest.hpp>
#include <stout/net.hpp>
#include <stout/option.hpp>
#include <stout/os.hpp>
#include <stout/path.hpp>
#include <stout/strings.hpp>
#include <stout/try.hpp>
#include <stout/uri.hpp>

#include <stout/os/permissions.hpp>

#include <medios/fetcher/fetcher.hpp>
#include <medios/type_utils.hpp>

#include "common/command_utils.hpp"

#include "node/containerizer/fetcher.hpp"
#include "node/flags.hpp"

#include "uri/fetchers/copy.hpp"
#include "uri/fetchers/curl.hpp"
#include "uri/fetchers/docker.hpp"
#include "uri/schemes/docker.hpp"
#include "uri/schemes/file.hpp"
#include "uri/schemes/http.hpp"
#include "uri/utils.hpp"

#include "tests/environment.hpp"
#include "tests/flags.hpp"
#include "tests/medios.hpp"
#include "tests/utils.hpp"

using namespace medios::node;

using namespace process;

using medios::fetcher::FetcherInfo;

using medios::internal::node::Fetcher;

using process::Subprocess;
using process::Future;

using std::map;
using std::set;
using std::string;


namespace medios {
namespace internal {
namespace tests {

class FetcherTest : public MediosTest
{
public:
  static void verifyMetrics(unsigned successCount, unsigned errorCount)
  {
    JSON::Object metrics = Metrics();

    // First verify that each metric is present.
    ASSERT_EQ(
        1u,
        metrics.values.count("containerizer/fetcher/task_fetches_succeeded"));
    ASSERT_EQ(
        1u,
        metrics.values.count("containerizer/fetcher/task_fetches_failed"));

    // Next verify the actual values.
    EXPECT_SOME_EQ(
      successCount,
      metrics.at<JSON::Number>("containerizer/fetcher/task_fetches_succeeded"));
    EXPECT_SOME_EQ(
      errorCount,
      metrics.at<JSON::Number>("containerizer/fetcher/task_fetches_failed"));
  }
};


TEST_F(FetcherTest, FileURI)
{
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "test");
  EXPECT_SOME(os::write(testFile, "data"));

  string localFile = path::join(os::getcwd(), "test");
  EXPECT_FALSE(os::exists(localFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_READY(fetch);

  EXPECT_TRUE(os::exists(localFile));

  verifyMetrics(1, 0);
}


TEST_F(FetcherTest, LogSuccessToStderr)
{
  // Valid test file with data.
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "test");
  EXPECT_SOME(os::write(testFile, "data"));

  string localFile = path::join(os::getcwd(), "test");
  EXPECT_FALSE(os::exists(localFile));

  // Fetcher stderr file.
  string stderrFile = path::join(os::getcwd(), "stderr");
  EXPECT_FALSE(os::exists(stderrFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));

  Fetcher fetcher(flags);

  Future<Nothing> fetch =
    fetcher.fetch(containerId, commandInfo, os::getcwd(), None());
  AWAIT_READY(fetch);

  EXPECT_TRUE(os::exists(localFile));

  // Fetcher created log file.
  EXPECT_TRUE(os::exists(stderrFile));

  // Fetcher logged success to stderr.
  const Try<string> stderrContent = os::read(stderrFile);
  EXPECT_SOME(stderrContent);
  EXPECT_TRUE(strings::contains(
      stderrContent.get(), "directly into the sandbox directory"));
  EXPECT_TRUE(strings::contains(
      stderrContent.get(), "Successfully fetched all URIs into"));
}


TEST_F(FetcherTest, LogFailureToStderr)
{
  // Purposefully invalid file to fetch.
  string testFile = path::join(os::getcwd(), "test");
  EXPECT_FALSE(os::exists(testFile));

  string localFile = path::join(os::getcwd(), "test");
  EXPECT_FALSE(os::exists(localFile));

  // Fetcher stderr file.
  string stderrFile = path::join(os::getcwd(), "stderr");
  EXPECT_FALSE(os::exists(stderrFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));

  Fetcher fetcher(flags);

  Future<Nothing> fetch =
    fetcher.fetch(containerId, commandInfo, os::getcwd(), None());
  AWAIT_FAILED(fetch);

  // Failed to fetch.
  EXPECT_FALSE(os::exists(localFile));

  // Fetcher created log file.
  EXPECT_TRUE(os::exists(stderrFile));

  // Fetcher logged failure to stderr.
  Try<string> stderrContent = os::read(stderrFile);
  EXPECT_SOME(stderrContent);
  EXPECT_TRUE(strings::contains(stderrContent.get(), "Failed to fetch"));
}


// Tests that non-root users are unable to fetch root-protected files on the
// local filesystem.
TEST_F(FetcherTest, ROOT_UNPRIVILEGED_USER_RootProtectedFileURI)
{
  Option<string> user = os::getenv("SUDO_USER");
  ASSERT_SOME(user);

  ASSERT_SOME(os::getuid(user.get()));

  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "test");
  EXPECT_SOME(os::write(testFile, "data"));
  EXPECT_SOME(os::chmod(testFile, 600));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  commandInfo.set_user(user.get());

  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));

  Fetcher fetcher(flags);

  AWAIT_FAILED(fetcher.fetch(
      containerId,
      commandInfo,
      os::getcwd(),
      None()));
}


TEST_F(FetcherTest, CustomOutputFileSubdirectory)
{
  string testFile = path::join(os::getcwd(), "test");
  EXPECT_SOME(os::write(testFile, "data"));

  string customOutputFile = path::join("subdir", "custom.txt");
  string localFile = path::join(os::getcwd(), customOutputFile);
  EXPECT_FALSE(os::exists(localFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));
  uri->set_output_file(customOutputFile);

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_READY(fetch);

  EXPECT_TRUE(os::exists(localFile));

  verifyMetrics(1, 0);
}


// Negative test: invalid custom URI output file. If the user specifies a
// path for the file saved in the sandbox that has a directory component,
// it must be a relative path.
TEST_F(FetcherTest, AbsoluteCustomSubdirectoryFails)
{
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "test");
  EXPECT_SOME(os::write(testFile, "data"));

  string customOutputFile = "/subdir/custom.txt";
  string localFile = path::join(os::getcwd(), customOutputFile);
  EXPECT_FALSE(os::exists(localFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));
  uri->set_output_file(customOutputFile);

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_FAILED(fetch);

  EXPECT_FALSE(os::exists(localFile));

  verifyMetrics(0, 1);
}


// Negative test: relative `output_file` containing `..` traversal components
// is rejected before escaping the sandbox directory (#385).
TEST_F(FetcherTest, RelativeParentTraversalOutputFileFails)
{
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "test");
  EXPECT_SOME(os::write(testFile, "data"));

  string escapedFile = path::join(os::getcwd(), "from", "escaped.txt");
  EXPECT_FALSE(os::exists(escapedFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));
  uri->set_output_file("subdir/../../from/escaped.txt");

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_FAILED(fetch);
  EXPECT_TRUE(strings::contains(fetch.failure(), "..")) << fetch.failure();
  EXPECT_FALSE(os::exists(escapedFile));

  verifyMetrics(0, 1);
}


// Negative test: invalid user name. Copied from FileTest, so this
// normally would succeed, but here a bogus user name is specified.
// So we check for fetch failure.
//
// support isn't implemented, see MESOS-3176.
TEST_F(FetcherTest, InvalidUser)
{
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "test");
  EXPECT_SOME(os::write(testFile, "data"));

  string localFile = path::join(os::getcwd(), "test");
  EXPECT_FALSE(os::exists(localFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  commandInfo.set_user(id::UUID::random().toString());

  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_FAILED(fetch);

  // See FetcherProcess::fetch(), the message must mention "chown" in
  // this case.
  EXPECT_TRUE(strings::contains(fetch.failure(), "chown"));

  EXPECT_FALSE(os::exists(localFile));

  verifyMetrics(0, 1);
}


// Negative test: URI leading to non-existing file. Copied from FileTest,
// but here the resource is missing. So we check for fetch failure.
TEST_F(FetcherTest, NonExistingFile)
{
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "nonExistingFile");

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_FAILED(fetch);

  // See FetcherProcess::run().
  EXPECT_TRUE(strings::contains(fetch.failure(), "Failed to fetch"));

  verifyMetrics(0, 1);
}


// A store:// URI is refused with a sentence: a store is a STORE volume on
// the task, not something the fetcher stages in (DR-036).
TEST_F(FetcherTest, StoreURIIsRefused)
{
  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value("store://tabicl-tables/part-0.npz");

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_FAILED(fetch);

  EXPECT_TRUE(strings::contains(fetch.failure(), "names a store"))
    << fetch.failure();
  EXPECT_TRUE(strings::contains(fetch.failure(), "STORE volume"))
    << fetch.failure();

  verifyMetrics(0, 1);
}


// SHA-256 of the four bytes "data".
static const char DATA_SHA256[] =
  "3a6eb0790f39ac87c94f3856b2dd2c5d110e6811602261a9a923d3bb23adc8b7";


TEST_F(FetcherTest, Sha256Match)
{
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "test");
  ASSERT_SOME(os::write(testFile, "data"));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));
  uri->set_sha256(DATA_SHA256);

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_READY(fetch);

  EXPECT_SOME_EQ("data", os::read(path::join(os::getcwd(), "test")));

  verifyMetrics(1, 0);
}


// A file whose digest differs fails the fetch and is not left in the
// sandbox.
TEST_F(FetcherTest, Sha256Mismatch)
{
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "test");
  ASSERT_SOME(os::write(testFile, "other"));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));
  uri->set_sha256(DATA_SHA256);

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_FAILED(fetch);

  Try<string> log = os::read(path::join(os::getcwd(), "stderr"));
  ASSERT_SOME(log);
  EXPECT_TRUE(strings::contains(log.get(), "sha256 mismatch")) << log.get();
  EXPECT_TRUE(strings::contains(log.get(), DATA_SHA256)) << log.get();
  EXPECT_FALSE(os::exists(path::join(os::getcwd(), "test")));

  verifyMetrics(0, 1);
}


// A digest that is not 64 lowercase hex characters is refused before a
// fetcher process is forked.
TEST_F(FetcherTest, Sha256Malformed)
{
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "test");
  ASSERT_SOME(os::write(testFile, "data"));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));
  uri->set_sha256(strings::upper(DATA_SHA256));

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_FAILED(fetch);

  EXPECT_TRUE(strings::contains(fetch.failure(), "lowercase hex"))
    << fetch.failure();
  EXPECT_FALSE(os::exists(path::join(os::getcwd(), "test")));

  verifyMetrics(0, 1);
}


// The digest covers the archive as fetched; the archive is then extracted.
// Sha256Match pins command::sha256 to a known digest, so the test can use it
// to name the archive's.
TEST_F(FetcherTest, Sha256Extract)
{
  Try<string> dir = os::mkdtemp(path::join(os::getcwd(), "XXXXXX"));
  ASSERT_SOME(dir);

  Try<string> path = os::mktemp(path::join(dir.get(), "XXXXXX"));
  ASSERT_SOME(path);

  ASSERT_SOME(os::write(path.get(), "hello tar"));
  ASSERT_SOME(os::shell(
      "tar cf '" + path.get() + ".tar' '" + path.get() + "' 2>&1"));

  Future<string> digest = command::sha256(Path(path.get() + ".tar"));
  AWAIT_READY(digest);

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(path.get() + ".tar"));
  uri->set_extract(true);
  uri->set_sha256(digest.get());

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_READY(fetch);

  ASSERT_SOME_EQ("hello tar", os::read(path::join(os::getcwd(), path.get())));

  verifyMetrics(1, 0);
}


// Negative test: malformed URI, missing path.
TEST_F(FetcherTest, MalformedURI)
{
  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value("lala://nopath");

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_FAILED(fetch);

  // See Fetcher::basename().
  EXPECT_TRUE(strings::contains(fetch.failure(), "Malformed"));

  verifyMetrics(0, 1);
}


TEST_F(FetcherTest, AbsoluteFilePath)
{
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testPath = path::join(fromDir, "test");
  EXPECT_SOME(os::write(testPath, "data"));

  string localFile = path::join(os::getcwd(), "test");
  EXPECT_FALSE(os::exists(localFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testPath));

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_READY(fetch);

  EXPECT_TRUE(os::exists(localFile));

  verifyMetrics(1, 0);
}


class HttpProcess : public Process<HttpProcess>
{
public:
  HttpProcess() {}

  MOCK_METHOD1(test, Future<http::Response>(const http::Request&));

protected:
  void initialize() override
  {
    route("/test", None(), &HttpProcess::test);
  }
};


class Http
{
public:
  Http() : process(new HttpProcess())
  {
    spawn(process.get());
  }

  ~Http()
  {
    terminate(process.get());
    wait(process.get());
  }

  Owned<HttpProcess> process;
};


TEST_F(FetcherTest, OSNetUriTest)
{
  Http http;

  const network::inet::Address& address = http.process->self().address;

  process::http::URL url(
      "http",
      address.ip,
      address.port,
      strings::join("/", http.process->self().id, "test"));

  string localFile = path::join(os::getcwd(), "test");
  EXPECT_FALSE(os::exists(localFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(stringify(url));

  Fetcher fetcher(flags);

  EXPECT_CALL(*http.process, test(_))
    .WillOnce(Return(http::OK()));

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());

  AWAIT_READY(fetch);

  EXPECT_TRUE(os::exists(localFile));

  verifyMetrics(1, 0);
}


// Tests whether fetcher can process URIs that contain leading whitespace
// characters. This was added as a verification for MESOS-2862.
//
// TODO(hartem): This test case should be merged with the previous one.
TEST_F(FetcherTest, OSNetUriSpaceTest)
{
  Http http;

  const network::inet::Address& address = http.process->self().address;

  process::http::URL url(
      "http",
      address.ip,
      address.port,
      strings::join("/", http.process->self().id, "test"));

  string localFile = path::join(os::getcwd(), "test");
  EXPECT_FALSE(os::exists(localFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();

  // Add whitespace characters to the beginning of the URL.
  uri->set_value("\r\n\t " + stringify(url));

  Fetcher fetcher(flags);

  // Verify that the intended endpoint is hit.
  EXPECT_CALL(*http.process, test(_))
    .WillOnce(Return(http::OK()));

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());

  AWAIT_READY(fetch);

  EXPECT_TRUE(os::exists(localFile));

  verifyMetrics(1, 0);
}


// The fetcher hands http and https URIs to the linked libcurl. It must have
// a TLS backend, and no other protocol compiled in (#386).
TEST_F(FetcherTest, CurlProtocolsAreHttpAndHttps)
{
  const curl_version_info_data* info = curl_version_info(CURLVERSION_NOW);
  ASSERT_NE(nullptr, info);
  EXPECT_NE(0, info->features & CURL_VERSION_SSL);
  ASSERT_NE(nullptr, info->ssl_version);
  EXPECT_TRUE(strings::startsWith(info->ssl_version, "OpenSSL/3"))
    << info->ssl_version;

  set<string> protocols;
  for (const char* const* protocol = info->protocols;
       *protocol != nullptr;
       ++protocol) {
    protocols.insert(*protocol);
  }

  EXPECT_EQ(set<string>({"http", "https"}), protocols);
}


TEST_F(FetcherTest, FileLocalhostURI)
{
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));
  string testFile = path::join(fromDir, "test");
  EXPECT_SOME(os::write(testFile, "data"));

  string localFile = path::join(os::getcwd(), "test");
  EXPECT_FALSE(os::exists(localFile));

  node::Flags flags = CreateNodeFlags();

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(testFile));

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_READY(fetch);

  EXPECT_TRUE(os::exists(localFile));

  verifyMetrics(1, 0);
}


// see MESOS-3176.
TEST_F(FetcherTest, NoExtractNotExecutable)
{
  // First construct a temporary file that can be fetched.
  Try<string> dir = os::mkdtemp(path::join(os::getcwd(), "XXXXXX"));
  ASSERT_SOME(dir);

  Try<string> path = os::mktemp(path::join(dir.get(), "XXXXXX"));
  ASSERT_SOME(path);

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(path.get());
  uri->set_executable(false);
  uri->set_extract(false);

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());
  AWAIT_READY(fetch);

  string basename = Path(path.get()).basename();

  Try<os::Permissions> permissions = os::permissions(basename);

  ASSERT_SOME(permissions);
  EXPECT_FALSE(permissions->owner.x);
  EXPECT_FALSE(permissions->group.x);
  EXPECT_FALSE(permissions->others.x);

  verifyMetrics(1, 0);
}


// see MESOS-3176.
TEST_F(FetcherTest, NoExtractExecutable)
{
  // First construct a temporary file that can be fetched.
  Try<string> dir = os::mkdtemp(path::join(os::getcwd(), "XXXXXX"));
  ASSERT_SOME(dir);

  Try<string> path = os::mktemp(path::join(dir.get(), "XXXXXX"));
  ASSERT_SOME(path);

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(path.get());
  uri->set_executable(true);
  uri->set_extract(false);

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());

  AWAIT_READY(fetch);

  string basename = Path(path.get()).basename();

  Try<os::Permissions> permissions = os::permissions(basename);

  ASSERT_SOME(permissions);
  EXPECT_TRUE(permissions->owner.x);
  EXPECT_TRUE(permissions->group.x);
  EXPECT_TRUE(permissions->others.x);

  verifyMetrics(1, 0);
}


// NOTE: Permissions handling needs to be worked out, see MESOS-3176.
TEST_F(FetcherTest, ExtractNotExecutable)
{
  // First construct a temporary file that can be fetched and archived with tar
  // gzip.
  Try<string> dir = os::mkdtemp(path::join(os::getcwd(), "XXXXXX"));
  ASSERT_SOME(dir);

  Try<string> path = os::mktemp(path::join(dir.get(), "XXXXXX"));
  ASSERT_SOME(path);

  ASSERT_SOME(os::write(path.get(), "hello world"));

  // TODO(benh): Update os::tar so that we can capture or ignore
  // stdout/stderr output.

  // Create an uncompressed archive (see MESOS-3579), but with
  // extension `.tar.gz` to verify we can unpack files such names.
  ASSERT_SOME(os::shell(
      "tar cf '" + path.get() + ".tar.gz' '" + path.get() + "' 2>&1"));

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(path.get() + ".tar.gz");
  uri->set_executable(false);
  uri->set_extract(true);

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());

  AWAIT_READY(fetch);

  ASSERT_TRUE(os::exists(path::join(os::getcwd(), path.get())));

  ASSERT_SOME_EQ("hello world", os::read(path::join(os::getcwd(), path.get())));

  Try<os::Permissions> permissions = os::permissions(path.get());

  ASSERT_SOME(permissions);
  EXPECT_FALSE(permissions->owner.x);
  EXPECT_FALSE(permissions->group.x);
  EXPECT_FALSE(permissions->others.x);

  verifyMetrics(1, 0);
}


// Tests extracting tar file with extension .tar.
//
// use a code library to provide 'tar' functionality programmatically,
// see MESOS-8064.
TEST_F(FetcherTest, ExtractTar)
{
  // First construct a temporary file that can be fetched and archived with
  // tar.
  Try<string> dir = os::mkdtemp(path::join(os::getcwd(), "XXXXXX"));
  ASSERT_SOME(dir);

  Try<string> path = os::mktemp(path::join(dir.get(), "XXXXXX"));
  ASSERT_SOME(path);

  ASSERT_SOME(os::write(path.get(), "hello tar"));

  // TODO(benh): Update os::tar so that we can capture or ignore
  // stdout/stderr output.

  // Create an uncompressed archive (see MESOS-3579).
  ASSERT_SOME(os::shell(
      "tar cf '" + path.get() + ".tar' '" + path.get() + "' 2>&1"));

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(path.get() + ".tar"));
  uri->set_extract(true);

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());

  AWAIT_READY(fetch);

  ASSERT_TRUE(os::exists(path::join(os::getcwd(), path.get())));

  ASSERT_SOME_EQ("hello tar", os::read(path::join(os::getcwd(), path.get())));

  verifyMetrics(1, 0);
}


// use a code library to provide 'gzip' functionality programmatically,
// see MESOS-8064.
TEST_F(FetcherTest, ExtractGzipFile)
{
  // First construct a temporary file that can be fetched and archived with
  // gzip.
  Try<string> dir = os::mkdtemp(path::join(os::getcwd(), "XXXXXX"));
  ASSERT_SOME(dir);

  Try<string> path = os::mktemp(path::join(dir.get(), "XXXXXX"));
  ASSERT_SOME(path);

  ASSERT_SOME(os::write(path.get(), "hello world"));
  ASSERT_SOME(os::shell("gzip " + path.get()));

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(path.get() + ".gz");
  uri->set_extract(true);

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());

  AWAIT_READY(fetch);

  string extractedFile = path::join(os::getcwd(), Path(path.get()).basename());
  ASSERT_TRUE(os::exists(extractedFile));

  ASSERT_SOME_EQ("hello world", os::read(extractedFile));

  verifyMetrics(1, 0);
}


TEST_F(FetcherTest, UNZIP_ExtractFile)
{
  // Construct a tmp file that can be fetched and archived with zip.
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));

  Try<string> path = os::mktemp(path::join(fromDir, "XXXXXX"));
  ASSERT_SOME(path);

  //  Length     Size  Cmpr    Date    Time   CRC-32   Name    Content
  // --------  ------- ---- ---------- ----- --------  ----    ------
  //       12       12   0% 2016-03-19 10:08 af083b2d  hello   hello world\n
  // --------  -------  ---                            ------- ------
  //       12       12   0%                            1 file
  ASSERT_SOME(os::write(path.get(), base64::decode(
      "UEsDBAoAAAAAABBRc0gtOwivDAAAAAwAAAAFABwAaGVsbG9VVAkAAxAX7VYQ"
      "F+1WdXgLAAEE6AMAAARkAAAAaGVsbG8gd29ybGQKUEsBAh4DCgAAAAAAEFFz"
      "SC07CK8MAAAADAAAAAUAGAAAAAAAAQAAAKSBAAAAAGhlbGxvVVQFAAMQF+1W"
      "dXgLAAEE6AMAAARkAAAAUEsFBgAAAAABAAEASwAAAEsAAAAAAA==").get()));

  ASSERT_SOME(os::rename(path.get(), path.get() + ".zip"));

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(path.get() + ".zip"));
  uri->set_extract(true);

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId,
      commandInfo,
      os::getcwd(),
      None());

  AWAIT_READY(fetch);

  string extractedFile = path::join(os::getcwd(), "hello");
  ASSERT_TRUE(os::exists(extractedFile));

  ASSERT_SOME_EQ("hello world\n", os::read(extractedFile));

  verifyMetrics(1, 0);
}


TEST_F(FetcherTest, UNZIP_ExtractInvalidFile)
{
  // Construct a tmp file that can be filled with broken zip.
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));

  Try<string> path = os::mktemp(path::join(fromDir, "XXXXXX"));
  ASSERT_SOME(path);

  // Write broken zip to file [bad CRC 440a6aa5  (should be af083b2d)].
  //  Length     Date    Time  CRC expected  CRC actual  Name    Content
  // -------- ---------- ----- ------------  ----------  ----    ------
  //       12 2016-03-19 10:08  af083b2d     440a6aa5    world   hello hello\n
  // --------                                            ------- ------
  //       12                                            1 file
  ASSERT_SOME(os::write(path.get(), base64::decode(
      "UEsDBAoAAAAAABBRc0gtOwivDAAAAAwAAAAFABwAd29ybG9VVAkAAxAX7VYQ"
      "F+1WdXgLAAEE6AMAAARkAAAAaGVsbG8gaGVsbG8KUEsBAh4DCgAAAAAAEFFz"
      "SC07CK8MAAAADAAAAAUAGAAAAAAAAQAAAKSBAAAAAHdvcmxkVVQFAAMQF+1W"
      "dXgLAAEE6AMAAARkAAAAUEsFBgAAAAABAAEASwAAAEsAAAAAAA==").get()));

  ASSERT_SOME(os::rename(path.get(), path.get() + ".zip"));

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(path.get() + ".zip"));
  uri->set_extract(true);

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId,
      commandInfo,
      os::getcwd(),
      None());

  AWAIT_FAILED(fetch);
}


TEST_F(FetcherTest, UNZIP_ExtractFileWithDuplicatedEntries)
{
  // Construct a tmp file that can be filled with zip containing
  // duplicates.
  string fromDir = path::join(os::getcwd(), "from");
  ASSERT_SOME(os::mkdir(fromDir));

  Try<string> path = os::mktemp(path::join(fromDir, "XXXXXX"));
  ASSERT_SOME(path);

  // Create zip file with duplicates.
  //   Length  Method    Size  Cmpr    Date    Time   CRC-32   Name   Content
  // --------  ------  ------- ---- ---------- ----- --------  ----   -------
  //       1   Stored        1   0% 2016-03-18 22:49 83dcefb7  A          1
  //       1   Stored        1   0% 2016-03-18 22:49 1ad5be0d  A          2
  // --------          -------  ---                           ------- -------
  //       2                2   0%                            2 files
  ASSERT_SOME(os::write(path.get(), base64::decode(
      "UEsDBBQAAAAAADC2cki379yDAQAAAAEAAAABAAAAQTFQSwMEFAAAAAAAMrZy"
      "SA2+1RoBAAAAAQAAAAEAAABBMlBLAQIUAxQAAAAAADC2cki379yDAQAAAAEA"
      "AAABAAAAAAAAAAAAAACAAQAAAABBUEsBAhQDFAAAAAAAMrZySA2+1RoBAAAA"
      "AQAAAAEAAAAAAAAAAAAAAIABIAAAAEFQSwUGAAAAAAIAAgBeAAAAQAAAAAAA").get()));

  ASSERT_SOME(os::rename(path.get(), path.get() + ".zip"));

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(path.get() + ".zip"));
  uri->set_extract(true);

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId,
      commandInfo,
      os::getcwd(),
      None());

  AWAIT_READY(fetch);

  string extractedFile = path::join(os::getcwd(), "A");
  ASSERT_TRUE(os::exists(extractedFile));

  ASSERT_SOME_EQ("2", os::read(extractedFile));

  verifyMetrics(1, 0);
}


TEST_F(FetcherTest, UseCustomOutputFile)
{
  // First construct a temporary file that can be fetched.
  Try<string> dir = os::mkdtemp(path::join(os::getcwd(), "XXXXXX"));
  ASSERT_SOME(dir);

  Try<string> path = os::mktemp(path::join(dir.get(), "XXXXXX"));
  ASSERT_SOME(path);

  ASSERT_SOME(os::write(path.get(), "hello renamed file"));

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  const string customOutputFile = "custom.txt";
  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(::uri::from_path(path.get()));
  uri->set_extract(true);
  uri->set_output_file(customOutputFile);

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());

  AWAIT_READY(fetch);

  ASSERT_TRUE(os::exists(path::join(".", customOutputFile)));

  ASSERT_SOME_EQ(
      "hello renamed file", os::read(path::join(".", customOutputFile)));

  verifyMetrics(1, 0);
}


TEST_F(FetcherTest, CustomGzipOutputFile)
{
  // First construct a temporary file that can be fetched.
  Try<string> dir = os::mkdtemp(path::join(os::getcwd(), "XXXXXX"));
  ASSERT_SOME(dir);

  Try<string> path = os::mktemp(path::join(dir.get(), "XXXXXX"));
  ASSERT_SOME(path);

  ASSERT_SOME(os::write(path.get(), "hello renamed gzip file"));
  ASSERT_SOME(os::shell("gzip " + path.get()));

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  const string customOutputFile = "custom";
  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(path.get() + ".gz");
  uri->set_extract(true);
  uri->set_output_file(customOutputFile + ".gz");

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());

  AWAIT_READY(fetch);

  string extractFile = path::join(".", customOutputFile);
  ASSERT_TRUE(os::exists(extractFile));

  ASSERT_SOME_EQ("hello renamed gzip file", os::read(extractFile));

  verifyMetrics(1, 0);
}

// Regression test against unwanted environment inheritance from the
// node towards the fetcher. By supplying an invalid SSL setup, we
// force the fetcher to fail if the parent process does not filter
// them out.
TEST_F(FetcherTest, SSLEnvironmentSpillover)
{
  // Patch some critical libprocess environment variables into the
  // parent process of the medios-fetcher. We expect this test to fail
  // when the code path triggered does not filter them.
  char* enabled = getenv("LIBPROCESS_SSL_ENABLED");
  char* key = getenv("LIBPROCESS_SSL_KEY_FILE");

  os::setenv("LIBPROCESS_SSL_ENABLED", "true");
  os::unsetenv("LIBPROCESS_SSL_KEY_FILE");

  // First construct a temporary file that can be fetched and archived with
  // gzip.
  Try<string> dir = os::mkdtemp(path::join(os::getcwd(), "XXXXXX"));
  ASSERT_SOME(dir);

  Try<string> path = os::mktemp(path::join(dir.get(), "XXXXXX"));
  ASSERT_SOME(path);

  ASSERT_SOME(os::write(path.get(), "hello world"));
  ASSERT_SOME(os::shell("gzip " + path.get()));

  ContainerID containerId;
  containerId.set_value(id::UUID::random().toString());

  CommandInfo commandInfo;
  CommandInfo::URI* uri = commandInfo.add_uris();
  uri->set_value(path.get() + ".gz");
  uri->set_extract(true);

  node::Flags flags = CreateNodeFlags();

  Fetcher fetcher(flags);

  Future<Nothing> fetch = fetcher.fetch(
      containerId, commandInfo, os::getcwd(), None());

  // The medios-fetcher runnable will fail initializing libprocess if
  // the SSL environment spilled over. Such failure would cause it to
  // abort and exit and that in turn would fail the `fetch` returned
  // future.
  AWAIT_READY(fetch);

  if (enabled != nullptr) {
    os::setenv("LIBPROCESS_SSL_ENABLED", enabled);
  } else {
    os::unsetenv("LIBPROCESS_SSL_ENABLED");
  }

  if (key != nullptr) {
    os::setenv("LIBPROCESS_SSL_KEY_FILE", key);
  }
}


// Verifies that cloud metadata, link-local, and non-HTTP(S) targets are
// rejected before `curl` runs, and that `MEDIOS_FETCHER_DISALLOW_PRIVATE_IPS`
// additionally rejects loopback and RFC1918 targets (#386).
TEST_F(FetcherTest, RejectCloudMetadataAndLinkLocalTargets)
{
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://169.254.169.254/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://2852039166/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://0xa9fea9fe/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://0251.0376.0251.0376/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://100.100.100.200/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://metadata.google.internal/computeMetadata/v1/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://[fe80::1]/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://[fd00:ec2::254]/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://[::ffff:169.254.169.254]/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://%31%36%39.254.169.254/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://metadata.google.%69nternal/computeMetadata/v1/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://169.254.169.254\\@example.com/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "http://[::1]@169.254.169.254/latest/meta-data/"));
  EXPECT_SOME(medios::uri::validateUrlTarget(
      "ftp://example.com/artifact.tar.gz"));

  EXPECT_ERROR(Fetcher::validateUri(
      "http://169.254.169.254/latest/meta-data/iam"));
  EXPECT_ERROR(Fetcher::validateUri(
      "http://metadata.google.internal/computeMetadata/v1/instance"));

  // Loopback is allowed by default for local dev and unit tests.
  EXPECT_NONE(medios::uri::validateUrlTarget("http://127.0.0.1:5050/artifact"));

  // Mode-3 strict cloud hardening blocks loopback and RFC1918 literals.
  os::setenv("MEDIOS_FETCHER_DISALLOW_PRIVATE_IPS", "true");
  EXPECT_SOME(medios::uri::validateUrlTarget("http://127.0.0.1:5050/artifact"));
  EXPECT_SOME(medios::uri::validateUrlTarget("http://localhost:5050/artifact"));
  EXPECT_SOME(medios::uri::validateUrlTarget("http://10.0.0.1/artifact"));
  EXPECT_SOME(medios::uri::validateUrlTarget("http://172.16.0.1/artifact"));
  EXPECT_SOME(medios::uri::validateUrlTarget("http://192.168.1.1/artifact"));
  EXPECT_SOME(medios::uri::validateUrlTarget("http://[::1]:5050/artifact"));
  EXPECT_NONE(medios::uri::validateUrlTarget("https://example.com/artifact"));
  os::unsetenv("MEDIOS_FETCHER_DISALLOW_PRIVATE_IPS");
}


// Verifies that `--fetcher_allow_local_uris=false` rejects local `file://`
// URIs and `--fetcher_allowed_local_uri_prefix` confines local fetches to
// canonical paths inside the configured directory (#399).
TEST_F(FetcherTest, LocalUriAllowlistAndPrefixConfinement)
{
  const string allowedDir = path::join(os::getcwd(), "allowed");
  const string outsideDir = path::join(os::getcwd(), "allowed-outside");
  ASSERT_SOME(os::mkdir(allowedDir));
  ASSERT_SOME(os::mkdir(outsideDir));

  const string allowedFile = path::join(allowedDir, "ok.txt");
  const string outsideFile = path::join(outsideDir, "secret.txt");
  const string symlinkEscape = path::join(allowedDir, "escape.txt");
  ASSERT_SOME(os::write(allowedFile, "allowed"));
  ASSERT_SOME(os::write(outsideFile, "secret"));
  ASSERT_SOME(fs::symlink(outsideFile, symlinkEscape));

  // 1. Disallowing local URIs rejects even `allowedFile`.
  {
    node::Flags flags = CreateNodeFlags();
    flags.fetcher_allow_local_uris = false;

    Fetcher fetcher(flags);
    ContainerID containerId;
    containerId.set_value(id::UUID::random().toString());

    CommandInfo commandInfo;
    commandInfo.add_uris()->set_value(::uri::from_path(allowedFile));

    AWAIT_FAILED(fetcher.fetch(containerId, commandInfo, os::getcwd(), None()));
  }

  // 2. Prefix confinement allows `allowedFile` and rejects `outsideFile` and
  //    `symlinkEscape`.
  {
    node::Flags flags = CreateNodeFlags();
    flags.fetcher_allow_local_uris = true;
    flags.fetcher_allowed_local_uri_prefix = allowedDir;

    Fetcher fetcher(flags);

    ContainerID containerId1;
    containerId1.set_value(id::UUID::random().toString());
    CommandInfo okCmd;
    okCmd.add_uris()->set_value(::uri::from_path(allowedFile));
    AWAIT_READY(fetcher.fetch(containerId1, okCmd, os::getcwd(), None()));

    ContainerID containerId2;
    containerId2.set_value(id::UUID::random().toString());
    CommandInfo outsideCmd;
    outsideCmd.add_uris()->set_value(::uri::from_path(outsideFile));
    AWAIT_FAILED(fetcher.fetch(containerId2, outsideCmd, os::getcwd(), None()));

    ContainerID containerId3;
    containerId3.set_value(id::UUID::random().toString());
    CommandInfo symlinkCmd;
    symlinkCmd.add_uris()->set_value(::uri::from_path(symlinkEscape));
    AWAIT_FAILED(fetcher.fetch(containerId3, symlinkCmd, os::getcwd(), None()));
  }
}


class MockDockerBlobRegistryProcess
  : public Process<MockDockerBlobRegistryProcess>
{
public:
  MockDockerBlobRegistryProcess(
      const string& _validDigest,
      const string& _validPayload,
      const string& _corruptDigest,
      const string& _authCorruptDigest)
    : ProcessBase("v2"),
      sawAuthHeaderOnLastRequest(false),
      validDigest(_validDigest),
      validPayload(_validPayload),
      corruptDigest(_corruptDigest),
      authCorruptDigest(_authCorruptDigest) {}

  std::atomic<bool> sawAuthHeaderOnLastRequest;

protected:
  void initialize() override
  {
    route(
        "/library/alpine/blobs/" + validDigest,
        None(),
        [this](const http::Request& request) -> Future<http::Response> {
          sawAuthHeaderOnLastRequest.store(
              request.headers.contains("Authorization"));
          return http::OK(validPayload);
        });

    route(
        "/library/alpine/blobs/" + corruptDigest,
        None(),
        [](const http::Request&) -> Future<http::Response> {
          return http::OK("tampered-layer-bytes");
        });

    route(
        "/library/alpine/blobs/" + authCorruptDigest,
        None(),
        [this](const http::Request& request) -> Future<http::Response> {
          const Option<string> auth = request.headers.get("Authorization");
          if (auth.isNone() || auth.get() != "Bearer mock-registry-jwt") {
            http::Unauthorized unauthorized({});
            const string realm =
              "http://127.0.0.1:" + stringify(self().address.port) + "/v2/token";
            unauthorized.headers["WWW-Authenticate"] =
              "Bearer realm=\"" + realm + "\","
              "service=\"registry.test\","
              "scope=\"repository:library/alpine:pull\"";
            return unauthorized;
          }
          return http::OK("tampered-authenticated-layer-bytes");
        });

    route(
        "/token",
        None(),
        [](const http::Request&) -> Future<http::Response> {
          return http::OK("{\"token\":\"mock-registry-jwt\"}");
        });
  }

private:
  const string validDigest;
  const string validPayload;
  const string corruptDigest;
  const string authCorruptDigest;
};


// Verifies that `DockerFetcherPlugin` checks SHA-256 digests on downloaded
// blobs across both direct `200 OK` and `401 -> Bearer token` registry paths,
// failing closed and removing the corrupt downloaded blob file on mismatch.
TEST_F(FetcherTest, DockerFetcherVerifiesBlobDigestAndRemovesCorruptDownloads)
{
  const string payload = "verified-oci-layer-tar-bytes";
  const string payloadFile = path::join(os::getcwd(), "seed-blob.bin");
  ASSERT_SOME(os::write(payloadFile, payload));

  Future<string> computedSha = command::sha256(Path(payloadFile));
  AWAIT_READY(computedSha);
  const string validDigest =
    "sha256:" + strings::lower(strings::trim(computedSha.get()));
  const string corruptDigest =
    "sha256:0000000000000000000000000000000000000000000000000000000000000000";
  const string authCorruptDigest =
    "sha256:1111111111111111111111111111111111111111111111111111111111111111";

  MockDockerBlobRegistryProcess registry(
      validDigest, payload, corruptDigest, authCorruptDigest);
  const UPID registryPid = spawn(&registry);
  struct RegistryStopGuard
  {
    UPID pid;
    ~RegistryStopGuard()
    {
      terminate(pid);
      wait(pid);
    }
  } registryStopGuard{registryPid};

  medios::uri::DockerFetcherPlugin::Flags pluginFlags;
  Try<Owned<medios::uri::Fetcher::Plugin>> plugin =
    medios::uri::DockerFetcherPlugin::create(pluginFlags);
  ASSERT_SOME(plugin);

  const string fetchDir = path::join(os::getcwd(), "docker-blobs");
  const int port = registryPid.address.port;

  // 1. Direct 200 OK corrupt blob must fail and delete the downloaded file.
  {
    const URI badUri = medios::uri::docker::blob(
        "library/alpine", corruptDigest, "127.0.0.1", "http", port);
    Future<Nothing> fetched = plugin.get()->fetch(badUri, fetchDir);
    AWAIT_FAILED(fetched);
    EXPECT_TRUE(strings::contains(fetched.failure(), "SHA-256 digest mismatch"))
      << fetched.failure();
    EXPECT_FALSE(os::exists(
        medios::uri::DockerFetcherPlugin::getBlobPath(fetchDir, corruptDigest)));
  }

  // 2. 401 -> Bearer token authenticated corrupt blob must also fail and delete.
  {
    const URI authBadUri = medios::uri::docker::blob(
        "library/alpine", authCorruptDigest, "127.0.0.1", "http", port);
    Future<Nothing> fetched = plugin.get()->fetch(authBadUri, fetchDir);
    AWAIT_FAILED(fetched);
    EXPECT_TRUE(strings::contains(fetched.failure(), "SHA-256 digest mismatch"))
      << fetched.failure();
    EXPECT_FALSE(os::exists(
        medios::uri::DockerFetcherPlugin::getBlobPath(
            fetchDir, authCorruptDigest)));
  }

  // 3. Matching SHA-256 blob succeeds and retains the verified file.
  {
    const URI goodUri = medios::uri::docker::blob(
        "library/alpine", validDigest, "127.0.0.1", "http", port);
    AWAIT_READY(plugin.get()->fetch(goodUri, fetchDir));
    const string goodPath =
      medios::uri::DockerFetcherPlugin::getBlobPath(fetchDir, validDigest);
    EXPECT_TRUE(os::exists(goodPath));
    EXPECT_SOME_EQ(payload, os::read(goodPath));
  }

  // 4. Domain-boundary auth matching: Docker Hub credentials configured for
  //    `https://index.docker.io/v1/` must NOT be sent to `evil-docker.io`.
  {
    medios::uri::setHostResolverForTesting(medios::uri::HostResolver(
        [](const string& host) -> Try<std::vector<string>> {
          if (host == "evil-docker.io" || host == "registry-1.docker.io") {
            return std::vector<string>{"127.0.0.1"};
          }
          return Error("Unexpected host '" + host + "'");
        }));
    struct Guard
    {
      ~Guard() { medios::uri::setHostResolverForTesting(None()); }
    } guard;

    const string dockerCfg =
      "{\"auths\":{\"https://index.docker.io/v1/\":{\"auth\":\"dXNlcjpwYXNz\"}}}";

    registry.sawAuthHeaderOnLastRequest.store(false);
    const URI evilUri = medios::uri::docker::blob(
        "library/alpine", validDigest, "evil-docker.io", "http", port);
    AWAIT_READY(plugin.get()->fetch(
        evilUri, path::join(os::getcwd(), "evil-blobs"), dockerCfg));
    EXPECT_FALSE(registry.sawAuthHeaderOnLastRequest.load());

    registry.sawAuthHeaderOnLastRequest.store(false);
    const URI hubUri = medios::uri::docker::blob(
        "library/alpine", validDigest, "registry-1.docker.io", "http", port);
    AWAIT_READY(plugin.get()->fetch(
        hubUri, path::join(os::getcwd(), "hub-blobs"), dockerCfg));
    EXPECT_TRUE(registry.sawAuthHeaderOnLastRequest.load());
  }
}


class MockDnsPinHttpServerProcess
  : public Process<MockDnsPinHttpServerProcess>
{
public:
  MockDnsPinHttpServerProcess() : ProcessBase("dnspin") {}

protected:
  void initialize() override
  {
    route(
        "/direct",
        None(),
        [](const http::Request&) -> Future<http::Response> {
          return http::OK("pinned-direct-payload");
        });

    route(
        "/redir-ok",
        None(),
        [this](const http::Request&) -> Future<http::Response> {
          http::Response redirect(http::Status::FOUND);
          redirect.headers["Location"] =
            "http://hop2.medios.test:" + stringify(self().address.port) +
            "/dnspin/target";
          return redirect;
        });

    route(
        "/target",
        None(),
        [](const http::Request&) -> Future<http::Response> {
          return http::OK("pinned-redirect-payload");
        });

    route(
        "/redir-bad",
        None(),
        [this](const http::Request&) -> Future<http::Response> {
          http::Response redirect(http::Status::FOUND);
          redirect.headers["Location"] =
            "http://rebind-metadata.medios.test:" +
            stringify(self().address.port) + "/dnspin/secret";
          return redirect;
        });

    route(
        "/secret",
        None(),
        [](const http::Request&) -> Future<http::Response> {
          return http::OK("should-never-be-fetched");
        });
  }
};


// Verifies that `resolveCurlPin` and `CurlFetcherPlugin` resolve DNS hostnames
// once per hop, pass `--resolve host:port:ip` so `curl` connects to the
// validated address without re-resolving via OS DNS, independently pin
// redirect targets, and fail closed when either an initial hostname or a
// redirect hostname resolves to a forbidden address.
TEST_F(FetcherTest, CurlFetcherPinsResolvedDnsAndValidatesRedirects)
{
  std::mutex countsMutex;
  map<string, int> lookupCounts;

  medios::uri::setHostResolverForTesting(medios::uri::HostResolver(
      [&](const string& host) -> Try<std::vector<string>> {
        std::lock_guard<std::mutex> lock(countsMutex);
        const int callIndex = ++lookupCounts[host];

        // Simulated DNS-rebinding hostnames: return 127.0.0.1 ONLY on the
        // first lookup and 169.254.169.254 on any subsequent lookup. Because
        // `*.medios.test` does not exist in OS DNS either, `curl` can only
        // connect if `--resolve` pinned the single validated lookup.
        if (host == "origin.medios.test" ||
            host == "origin-redir.medios.test" ||
            host == "hop2.medios.test" ||
            host == "origin-evil.medios.test") {
          if (callIndex == 1) {
            return std::vector<string>{"127.0.0.1"};
          }
          return std::vector<string>{"169.254.169.254"};
        }

        if (host == "multi-failover.medios.test") {
          if (callIndex == 1) {
            // `::1` refuses immediately because libprocess bound IPv4
            // `127.0.0.1`, proving `curl --resolve` receives the full comma-
            // separated validated address list and fails over to `127.0.0.1`.
            return std::vector<string>{"::1", "127.0.0.1"};
          }
          return std::vector<string>{"169.254.169.254"};
        }

        if (host == "rebind-metadata.medios.test") {
          return std::vector<string>{"169.254.169.254"};
        }

        if (host == "private-target.medios.test") {
          return std::vector<string>{"10.0.0.42"};
        }

        return Error("NXDOMAIN for '" + host + "'");
      }));

  struct ResolverResetGuard
  {
    ~ResolverResetGuard() { medios::uri::setHostResolverForTesting(None()); }
  } resetGuard;

  // 1. Direct unit checks on `resolveCurlPin` failure modes.
  EXPECT_ERROR(medios::uri::resolveCurlPin(
      "http://rebind-metadata.medios.test:8080/latest/meta-data/"));
  EXPECT_ERROR(medios::uri::resolveCurlPin(
      "http://unresolvable.medios.test:8080/artifact"));

  os::setenv("MEDIOS_FETCHER_DISALLOW_PRIVATE_IPS", "true");
  EXPECT_ERROR(medios::uri::resolveCurlPin(
      "http://private-target.medios.test:8080/internal"));
  os::unsetenv("MEDIOS_FETCHER_DISALLOW_PRIVATE_IPS");

  MockDnsPinHttpServerProcess server;
  const UPID serverPid = spawn(&server);
  struct ServerStopGuard
  {
    UPID pid;
    ~ServerStopGuard()
    {
      terminate(pid);
      wait(pid);
    }
  } serverStopGuard{serverPid};
  const int port = serverPid.address.port;

  medios::uri::CurlFetcherPlugin::Flags curlFlags;
  Try<Owned<medios::uri::Fetcher::Plugin>> plugin =
    medios::uri::CurlFetcherPlugin::create(curlFlags);
  ASSERT_SOME(plugin);

  // 2. Direct hostname download connects via `--resolve` with exactly 1 lookup.
  {
    const string dir = path::join(os::getcwd(), "dns-direct");
    const URI uri = medios::uri::http(
        "origin.medios.test", "/dnspin/direct", port);
    AWAIT_READY(plugin.get()->fetch(uri, dir));
    EXPECT_SOME_EQ(
        "pinned-direct-payload",
        os::read(path::join(dir, "direct")));
    std::lock_guard<std::mutex> lock(countsMutex);
    EXPECT_EQ(1, lookupCounts["origin.medios.test"]);
  }

  // 3. Cross-host redirect independently resolves and pins both hops.
  {
    const string dir = path::join(os::getcwd(), "dns-redir-ok");
    const URI uri = medios::uri::http(
        "origin-redir.medios.test", "/dnspin/redir-ok", port);
    AWAIT_READY(plugin.get()->fetch(uri, dir));
    EXPECT_SOME_EQ(
        "pinned-redirect-payload",
        os::read(path::join(dir, "redir-ok")));
    std::lock_guard<std::mutex> lock(countsMutex);
    EXPECT_EQ(1, lookupCounts["origin-redir.medios.test"]);
    EXPECT_EQ(1, lookupCounts["hop2.medios.test"]);
  }

  // 4. Redirect to a hostname resolving to 169.254.169.254 fails closed.
  {
    const string dir = path::join(os::getcwd(), "dns-redir-bad");
    const URI uri = medios::uri::http(
        "origin-evil.medios.test", "/dnspin/redir-bad", port);
    Future<Nothing> fetched = plugin.get()->fetch(uri, dir);
    AWAIT_FAILED(fetched);
    EXPECT_TRUE(strings::contains(fetched.failure(), "169.254.0.0/16"))
      << fetched.failure();
  }

  // 5. Multi-address DNS answer preserves failover across all validated IPs
  //    without issuing a second DNS lookup.
  {
    Try<Option<string>> multiPin = medios::uri::resolveCurlPin(
        "http://multi-failover.medios.test:" + stringify(port) + "/dnspin/direct");
    ASSERT_SOME(multiPin);
    ASSERT_SOME(multiPin.get());
    EXPECT_EQ(
        "multi-failover.medios.test:" + stringify(port) + ":::1,127.0.0.1",
        multiPin->get());

    // Reset lookup counter for `multi-failover.medios.test` before live fetch.
    {
      std::lock_guard<std::mutex> lock(countsMutex);
      lookupCounts.erase("multi-failover.medios.test");
    }

    const string dir = path::join(os::getcwd(), "dns-multi-failover");
    const URI uri = medios::uri::http(
        "multi-failover.medios.test", "/dnspin/direct", port);
    AWAIT_READY(plugin.get()->fetch(uri, dir));
    EXPECT_SOME_EQ(
        "pinned-direct-payload",
        os::read(path::join(dir, "direct")));
    std::lock_guard<std::mutex> lock(countsMutex);
    EXPECT_EQ(1, lookupCounts["multi-failover.medios.test"]);
  }
}


namespace {

// Builds a single-entry minimal stored `.zip` archive in memory for testing
// `medios-fetcher` central-directory validation.
string buildSingleEntryZip(
    const string& entryName,
    const string& payload,
    uint16_t unixMode)
{
  auto appendLe16 = [](string* out, uint16_t v) {
    out->push_back(static_cast<char>(v & 0xFFU));
    out->push_back(static_cast<char>((v >> 8) & 0xFFU));
  };
  auto appendLe32 = [](string* out, uint32_t v) {
    out->push_back(static_cast<char>(v & 0xFFU));
    out->push_back(static_cast<char>((v >> 8) & 0xFFU));
    out->push_back(static_cast<char>((v >> 16) & 0xFFU));
    out->push_back(static_cast<char>((v >> 24) & 0xFFU));
  };

  string zip;
  // Local file header (0x04034b50).
  appendLe32(&zip, 0x04034b50U);
  appendLe16(&zip, 20); // version needed
  appendLe16(&zip, 0);  // flags
  appendLe16(&zip, 0);  // store (no compression)
  appendLe16(&zip, 0);  // mod time
  appendLe16(&zip, 0);  // mod date
  appendLe32(&zip, 0);  // crc32 (validated after our pre-scan)
  appendLe32(&zip, static_cast<uint32_t>(payload.size()));
  appendLe32(&zip, static_cast<uint32_t>(payload.size()));
  appendLe16(&zip, static_cast<uint16_t>(entryName.size()));
  appendLe16(&zip, 0);
  zip.append(entryName);
  zip.append(payload);

  const uint32_t cdOffset = static_cast<uint32_t>(zip.size());
  // Central directory file header (0x02014b50).
  appendLe32(&zip, 0x02014b50U);
  appendLe16(&zip, (3U << 8) | 30U); // version made by Unix (3)
  appendLe16(&zip, 20);              // version needed
  appendLe16(&zip, 0);               // flags
  appendLe16(&zip, 0);               // store
  appendLe16(&zip, 0);               // mod time
  appendLe16(&zip, 0);               // mod date
  appendLe32(&zip, 0);               // crc32
  appendLe32(&zip, static_cast<uint32_t>(payload.size()));
  appendLe32(&zip, static_cast<uint32_t>(payload.size()));
  appendLe16(&zip, static_cast<uint16_t>(entryName.size()));
  appendLe16(&zip, 0); // extra len
  appendLe16(&zip, 0); // comment len
  appendLe16(&zip, 0); // disk start
  appendLe16(&zip, 0); // internal attrs
  appendLe32(&zip, static_cast<uint32_t>(unixMode) << 16);
  appendLe32(&zip, 0); // local header offset
  zip.append(entryName);

  const uint32_t cdSize = static_cast<uint32_t>(zip.size()) - cdOffset;
  // End of central directory (0x06054b50).
  appendLe32(&zip, 0x06054b50U);
  appendLe16(&zip, 0);
  appendLe16(&zip, 0);
  appendLe16(&zip, 1);
  appendLe16(&zip, 1);
  appendLe32(&zip, cdSize);
  appendLe32(&zip, cdOffset);
  appendLe16(&zip, 0);

  return zip;
}

} // namespace {


TEST_F(
    FetcherTest,
    RejectsZipSymlinkAndTraversalAndEscapingLocalSymlinkInDirectory)
{
  const string archivesDir = path::join(os::getcwd(), "zip-adversarial");
  const string sandboxDir = path::join(os::getcwd(), "zip-sandbox");
  ASSERT_SOME(os::mkdir(archivesDir));
  ASSERT_SOME(os::mkdir(sandboxDir));

  // 1. Zip entry containing `..` traversal is refused before extraction.
  {
    const string traversalZip = path::join(archivesDir, "traversal.zip");
    ASSERT_SOME(os::write(
        traversalZip,
        buildSingleEntryZip("../escaped-zip.txt", "boom", S_IFREG | 0644)));

    ContainerID containerId;
    containerId.set_value(id::UUID::random().toString());
    CommandInfo commandInfo;
    CommandInfo::URI* uri = commandInfo.add_uris();
    uri->set_value(::uri::from_path(traversalZip));
    uri->set_extract(true);

    Fetcher fetcher(CreateNodeFlags());
    AWAIT_FAILED(
        fetcher.fetch(containerId, commandInfo, sandboxDir, None()));
    EXPECT_FALSE(os::exists(path::join(os::getcwd(), "escaped-zip.txt")));
  }

  // 2. Zip entry with Unix `S_IFLNK` mode (ZipSlip symlink primitive) is
  //    refused before `unzip` runs.
  {
    const string symlinkZip = path::join(archivesDir, "symlink.zip");
    ASSERT_SOME(os::write(
        symlinkZip,
        buildSingleEntryZip("escape_link", "/etc", S_IFLNK | 0777)));

    ContainerID containerId;
    containerId.set_value(id::UUID::random().toString());
    CommandInfo commandInfo;
    CommandInfo::URI* uri = commandInfo.add_uris();
    uri->set_value(::uri::from_path(symlinkZip));
    uri->set_extract(true);

    Fetcher fetcher(CreateNodeFlags());
    AWAIT_FAILED(
        fetcher.fetch(containerId, commandInfo, sandboxDir, None()));
    EXPECT_FALSE(os::exists(path::join(sandboxDir, "escape_link")));
  }

  // 3. `CopyFetcherPlugin` rejects copying a local directory inside
  //    `--fetcher_allowed_local_uri_prefix` when a nested symlink inside it
  //    points outside the allowed prefix.
  {
    const string allowedPrefix = path::join(os::getcwd(), "allowed-local");
    const string bundleDir = path::join(allowedPrefix, "bundle");
    const string outsideSecret = path::join(os::getcwd(), "outside-secret.txt");
    ASSERT_SOME(os::mkdir(bundleDir));
    ASSERT_SOME(os::write(outsideSecret, "top-secret"));
    ASSERT_EQ(0, ::symlink(
        outsideSecret.c_str(),
        path::join(bundleDir, "nested-link").c_str()));

    const Option<string> prevPrefix =
      os::getenv("MEDIOS_FETCHER_ALLOWED_LOCAL_PREFIX");
    os::setenv("MEDIOS_FETCHER_ALLOWED_LOCAL_PREFIX", allowedPrefix);

    medios::uri::CopyFetcherPlugin::Flags copyFlags;
    Try<Owned<medios::uri::Fetcher::Plugin>> copyPlugin =
      medios::uri::CopyFetcherPlugin::create(copyFlags);
    ASSERT_SOME(copyPlugin);

    const string copyDest = path::join(os::getcwd(), "copy-dest");
    Future<Nothing> copied =
      copyPlugin.get()->fetch(medios::uri::file(bundleDir), copyDest);
    AWAIT_FAILED(copied);

    if (prevPrefix.isSome()) {
      os::setenv("MEDIOS_FETCHER_ALLOWED_LOCAL_PREFIX", prevPrefix.get());
    } else {
      os::unsetenv("MEDIOS_FETCHER_ALLOWED_LOCAL_PREFIX");
    }
  }

  // 4. Extracting a valid `.tar` archive into a sandbox that ALREADY contains
  //    a daemon-created persistent-volume symlink pointing outside the sandbox
  //    (e.g. `filesystem/posix` `PosixFilesystemIsolatorProcess::update`)
  //    succeeds and preserves that pre-existing symlink, while an archive
  //    whose entries attempt to traverse or overwrite that symlink is refused.
  {
    const string persistentVolumeDir =
      path::join(os::getcwd(), "external-persistent-volume");
    const string volumeSandbox =
      path::join(os::getcwd(), "persistent-vol-sandbox");
    const string tarBuildDir = path::join(os::getcwd(), "tar-build");
    ASSERT_SOME(os::mkdir(persistentVolumeDir));
    ASSERT_SOME(os::write(
        path::join(persistentVolumeDir, "existing.txt"), "volume-data"));
    ASSERT_SOME(os::mkdir(volumeSandbox));
    ASSERT_SOME(os::mkdir(tarBuildDir));

    const string volumeLink = path::join(volumeSandbox, "pvol");
    ASSERT_EQ(0, ::symlink(persistentVolumeDir.c_str(), volumeLink.c_str()));

    ASSERT_SOME(os::write(path::join(tarBuildDir, "app.txt"), "ordinary-file"));
    const string validTar = path::join(archivesDir, "ordinary.tar");
    ASSERT_SOME(os::shell(
        "tar -C '" + tarBuildDir + "' -cf '" + validTar + "' app.txt 2>&1"));

    ContainerID containerId;
    containerId.set_value(id::UUID::random().toString());
    CommandInfo commandInfo;
    CommandInfo::URI* uri = commandInfo.add_uris();
    uri->set_value(::uri::from_path(validTar));
    uri->set_extract(true);

    Fetcher fetcher(CreateNodeFlags());
    AWAIT_READY(
        fetcher.fetch(containerId, commandInfo, volumeSandbox, None()));

    EXPECT_SOME_EQ(
        "ordinary-file",
        os::read(path::join(volumeSandbox, "app.txt")));
    EXPECT_TRUE(os::stat::islink(volumeLink));
    EXPECT_SOME_EQ(
        "volume-data",
        os::read(path::join(volumeLink, "existing.txt")));

    // An archive that tries to write through `pvol/injected.txt` or contains
    // its own escaping symlink is rejected without deleting `pvol` or writing
    // into `persistentVolumeDir`.
    ASSERT_SOME(os::mkdir(path::join(tarBuildDir, "pvol")));
    ASSERT_SOME(os::write(
        path::join(tarBuildDir, "pvol", "injected.txt"), "evil"));
    const string collidingTar = path::join(archivesDir, "colliding.tar");
    ASSERT_SOME(os::shell(
        "tar -C '" + tarBuildDir + "' -cf '" + collidingTar + "' pvol 2>&1"));

    ContainerID collideContainerId;
    collideContainerId.set_value(id::UUID::random().toString());
    CommandInfo collideCommand;
    CommandInfo::URI* collideUri = collideCommand.add_uris();
    collideUri->set_value(::uri::from_path(collidingTar));
    collideUri->set_extract(true);

    AWAIT_FAILED(fetcher.fetch(
        collideContainerId, collideCommand, volumeSandbox, None()));
    EXPECT_TRUE(os::stat::islink(volumeLink));
    EXPECT_FALSE(
        os::exists(path::join(persistentVolumeDir, "injected.txt")));

    ASSERT_EQ(0, ::symlink(
        "/etc/passwd",
        path::join(tarBuildDir, "evil_link").c_str()));
    const string escapingTar = path::join(archivesDir, "escaping.tar");
    ASSERT_SOME(os::shell(
        "tar -C '" + tarBuildDir + "' -cf '" + escapingTar +
        "' evil_link 2>&1"));

    ContainerID escapeContainerId;
    escapeContainerId.set_value(id::UUID::random().toString());
    CommandInfo escapeCommand;
    CommandInfo::URI* escapeUri = escapeCommand.add_uris();
    escapeUri->set_value(::uri::from_path(escapingTar));
    escapeUri->set_extract(true);

    AWAIT_FAILED(fetcher.fetch(
        escapeContainerId, escapeCommand, volumeSandbox, None()));
    EXPECT_FALSE(os::stat::islink(path::join(volumeSandbox, "evil_link")));
    EXPECT_TRUE(os::stat::islink(volumeLink));
  }
}

} // namespace tests {
} // namespace internal {
} // namespace medios {
