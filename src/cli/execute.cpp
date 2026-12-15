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

#include <cmath>
#include <cstdlib>
#include <iostream>
#include <queue>
#include <set>
#include <vector>

#include <medios/type_utils.hpp>
#include <medios/version.hpp>

#include <medios/v1/attributes.hpp>
#include <medios/v1/medios.hpp>
#include <medios/v1/resources.hpp>
#include <medios/v1/scheduler.hpp>

#include <process/delay.hpp>
#include <process/future.hpp>
#include <process/owned.hpp>
#include <process/protobuf.hpp>

#include <stout/check.hpp>
#include <stout/duration.hpp>
#include <stout/flags.hpp>
#include <stout/foreach.hpp>
#include <stout/hashmap.hpp>
#include <stout/hashset.hpp>
#include <stout/none.hpp>
#include <stout/numify.hpp>
#include <stout/option.hpp>
#include <stout/os.hpp>
#include <stout/stringify.hpp>
#include <stout/strings.hpp>

#include "common/parse.hpp"
#include "common/protobuf_utils.hpp"

#include "internal/devolve.hpp"

#include "logging/logging.hpp"

#include "v1/parse.hpp"

using std::cerr;
using std::cout;
using std::endl;
using std::queue;
using std::string;
using std::vector;

using google::protobuf::RepeatedPtrField;

using medios::internal::devolve;

using medios::v1::NodeID;
using medios::v1::CapabilityInfo;
using medios::v1::CheckInfo;
using medios::v1::CheckStatusInfo;
using medios::v1::CommandInfo;
using medios::v1::ContainerInfo;
using medios::v1::Credential;
using medios::v1::Environment;
using medios::v1::ExecutorInfo;
using medios::v1::FrameworkID;
using medios::v1::FrameworkInfo;
using medios::v1::Image;
using medios::v1::Label;
using medios::v1::Labels;
using medios::v1::Offer;
using medios::v1::Resource;
using medios::v1::Resources;
using medios::v1::RLimitInfo;
using medios::v1::TaskGroupInfo;
using medios::v1::TaskID;
using medios::v1::TaskInfo;
using medios::v1::TaskState;
using medios::v1::TaskStatus;
using medios::v1::Volume;

using medios::v1::scheduler::APIResult;
using medios::v1::scheduler::Call;
using medios::v1::scheduler::Event;
using medios::v1::scheduler::Medios;

using process::Future;
using process::Owned;


class Flags : public virtual flags::FlagsBase
{
public:
  Flags()
  {
    add(&Flags::controller,
        "controller",
        "Medios controller (e.g., IP:PORT).");

    add(&Flags::task,
        "task",
        "The value could be a JSON-formatted string of `TaskInfo` or a\n"
        "file path containing the JSON-formatted `TaskInfo`. Path must\n"
        "be of the form `file:///path/to/file` or `/path/to/file`.\n"
        "\n"
        "See the `TaskInfo` message in `medios.proto` for the expected\n"
        "format. NOTE: `node_id` need not to be set.\n"
        "\n"
        "Example:\n"
        "{\n"
        "  \"name\": \"Name of the task\",\n"
        "  \"task_id\": {\"value\" : \"Id of the task\"},\n"
        "  \"node_id\": {\"value\" : \"\"},\n"
        "  \"resources\": [\n"
        "    {\n"
        "      \"name\": \"cpus\",\n"
        "      \"type\": \"SCALAR\",\n"
        "      \"scalar\": {\n"
        "        \"value\": 0.1\n"
        "      }\n"
        "    },\n"
        "    {\n"
        "      \"name\": \"mem\",\n"
        "      \"type\": \"SCALAR\",\n"
        "      \"scalar\": {\n"
        "        \"value\": 32\n"
        "      }\n"
        "    }\n"
        "  ],\n"
        "  \"command\": {\n"
        "    \"value\": \"sleep 1000\"\n"
        "  }\n"
        "}");

    add(&Flags::task_group,
        "task_group",
        "The value could be a JSON-formatted string of `TaskGroupInfo` or a\n"
        "file path containing the JSON-formatted `TaskGroupInfo`. Path must\n"
        "be of the form `file:///path/to/file` or `/path/to/file`.\n"
        "\n"
        "See the `TaskGroupInfo` message in `medios.proto` for the expected\n"
        "format. NOTE: `node_id` need not to be set.\n"
        "\n"
        "Example:\n"
        "{\n"
        "  \"tasks\":\n"
        "     [\n"
        "        {\n"
        "         \"name\": \"Name of the task\",\n"
        "         \"task_id\": {\"value\" : \"Id of the task\"},\n"
        "         \"node_id\": {\"value\" : \"\"},\n"
        "         \"resources\": [{\n"
        "            \"name\": \"cpus\",\n"
        "            \"type\": \"SCALAR\",\n"
        "            \"scalar\": {\n"
        "                \"value\": 0.1\n"
        "             }\n"
        "           },\n"
        "           {\n"
        "            \"name\": \"mem\",\n"
        "            \"type\": \"SCALAR\",\n"
        "            \"scalar\": {\n"
        "                \"value\": 32\n"
        "             }\n"
        "          }],\n"
        "         \"command\": {\n"
        "            \"value\": \"sleep 1000\"\n"
        "           }\n"
        "       }\n"
        "     ]\n"
        "}");

    add(&Flags::name,
        "name",
        "Name for the command.");

    add(&Flags::shell,
        "shell",
        "Determine the command is a shell or not. If not, 'command' will be\n"
        "treated as executable value and arguments (TODO).",
        true);

    // TODO(alexr): Once MESOS-4882 lands, elaborate on what `command` can
    // mean: an executable, a shell command, an entrypoint for a container.
    add(&Flags::command,
        "command",
        "Command to launch.");

    add(&Flags::environment,
        "env",
        "Shell command environment variables.\n"
        "The value could be a JSON formatted string of environment variables\n"
        "(i.e., {\"name1\": \"value1\"}) or a file path containing the JSON\n"
        "formatted environment variables. Path should be of the form\n"
        "'file:///path/to/file'.");

    add(&Flags::resources,
        "resources",
        "Resources for the command.",
        "cpus:1;mem:128");

    add(&Flags::external_resources,
        "external_resources",
        "Semicolon-separated external pool scalar resources per task\n"
        "(e.g., `llm_slots:1;llm_credits:100` or `provider_x/credits:50`).\n"
        "Automatically enables EXTERNAL_RESOURCES and configures\n"
        "offer_filters so the controller co-offers compatible compute and\n"
        "external pools in one OFFERS event.");

    add(&Flags::task_count,
        "task_count",
        "Number of task instances to launch and wait for completion.",
        1u);

    add(&Flags::offer_wait_timeout,
        "offer_wait_timeout",
        "Optional timeout before exiting non-zero if all tasks have not\n"
        "been launched (e.g., `10secs`).");

    add(&Flags::checkpoint,
        "checkpoint",
        "Enable checkpointing for the framework.",
        false);

    add(&Flags::framework_capabilities,
        "framework_capabilities",
        "Comma-separated list of optional framework capabilities to enable.\n"
        "RESERVATION_REFINEMENT and TASK_KILLING_STATE are always enabled.\n"
        "PARTITION_AWARE is enabled unless --no-partition-aware is specified.");

    add(&Flags::containerizer,
        "containerizer",
        "Containerizer to be used.",
        "medios");

    add(&Flags::effective_capabilities,
        "effective_capabilities",
        "JSON representation of effective system capabilities that should be\n"
        "granted to the command.\n"
        "\n"
        "Example:\n"
        "{\n"
        "   \"capabilities\": [\n"
        "       \"NET_RAW\",\n"
        "       \"SYS_ADMIN\"\n"
        "     ]\n"
        "}");

    add(&Flags::bounding_capabilities,
        "bounding_capabilities",
        "JSON representation of system capabilities bounding set that should\n"
        "be applied to the command.\n"
        "\n"
        "Example:\n"
        "{\n"
        "   \"capabilities\": [\n"
        "       \"NET_RAW\",\n"
        "       \"SYS_ADMIN\"\n"
        "     ]\n"
        "}");

    add(&Flags::rlimits,
        "rlimits",
        "JSON representation of resource limits for the command. For\n"
        "example, the following sets the limit for CPU time to be one\n"
        "second, and the size of created files to be unlimited:\n"
        "{\n"
        "  \"rlimits\": [\n"
        "    {\n"
        "      \"type\":\"RLMT_CPU\",\n"
        "      \"soft\":\"1\",\n"
        "      \"hard\":\"1\"\n"
        "    },\n"
        "    {\n"
        "      \"type\":\"RLMT_FSIZE\"\n"
        "    }\n"
        "  ]\n"
        "}");

    add(&Flags::role,
        "role",
        "Role to use when registering.",
        "*");

    add(&Flags::kill_after,
        "kill_after",
        "Specifies a delay after which the task is killed\n"
        "(e.g., 10secs, 2mins, etc).");

    add(&Flags::networks,
        "networks",
        "Comma-separated list of networks that the container will join,\n"
        "e.g., `net1,net2`.");

    add(&Flags::constraints,
        "constraints",
        "Only launch on nodes whose attributes satisfy these constraints.\n"
        "Semicolon-separated `name:value` pairs matched against the node's\n"
        "text attributes, e.g. `os:linux;rack:r1`. An offer must satisfy\n"
        "every constraint, in addition to the resource requirements, to be\n"
        "accepted. Exact text match only.");

    add(&Flags::principal,
        "principal",
        "The principal to use for framework authentication.");

    add(&Flags::secret,
        "secret",
        "The secret to use for framework authentication.");

    add(&Flags::volumes,
        "volumes",
        "The value could be a JSON-formatted string of volumes or a\n"
        "file path containing the JSON-formatted volumes. Path must\n"
        "be of the form `file:///path/to/file` or `/path/to/file`.\n"
        "\n"
        "See the `Volume` message in `medios.proto` for the expected format.\n"
        "\n"
        "Example:\n"
        "[\n"
        "  {\n"
        "    \"container_path\":\"/path/to/container\",\n"
        "    \"mode\":\"RW\",\n"
        "    \"host_path\":\"/path/on/host\"\n"
        "  }\n"
        "]");

    add(&Flags::content_type,
        "content_type",
        "The content type to use for scheduler protocol messages. 'json'\n"
        "and 'protobuf' are valid choices.",
        "protobuf");

    add(&Flags::tty,
        "tty",
        "Attach a TTY to the task being launched",
        false);

    add(&Flags::partition_aware,
        "partition_aware",
        "Enable partition-awareness for the framework.",
        true);

    add(&Flags::version,
        "version",
        "Show version and exit.",
        false);
  }

  string controller;
  Option<string> name;
  Option<TaskInfo> task;
  Option<TaskGroupInfo> task_group;
  bool shell;
  Option<string> command;
  Option<hashmap<string, string>> environment;
  string resources;
  Option<string> external_resources;
  size_t task_count;
  Option<Duration> offer_wait_timeout;
  bool checkpoint;
  Option<std::set<string>> framework_capabilities;
  Option<JSON::Array> volumes;
  string containerizer;
  Option<CapabilityInfo> effective_capabilities;
  Option<CapabilityInfo> bounding_capabilities;
  Option<RLimitInfo> rlimits;
  string role;
  Option<Duration> kill_after;
  Option<string> networks;
  Option<string> constraints;
  Option<string> principal;
  Option<string> secret;
  string content_type;
  bool partition_aware;
  bool tty;
  bool version;
};


struct ExternalResourceSpec
{
  string rawSelector;
  Option<string> providerName;
  string resourceName;
  double scalarValue = 0.0;
};


Try<vector<ExternalResourceSpec>> parseExternalResourceSpecs(const string& raw)
{
  vector<ExternalResourceSpec> specs;
  foreach (const string& rawEntry, strings::tokenize(raw, ";")) {
    const string entry = strings::trim(rawEntry);
    if (entry.empty()) {
      continue;
    }

    const vector<string> kv = strings::split(entry, ":", 2);
    if (kv.size() != 2) {
      return Error(
          "Invalid --external_resources entry '" + entry +
          "'; expected [<provider_name>/]<resource_name>:<scalar>");
    }

    const string selector = strings::trim(kv[0]);
    const string valStr = strings::trim(kv[1]);
    if (selector.empty()) {
      return Error("Empty resource selector in '" + entry + "'");
    }

    Try<double> parsedVal = numify<double>(valStr);
    if (parsedVal.isError() ||
        !std::isfinite(parsedVal.get()) ||
        parsedVal.get() <= 0.0) {
      return Error(
          "Invalid positive scalar amount '" + valStr + "' in '" + entry + "'");
    }

    ExternalResourceSpec spec;
    spec.rawSelector = selector;
    spec.scalarValue = parsedVal.get();

    const size_t slash = selector.find('/');
    if (slash != string::npos) {
      const string prov = selector.substr(0, slash);
      const string res = selector.substr(slash + 1);
      if (prov.empty() || res.empty() || res.find('/') != string::npos) {
        return Error(
            "Invalid provider-qualified selector '" + selector +
            "'; expected <provider_name>/<resource_name>");
      }
      spec.providerName = prov;
      spec.resourceName = res;
    } else {
      spec.resourceName = selector;
    }

    specs.push_back(std::move(spec));
  }

  if (specs.empty()) {
    return Error("No resources found in --external_resources '" + raw + "'");
  }

  return specs;
}


class CommandScheduler : public process::Process<CommandScheduler>
{
public:
  CommandScheduler(
      const FrameworkInfo& _frameworkInfo,
      const string& _controller,
      medios::ContentType _contentType,
      const Option<Duration>& _killAfter,
      const Option<Duration>& _offerWaitTimeout,
      const Option<Credential>& _credential,
      const Option<TaskInfo>& _task,
      const Option<TaskGroupInfo>& _taskGroup,
      const vector<ExternalResourceSpec>& _externalResources,
      size_t _taskCount,
      const Option<string>& _networks,
      const std::vector<std::pair<std::string, std::string>>& _constraints)
    : state(DISCONNECTED),
      frameworkInfo(_frameworkInfo),
      controller(_controller),
      contentType(_contentType),
      killAfter(_killAfter),
      offerWaitTimeout(_offerWaitTimeout),
      credential(_credential),
      task(_task),
      taskGroup(_taskGroup),
      externalResources(_externalResources),
      taskCount(_taskCount),
      networks(_networks),
      constraints(_constraints),
      submittedTaskCount(0),
      suppressed(false),
      terminatedTaskCount(0) {}

  ~CommandScheduler() override {}

protected:
  void initialize() override
  {
    // We initialize the library here to ensure that callbacks are only invoked
    // after the process has spawned.
    medios.reset(new Medios(
      controller,
      contentType,
      process::defer(self(), &Self::connected),
      process::defer(self(), &Self::disconnected),
      process::defer(self(), &Self::received, lambda::_1),
      credential));

    if (offerWaitTimeout.isSome()) {
      process::delay(
          offerWaitTimeout.get(), self(), &Self::onOfferWaitTimeout);
    }
  }

  void onOfferWaitTimeout()
  {
    if (submittedTaskCount < taskCount) {
      cerr << "Timed out waiting for offers after launching "
           << submittedTaskCount << "/" << taskCount << " task(s)" << endl;
      sendTeardown();
      std::exit(EXIT_FAILURE);
    }
  }

  void sendTeardown()
  {
    if (state == SUBSCRIBED && frameworkInfo.has_id()) {
      Call call;
      call.set_type(Call::TEARDOWN);
      call.mutable_framework_id()->CopyFrom(frameworkInfo.id());
      medios->send(call);
    }
  }

  // How long `execute` waits for the controller to answer TEARDOWN once every
  // task is terminal. Default, not measured: a controller on the same network
  // answers in milliseconds, and the bound keeps an unreachable controller from
  // holding `execute` open after its tasks have finished.
  static constexpr Duration TEARDOWN_ANSWER_TIMEOUT = Seconds(10);

  // Sends TEARDOWN and terminates this process once the controller has
  // answered it. `send()` only queues a call, and `main()` exits as soon as
  // this process terminates, so terminating before the answer can drop the
  // queued ACKNOWLEDGE and TEARDOWN. ACKNOWLEDGE and TEARDOWN share the
  // library's non-subscribe connection, so an answer to TEARDOWN means an
  // ACKNOWLEDGE sent before it has reached the controller.
  void teardownAndTerminate()
  {
    if (state != SUBSCRIBED || !frameworkInfo.has_id()) {
      terminate(self());
      return;
    }

    Call call;
    call.set_type(Call::TEARDOWN);
    call.mutable_framework_id()->CopyFrom(frameworkInfo.id());

    medios->call(call)
      .onAny(process::defer(self(), &Self::teardownAnswered, lambda::_1));
    process::delay(TEARDOWN_ANSWER_TIMEOUT, self(), &Self::teardownUnanswered);
  }

  void teardownAnswered(const Future<APIResult>& result)
  {
    if (!result.isReady()) {
      cerr << "TEARDOWN was not delivered to the controller: "
           << (result.isFailed() ? result.failure() : "discarded") << endl;
    } else if (result->status_code() / 100 != 2) {
      cerr << "Controller refused TEARDOWN with HTTP status "
           << result->status_code() << endl;
    }
    terminate(self());
  }

  void teardownUnanswered()
  {
    cerr << "Controller did not answer TEARDOWN within "
         << TEARDOWN_ANSWER_TIMEOUT << "; exiting without its answer" << endl;
    terminate(self());
  }

  void connected()
  {
    state = CONNECTED;

    doReliableRegistration();
  }

  void disconnected()
  {
    state = DISCONNECTED;
  }

  void doReliableRegistration()
  {
    if (state == SUBSCRIBED || state == DISCONNECTED) {
      return;
    }

    Call call;
    call.set_type(Call::SUBSCRIBE);

    if (frameworkInfo.has_id()) {
      call.mutable_framework_id()->CopyFrom(frameworkInfo.id());
    }

    Call::Subscribe* subscribe = call.mutable_subscribe();
    subscribe->mutable_framework_info()->CopyFrom(frameworkInfo);

    medios->send(call);

    process::delay(Seconds(1), self(), &Self::doReliableRegistration);
  }

  void killTask(const TaskID& taskId, const NodeID& nodeId)
  {
    cout << "Asked to kill task '" << taskId
         << "' on node '" << nodeId << "'" << endl;

    Call call;
    call.set_type(Call::KILL);

    CHECK(frameworkInfo.has_id());
    call.mutable_framework_id()->CopyFrom(frameworkInfo.id());

    Call::Kill* kill = call.mutable_kill();
    kill->mutable_task_id()->CopyFrom(taskId);
    kill->mutable_node_id()->CopyFrom(nodeId);

    medios->send(call);
  }

  // True if the offering node's text attributes satisfy every --constraints
  // entry. An empty constraint set matches any node.
  bool offerSatisfiesConstraints(const Offer& offer) const
  {
    foreach (const auto& constraint, constraints) {
      bool matched = false;
      foreach (const medios::v1::Attribute& attribute, offer.attributes()) {
        if (attribute.name() == constraint.first &&
            attribute.type() == medios::v1::Value::TEXT &&
            attribute.text().value() == constraint.second) {
          matched = true;
          break;
        }
      }

      if (!matched) {
        return false;
      }
    }

    return true;
  }

  void offers(const vector<Offer>& offers)
  {
    CHECK_EQ(SUBSCRIBED, state);

    CHECK_NE(task.isSome(), taskGroup.isSome())
      << "Either task or task group should be set but not both";

    const string targetRole = frameworkInfo.roles_size() > 0
      ? frameworkInfo.roles(0)
      : frameworkInfo.role();

    auto findRoleResources = [&targetRole](
                                 const Resources& availableUnallocated,
                                 const Resources& requiredUnreserved)
      -> Option<Resources> {
      if (targetRole == "*") {
        return availableUnallocated.find(requiredUnreserved);
      }

      Resource::ReservationInfo reservation;
      reservation.set_type(Resource::ReservationInfo::STATIC);
      reservation.set_role(targetRole);
      Option<Resources> reservedMatch = availableUnallocated.find(
          requiredUnreserved.pushReservation(reservation));
      if (reservedMatch.isSome()) {
        return reservedMatch;
      }

      return availableUnallocated.find(requiredUnreserved);
    };

    // Stateless single-event co-offer pairing (`P2`): inspect only `offers`
    // in this single Event::OFFERS without retaining offers across events.
    if (!externalResources.empty()) {
      CHECK_SOME(task);

      auto offerMatchesProviderName = [](const Offer& extOffer,
                                         const Option<string>& providerName) {
        if (providerName.isNone()) {
          return true;
        }
        foreach (const medios::v1::Attribute& attr, extOffer.attributes()) {
          if (attr.name() == "medios.erp.provider_name" &&
              attr.type() == medios::v1::Value::TEXT &&
              attr.text().value() == providerName.get()) {
            return true;
          }
        }
        return false;
      };

      auto extOfferMatchesNode = [](const Offer& extOffer,
                                    const Offer& nodeOffer) {
        const medios::v1::Attributes nodeAttrs(nodeOffer.attributes());
        foreach (const medios::v1::Attribute& reqAttr, extOffer.attributes()) {
          if (strings::startsWith(reqAttr.name(), "medios.erp.")) {
            continue;
          }
          if (!nodeAttrs.contains(reqAttr)) {
            return false;
          }
        }
        return true;
      };

      vector<const Offer*> nodeOffers;
      vector<const Offer*> extOffers;
      hashmap<medios::v1::OfferID, Resources> remainingByExtOffer;

      foreach (const Offer& offer, offers) {
        if (offer.has_node_id()) {
          nodeOffers.push_back(&offer);
        } else {
          extOffers.push_back(&offer);
          remainingByExtOffer[offer.id()] = Resources(offer.resources());
        }
      }

      hashset<medios::v1::OfferID> consumedOfferIds;
      const Resources requiredNode = Resources(task->resources());

      foreach (const Offer* nodeOffer, nodeOffers) {
        if (submittedTaskCount >= taskCount) {
          break;
        }
        if (!offerSatisfiesConstraints(*nodeOffer)) {
          continue;
        }

        Resources nodeUnalloc = nodeOffer->resources();
        nodeUnalloc.unallocate();

        Option<Resources> carvedNodeUnalloc =
          findRoleResources(nodeUnalloc, requiredNode);
        if (carvedNodeUnalloc.isNone()) {
          continue;
        }

        // Carve external slices preserving each Resource's `provider_id` and
        // `allocation_info`, matching `medios.erp.provider_name` when
        // `<provider_name>/<resource_name>` was specified.
        hashmap<medios::v1::OfferID, Resources> stagedExtRemaining =
          remainingByExtOffer;
        vector<medios::v1::OfferID> selectedExtOfferIds;
        hashset<medios::v1::OfferID> selectedExtOfferSet;
        Resources carvedExtAlloc;
        bool extSatisfied = true;

        foreach (const ExternalResourceSpec& reqSpec, externalResources) {
          bool matched = false;
          foreach (const Offer* extOffer, extOffers) {
            if (consumedOfferIds.contains(extOffer->id()) ||
                !offerMatchesProviderName(*extOffer, reqSpec.providerName) ||
                !extOfferMatchesNode(*extOffer, *nodeOffer)) {
              continue;
            }
            const Resources& poolRem = stagedExtRemaining.at(extOffer->id());
            foreach (const Resource& cand, poolRem) {
              if (cand.name() == reqSpec.resourceName &&
                  cand.type() == medios::v1::Value::SCALAR &&
                  cand.scalar().value() + 1e-9 >= reqSpec.scalarValue) {
                Resource slice = cand;
                slice.mutable_scalar()->set_value(reqSpec.scalarValue);
                carvedExtAlloc += slice;
                stagedExtRemaining[extOffer->id()] -= slice;
                if (!selectedExtOfferSet.contains(extOffer->id())) {
                  selectedExtOfferSet.insert(extOffer->id());
                  selectedExtOfferIds.push_back(extOffer->id());
                }
                matched = true;
                break;
              }
            }
            if (matched) {
              break;
            }
          }
          if (!matched) {
            extSatisfied = false;
            break;
          }
        }

        if (!extSatisfied) {
          continue;
        }

        Resources carvedNodeAlloc = carvedNodeUnalloc.get();
        if (nodeOffer->has_allocation_info()) {
          carvedNodeAlloc.allocate(nodeOffer->allocation_info().role());
        }

        remainingByExtOffer = std::move(stagedExtRemaining);

        const size_t idx = ++submittedTaskCount;
        TaskInfo launchTask = task.get();
        if (taskCount > 1) {
          const string indexedId =
            task->task_id().value() + "-" + stringify(idx);
          launchTask.set_name(indexedId);
          launchTask.mutable_task_id()->set_value(indexedId);
        }
        launchTask.mutable_node_id()->CopyFrom(nodeOffer->node_id());

        Resources fullTaskResources = carvedNodeAlloc + carvedExtAlloc;
        launchTask.mutable_resources()->CopyFrom(
            static_cast<const RepeatedPtrField<Resource>&>(fullTaskResources));

        Call call;
        call.set_type(Call::ACCEPT);
        call.mutable_framework_id()->CopyFrom(frameworkInfo.id());
        Call::Accept* accept = call.mutable_accept();
        accept->add_offer_ids()->CopyFrom(nodeOffer->id());
        consumedOfferIds.insert(nodeOffer->id());

        foreach (const medios::v1::OfferID& extId, selectedExtOfferIds) {
          accept->add_offer_ids()->CopyFrom(extId);
          consumedOfferIds.insert(extId);
        }

        Offer::Operation* operation = accept->add_operations();
        operation->set_type(Offer::Operation::LAUNCH);
        operation->mutable_launch()->add_task_infos()->CopyFrom(launchTask);
        accept->mutable_filters()->set_refuse_seconds(0);

        medios->send(call);

        cout << "Submitted task '" << launchTask.name() << "' to node '"
             << nodeOffer->node_id() << "'" << endl;
      }

      vector<medios::v1::OfferID> toDecline;
      foreach (const Offer& offer, offers) {
        if (!consumedOfferIds.contains(offer.id())) {
          toDecline.push_back(offer.id());
        }
      }

      if (!toDecline.empty()) {
        Call declineCall;
        declineCall.set_type(Call::DECLINE);
        declineCall.mutable_framework_id()->CopyFrom(frameworkInfo.id());
        foreach (const medios::v1::OfferID& id, toDecline) {
          declineCall.mutable_decline()->add_offer_ids()->CopyFrom(id);
        }
        if (submittedTaskCount < taskCount) {
          declineCall.mutable_decline()->mutable_filters()->set_refuse_seconds(
              0);
        }
        medios->send(declineCall);
      }

      if (submittedTaskCount >= taskCount && !suppressed) {
        Call suppressCall;
        suppressCall.set_type(Call::SUPPRESS);
        suppressCall.mutable_framework_id()->CopyFrom(frameworkInfo.id());
        medios->send(suppressCall);
        suppressed = true;
      }
      return;
    }

    foreach (const Offer& offer, offers) {
      if (!offer.has_node_id()) {
        Call declineExt;
        declineExt.set_type(Call::DECLINE);
        declineExt.mutable_framework_id()->CopyFrom(frameworkInfo.id());
        declineExt.mutable_decline()->add_offer_ids()->CopyFrom(offer.id());
        medios->send(declineExt);
        continue;
      }

      // Strip the allocation from the offer since we use a single role.
      Resources offered = offer.resources();
      offered.unallocate();

      Resources requiredResources;
      if (task.isSome()) {
        requiredResources = Resources(task->resources());
      } else {
        foreach (const TaskInfo& _task, taskGroup->tasks()) {
          requiredResources += Resources(_task.resources());
        }
      }

      if (submittedTaskCount < taskCount &&
          offerSatisfiesConstraints(offer) &&
          offered.toUnreserved().contains(requiredResources)) {
        TaskInfo _task;
        TaskGroupInfo _taskGroup;
        const size_t idx = ++submittedTaskCount;

        if (task.isSome()) {
          _task = task.get();
          if (taskCount > 1) {
            const string indexedId =
              task->task_id().value() + "-" + stringify(idx);
            _task.set_name(indexedId);
            _task.mutable_task_id()->set_value(indexedId);
          }
          _task.mutable_node_id()->MergeFrom(offer.node_id());

          Option<Resources> resources =
            findRoleResources(offered, Resources(_task.resources()));
          CHECK_SOME(resources);

          _task.mutable_resources()->CopyFrom(resources.get());
        } else {
          foreach (TaskInfo groupMember, taskGroup->tasks()) {
            groupMember.mutable_node_id()->MergeFrom(offer.node_id());

            Option<Resources> resources =
              findRoleResources(offered, Resources(groupMember.resources()));
            CHECK_SOME(resources);

            groupMember.mutable_resources()->CopyFrom(resources.get());
            _taskGroup.add_tasks()->CopyFrom(groupMember);
          }
        }

        Call call;
        call.set_type(Call::ACCEPT);

        CHECK(frameworkInfo.has_id());
        call.mutable_framework_id()->CopyFrom(frameworkInfo.id());

        Call::Accept* accept = call.mutable_accept();
        accept->add_offer_ids()->CopyFrom(offer.id());

        Offer::Operation* operation = accept->add_operations();

        if (task.isSome()) {
          operation->set_type(Offer::Operation::LAUNCH);
          operation->mutable_launch()->add_task_infos()->CopyFrom(_task);
        } else {
          operation->set_type(Offer::Operation::LAUNCH_GROUP);

          ExecutorInfo* executorInfo =
            operation->mutable_launch_group()->mutable_executor();

          executorInfo->set_type(ExecutorInfo::DEFAULT);
          executorInfo->mutable_executor_id()->set_value("default-executor");

          executorInfo->mutable_framework_id()->CopyFrom(frameworkInfo.id());
          executorInfo->mutable_resources()->CopyFrom(
              Resources::parse("cpus:0.1;mem:32;disk:32").get());

          if (networks.isSome() && !networks->empty()) {
            ContainerInfo* containerInfo = executorInfo->mutable_container();
            containerInfo->set_type(ContainerInfo::MEDIOS);

            foreach (const string& network,
                     strings::tokenize(networks.get(), ",")) {
              containerInfo->add_network_infos()->set_name(network);
            }
          }

          operation->mutable_launch_group()->mutable_task_group()->CopyFrom(
              _taskGroup);
        }

        if (submittedTaskCount < taskCount) {
          accept->mutable_filters()->set_refuse_seconds(0);
        }

        medios->send(call);

        if (task.isSome()) {
          cout << "Submitted task '" << _task.name() << "' to node '"
               << offer.node_id() << "'" << endl;
        } else {
          vector<TaskID> taskIds;
          foreach (const TaskInfo& groupMember, taskGroup->tasks()) {
            taskIds.push_back(groupMember.task_id());
          }
          cout << "Submitted task group with tasks " << taskIds
               << " to node '" << offer.node_id() << "'" << endl;
        }

        if (submittedTaskCount >= taskCount && !suppressed) {
          Call suppressCall;
          suppressCall.set_type(Call::SUPPRESS);
          suppressCall.mutable_framework_id()->CopyFrom(frameworkInfo.id());
          medios->send(suppressCall);
          suppressed = true;
        }
      } else {
        Call call;
        call.set_type(Call::DECLINE);

        CHECK(frameworkInfo.has_id());
        call.mutable_framework_id()->CopyFrom(frameworkInfo.id());

        Call::Decline* decline = call.mutable_decline();
        decline->add_offer_ids()->CopyFrom(offer.id());
        if (submittedTaskCount < taskCount) {
          decline->mutable_filters()->set_refuse_seconds(0);
        }

        medios->send(call);

        if (submittedTaskCount >= taskCount && !suppressed) {
          call.Clear();
          call.set_type(Call::SUPPRESS);
          call.mutable_framework_id()->CopyFrom(frameworkInfo.id());
          medios->send(call);
          suppressed = true;
        }
      }
    }
  }

  void received(queue<Event> events)
  {
    while (!events.empty()) {
      Event event = events.front();
      events.pop();

      switch (event.type()) {
        case Event::SUBSCRIBED: {
          frameworkInfo.mutable_id()->
            CopyFrom(event.subscribed().framework_id());

          state = SUBSCRIBED;

          cout << "Subscribed with ID " << frameworkInfo.id() << endl;
          break;
        }

        case Event::OFFERS: {
          offers(google::protobuf::convert(event.offers().offers()));
          break;
        }

        case Event::UPDATE: {
          update(event.update().status());
          break;
        }

        case Event::ERROR: {
          EXIT(EXIT_FAILURE)
            << "Received an ERROR event: " << event.error().message();

          break;
        }

        case Event::HEARTBEAT:
        case Event::INVERSE_OFFERS:
        case Event::FAILURE:
        case Event::RESCIND:
        case Event::RESCIND_INVERSE_OFFER:
        case Event::UPDATE_OPERATION_STATUS:
        case Event::MESSAGE: {
          break;
        }

        case Event::UNKNOWN: {
          LOG(WARNING) << "Received an UNKNOWN event and ignored";
          break;
        }
      }
    }
  }

  void update(const TaskStatus& status)
  {
    CHECK_EQ(SUBSCRIBED, state);

    cout << "Received status update " << status.state()
         << " for task '" << status.task_id() << "'" << endl;

    if (status.has_message()) {
      cout << "  message: '" << status.message() << "'" << endl;
    }
    if (status.has_source()) {
      cout << "  source: " << TaskStatus::Source_Name(status.source()) << endl;
    }
    if (status.has_reason()) {
      cout << "  reason: " << TaskStatus::Reason_Name(status.reason()) << endl;
    }
    if (status.has_healthy()) {
      cout << "  healthy?: " << status.healthy() << endl;
    }
    if (status.has_check_status()) {
      cout << "  check status: " << status.check_status() << endl;
    }
    if (status.has_limitation() && !status.limitation().resources().empty()) {
      cout << "  resource limit violation: "
           << status.limitation().resources() << endl;
    }

    if (status.has_uuid()) {
      Call call;
      call.set_type(Call::ACKNOWLEDGE);

      CHECK(frameworkInfo.has_id());
      call.mutable_framework_id()->CopyFrom(frameworkInfo.id());

      Call::Acknowledge* acknowledge = call.mutable_acknowledge();
      acknowledge->mutable_node_id()->CopyFrom(status.node_id());
      acknowledge->mutable_task_id()->CopyFrom(status.task_id());
      acknowledge->set_uuid(status.uuid());

      medios->send(call);
    }

    // If a task kill delay has been specified, schedule task kill.
    if (killAfter.isSome() && TaskState::TASK_RUNNING == status.state()) {
      delay(killAfter.get(),
            self(),
            &Self::killTask,
            status.task_id(),
            status.node_id());
    }

    if (medios::internal::protobuf::isTerminalState(devolve(status).state())) {
      CHECK_NE(task.isSome(), taskGroup.isSome())
        << "Either task or task group should be set but not both";

      if (terminatedTasks.contains(status.task_id())) {
        return;
      }

      terminatedTasks.insert(status.task_id());
      terminatedTaskCount++;

      if (task.isSome()) {
        if (static_cast<size_t>(terminatedTaskCount) >= taskCount) {
          teardownAndTerminate();
        }
      } else {
        if (terminatedTaskCount == taskGroup->tasks().size()) {
          teardownAndTerminate();
        }
      }
    }
  }

private:
  enum State
  {
    DISCONNECTED,
    CONNECTED,
    SUBSCRIBED
  } state;

  FrameworkInfo frameworkInfo;
  const string controller;
  medios::ContentType contentType;
  const Option<Duration> killAfter;
  const Option<Duration> offerWaitTimeout;
  const Option<Credential> credential;
  const Option<TaskInfo> task;
  const Option<TaskGroupInfo> taskGroup;
  const vector<ExternalResourceSpec> externalResources;
  const size_t taskCount;
  const Option<string> networks;
  const std::vector<std::pair<std::string, std::string>> constraints;
  size_t submittedTaskCount;
  bool suppressed;
  int terminatedTaskCount;
  hashset<TaskID> terminatedTasks;
  Owned<Medios> medios;
};


// TODO(jojy): Consider breaking down the method for each 'containerizer'.
static Result<ContainerInfo> getContainerInfo(
    const string& containerizer,
    const Option<vector<Volume>>& volumes,
    const Option<string>& networks,
    const Option<CapabilityInfo>& effective_capabilities,
    const Option<CapabilityInfo>& bounding_capabilities,
    const Option<RLimitInfo>& rlimits,
    const bool tty)
{
  if (containerizer.empty()) {
    return None();
  }

  ContainerInfo containerInfo;

  if (volumes.isSome()) {
    foreach (const Volume& volume, volumes.get()) {
      containerInfo.add_volumes()->CopyFrom(volume);
    }
  }

  if (containerizer == "medios") {
    if (!tty &&
        effective_capabilities.isNone() &&
        bounding_capabilities.isNone() &&
        rlimits.isNone() &&
        (networks.isNone() || networks->empty()) &&
        (volumes.isNone() || volumes->empty())) {
      return None();
    }

    containerInfo.set_type(ContainerInfo::MEDIOS);

    if (networks.isSome() && !networks->empty()) {
      foreach (const string& network,
               strings::tokenize(networks.get(), ",")) {
        containerInfo.add_network_infos()->set_name(network);
      }
    }

    if (effective_capabilities.isSome()) {
      containerInfo
        .mutable_linux_info()
        ->mutable_effective_capabilities()
        ->CopyFrom(effective_capabilities.get());
    }

    if (bounding_capabilities.isSome()) {
      containerInfo
        .mutable_linux_info()
        ->mutable_bounding_capabilities()
        ->CopyFrom(bounding_capabilities.get());
    }

    if (rlimits.isSome()) {
      containerInfo.mutable_rlimit_info()->CopyFrom(rlimits.get());
    }

    if (tty) {
      containerInfo.mutable_tty_info();
    }

    return containerInfo;
  }

  return Error("Unsupported containerizer: " + containerizer);
}


int main(int argc, char** argv)
{
  Flags flags;
  medios::ContentType contentType = medios::ContentType::PROTOBUF;

  // Load flags from command line only.
  Try<flags::Warnings> load = flags.load(None(), argc, argv);

  // TODO(marco): this should be encapsulated entirely into the
  // FlagsBase API - possibly with a 'guard' that prevents FlagsBase
  // from calling ::exit(EXIT_FAILURE) after calling usage() (which
  // would be the default behavior); see MESOS-2766.
  if (flags.help) {
    cout << flags.usage() << endl;
    return EXIT_SUCCESS;
  }

  if (flags.version) {
    cout << "medios-execute " << MEDIOS_VERSION << endl;
    return EXIT_SUCCESS;
  }

  if (load.isError()) {
    cerr << flags.usage(load.error()) << endl;
    return EXIT_FAILURE;
  }

  medios::internal::logging::initialize(argv[0], false);

  // Log any flag warnings.
  foreach (const flags::Warning& warning, load->warnings) {
    LOG(WARNING) << warning.message;
  }

  if (flags.task.isSome() && flags.task_group.isSome()) {
    EXIT(EXIT_FAILURE) << flags.usage(
        "Either task or task group should be set but not both."
        " Provide either '--task' OR '--task_group'");
  } else if (flags.task.isNone() && flags.task_group.isNone()) {
    if (flags.name.isNone()) {
      EXIT(EXIT_FAILURE) << flags.usage("Missing required option --name");
    }

    if (flags.shell && flags.command.isNone()) {
      EXIT(EXIT_FAILURE) << flags.usage("Missing required option --command");
    }
  } else {
    // Either --task or --task_group is set.
    if (flags.name.isSome() ||
        flags.command.isSome() ||
        flags.environment.isSome() ||
        flags.volumes.isSome()) {
      EXIT(EXIT_FAILURE) << flags.usage(
          "'--name, --command, --env, --volumes' can only be set when both "
          "'--task'"
          " and '--task_group' are not set");
    }

    if (flags.task.isSome() && flags.networks.isSome()) {
      EXIT(EXIT_FAILURE) << flags.usage(
          "'--networks' can only be set when"
          " '--task' is not set");
    }
  }

  if (flags.content_type == "json" ||
      flags.content_type == medios::APPLICATION_JSON) {
    contentType = medios::ContentType::JSON;
  } else if (flags.content_type == "protobuf" ||
             flags.content_type == medios::APPLICATION_PROTOBUF) {
    contentType = medios::ContentType::PROTOBUF;
  } else {
    EXIT(EXIT_FAILURE) << "Invalid content type '" << flags.content_type << "'";
  }

  Result<string> user = os::user();
  if (!user.isSome()) {
    if (user.isError()) {
      EXIT(EXIT_FAILURE) << "Failed to get username: " << user.error();
    } else {
      EXIT(EXIT_FAILURE) << "No username for uid " << ::getuid();
    }
  }

  Option<hashmap<string, string>> environment = None();

  if (flags.environment.isSome()) {
    environment = flags.environment.get();
  }

  // Always enable the following capabilities.
  vector<FrameworkInfo::Capability::Type> frameworkCapabilities = {
    FrameworkInfo::Capability::RESERVATION_REFINEMENT,
    FrameworkInfo::Capability::TASK_KILLING_STATE,
    FrameworkInfo::Capability::REVOCABLE_RESOURCES,
  };

  // Enable PARTITION_AWARE unless disabled by the user.
  if (flags.partition_aware) {
    frameworkCapabilities.push_back(
        FrameworkInfo::Capability::PARTITION_AWARE);
  }

  if (flags.framework_capabilities.isSome()) {
    foreach (const string& capability, flags.framework_capabilities.get()) {
      FrameworkInfo::Capability::Type type;

      if (!FrameworkInfo::Capability::Type_Parse(capability, &type)) {
        EXIT(EXIT_FAILURE)
          << "Flags '--framework_capabilities' specifies an unknown"
          << " capability '" << capability << "'";
      }

      if (type != FrameworkInfo::Capability::GPU_RESOURCES &&
          type != FrameworkInfo::Capability::EXTERNAL_RESOURCES &&
          type != FrameworkInfo::Capability::MULTI_ROLE) {
        EXIT(EXIT_FAILURE)
          << "Flags '--framework_capabilities' specifies an unsupported"
          << " capability '" << capability << "'";
      }

      frameworkCapabilities.push_back(type);
    }
  }

  if (flags.task_count == 0) {
    EXIT(EXIT_FAILURE) << "--task_count must be at least 1";
  }

  vector<ExternalResourceSpec> parsedExternalResources;
  if (flags.external_resources.isSome() &&
      !strings::trim(flags.external_resources.get()).empty()) {
    if (flags.task_group.isSome()) {
      EXIT(EXIT_FAILURE)
        << "--external_resources cannot be combined with --task_group";
    }

    Try<vector<ExternalResourceSpec>> extSpecs =
      parseExternalResourceSpecs(flags.external_resources.get());
    if (extSpecs.isError()) {
      EXIT(EXIT_FAILURE)
        << "Failed to parse --external_resources '"
        << flags.external_resources.get() << "': " << extSpecs.error();
    }
    parsedExternalResources = std::move(extSpecs.get());
    frameworkCapabilities.push_back(
        FrameworkInfo::Capability::EXTERNAL_RESOURCES);
    frameworkCapabilities.push_back(
        FrameworkInfo::Capability::MULTI_ROLE);
  }

  Option<vector<Volume>> volumes = None();

  if (flags.volumes.isSome()) {
    Try<RepeatedPtrField<Volume>> parse =
      ::protobuf::parse<RepeatedPtrField<Volume>>(flags.volumes.get());

    if (parse.isError()) {
      EXIT(EXIT_FAILURE)
        << "Failed to convert '--volumes' to protobuf: " << parse.error();
    }

    vector<Volume> _volumes;

    foreach (const Volume& volume, parse.get()) {
      _volumes.push_back(volume);
    }

    volumes = _volumes;
  }

  FrameworkInfo frameworkInfo;
  frameworkInfo.set_user(user.get());
  frameworkInfo.set_name("medios-execute instance");
  if (!parsedExternalResources.empty()) {
    frameworkInfo.add_roles(flags.role);
  } else {
    frameworkInfo.set_role(flags.role);
  }
  frameworkInfo.set_checkpoint(flags.checkpoint);
  Try<string> hostname = net::hostname();
  if (hostname.isSome()) {
    frameworkInfo.set_hostname(hostname.get());
  }
  std::set<FrameworkInfo::Capability::Type> uniqueCaps(
      frameworkCapabilities.begin(), frameworkCapabilities.end());
  foreach (const FrameworkInfo::Capability::Type& capability, uniqueCaps) {
    frameworkInfo.add_capabilities()->set_type(capability);
  }

  Option<Credential> credential = None();

  string sanitizedUser;
  for (char c : user.get()) {
    const bool valid =
      (c >= 'a' && c <= 'z') ||
      (c >= 'A' && c <= 'Z') ||
      (c >= '0' && c <= '9') ||
      c == '.' || c == '_' || c == '-';
    sanitizedUser.push_back(valid ? c : '-');
  }
  if (sanitizedUser.empty()) {
    sanitizedUser = "local";
  }

  const string defaultTaskPrincipal = [&]() -> string {
    if (flags.principal.isSome()) {
      const string& p = flags.principal.get();
      if (strings::startsWith(p, "operator:") ||
          strings::startsWith(p, "team:") ||
          strings::startsWith(p, "run:")) {
        return p;
      }
    }
    return "operator:" + sanitizedUser;
  }();

  if (flags.principal.isSome()) {
    frameworkInfo.set_principal(flags.principal.get());

    Credential credential_;
    credential_.set_principal(flags.principal.get());

    if (flags.secret.isSome()) {
      credential_.set_secret(flags.secret.get());
    }

    credential = credential_;
  } else {
    frameworkInfo.set_principal(defaultTaskPrincipal);
  }

  Option<TaskInfo> taskInfo = flags.task;
  Option<TaskGroupInfo> taskGroup = flags.task_group;

  if (flags.task.isNone() && flags.task_group.isNone()) {
    TaskInfo task;
    task.set_name(flags.name.get());
    task.mutable_task_id()->set_value(flags.name.get());
    task.set_principal(defaultTaskPrincipal);

    static const Try<Resources> resources = Resources::parse(flags.resources);

    if (resources.isError()) {
      EXIT(EXIT_FAILURE)
        << "Failed to parse resources '" << flags.resources << "': "
        << resources.error();
    }

    task.mutable_resources()->CopyFrom(resources.get());

    CommandInfo* commandInfo = task.mutable_command();

    if (flags.shell) {
      CHECK_SOME(flags.command);

      commandInfo->set_shell(true);
      commandInfo->set_value(flags.command.get());
    } else {
      // TODO(gilbert): Treat 'command' as executable value and arguments.
      commandInfo->set_shell(false);
    }

    if (flags.environment.isSome()) {
      Environment* environment_ = commandInfo->mutable_environment();
      foreachpair (
          const string& name, const string& value, environment.get()) {
        Environment::Variable* environmentVariable =
          environment_->add_variables();

        environmentVariable->set_name(name);
        environmentVariable->set_value(value);
      }
    }

    Result<ContainerInfo> containerInfo =
      getContainerInfo(
        flags.containerizer,
        volumes,
        flags.networks,
        flags.effective_capabilities,
        flags.bounding_capabilities,
        flags.rlimits,
        flags.tty);

    if (containerInfo.isError()){
      EXIT(EXIT_FAILURE) << containerInfo.error();
    }

    if (containerInfo.isSome()) {
      task.mutable_container()->CopyFrom(containerInfo.get());
    }

    taskInfo = task;
  }

  if (taskInfo.isSome() &&
      (!taskInfo->has_principal() || taskInfo->principal().empty())) {
    taskInfo->set_principal(defaultTaskPrincipal);
  }

  if (taskGroup.isSome()) {
    for (int i = 0; i < taskGroup->tasks_size(); ++i) {
      TaskInfo* groupTask = taskGroup->mutable_tasks(i);
      if (!groupTask->has_principal() || groupTask->principal().empty()) {
        groupTask->set_principal(defaultTaskPrincipal);
      }
    }
  }

  std::vector<std::pair<string, string>> constraints;
  if (flags.constraints.isSome()) {
    foreach (const string& entry,
             strings::tokenize(flags.constraints.get(), ";")) {
      const vector<string> kv = strings::tokenize(entry, ":");
      if (kv.size() != 2) {
        cerr << "Invalid --constraints entry '" << entry
             << "'; expected name:value" << endl;
        return EXIT_FAILURE;
      }
      constraints.emplace_back(kv[0], kv[1]);
    }
  }

  if (!parsedExternalResources.empty()) {
    CHECK_SOME(taskInfo);
    medios::v1::OfferFilters roleFilters;
    medios::v1::OfferFilters::ResourceQuantities* rq =
      roleFilters.mutable_min_allocatable_resources()->add_quantities();

    foreach (const Resource& r, taskInfo->resources()) {
      if (r.type() == medios::v1::Value::SCALAR) {
        (*rq->mutable_quantities())[r.name()] = r.scalar();
      }
    }
    hashset<string> addedSelectors;
    foreach (const ExternalResourceSpec& spec, parsedExternalResources) {
      if (!addedSelectors.contains(spec.rawSelector)) {
        addedSelectors.insert(spec.rawSelector);
        frameworkInfo.add_external_resource_names(spec.rawSelector);
      }
      const double prev = rq->quantities().count(spec.rawSelector) > 0
        ? rq->quantities().at(spec.rawSelector).value()
        : 0.0;
      (*rq->mutable_quantities())[spec.rawSelector].set_value(
          prev + spec.scalarValue);
    }
    (*frameworkInfo.mutable_offer_filters())[flags.role] = roleFilters;
  }

  Owned<CommandScheduler> scheduler(
      new CommandScheduler(
        frameworkInfo,
        flags.controller,
        contentType,
        flags.kill_after,
        flags.offer_wait_timeout,
        credential,
        taskInfo,
        taskGroup,
        parsedExternalResources,
        flags.task_count,
        flags.networks,
        constraints));

  process::spawn(scheduler.get());
  process::wait(scheduler.get());

  return EXIT_SUCCESS;
}
