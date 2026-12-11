---
name: medios-inspect
description: Inspect a running Medios cluster, node containerizer flags, offered versus allocated CPU/RAM/GPU resources, active frameworks, and task sandbox files over the HTTP v1 Operator API and /state endpoints. Use before sizing tasks or configuring a scheduler, and whenever diagnosing declined offers, TASK_LOST, TASK_FAILED, or REASON_TASK_INVALID.
---

# Inspect a Medios Controller, Node, or Task Sandbox

`medios-controller` and `medios-node` ship no web dashboard. Query `GET /state` and `POST /api/v1` (the HTTP v1 Operator API) directly before writing framework configuration or debugging task states.

## Controller vs. Node HTTP Routes

Both `medios-controller` (default port `5050`) and `medios-node` (default port `5051`) serve `/state`, `/flags`, `/health`, `/version`, and `POST /api/v1`, with daemon-specific `type` values on `/api/v1`:

| Target daemon | Route | Request body | Returns |
|---|---|---|---|
| `medios-controller` | `GET /state` | none | Registered nodes, total vs. allocated resources, active and completed frameworks, tasks, flags |
| `medios-controller` | `POST /api/v1` | `{"type":"GET_HEALTH"}` | `{"type":"GET_HEALTH","get_health":{"healthy":true}}` |
| `medios-controller` | `POST /api/v1` | `{"type":"GET_NODES"}` | Registered nodes, `active` boolean, `node_info.attributes`, `total_resources`, `allocated_resources` |
| `medios-controller` | `POST /api/v1` | `{"type":"GET_FRAMEWORKS"}` | Active and completed frameworks, connected/active booleans, suppressed roles, offered resources |
| `medios-controller` | `POST /api/v1` | `{"type":"GET_TASKS"}` | Pending, active, unreachable, and completed tasks with `state`, `statuses`, `resources`, `container` |
| `medios-node` | `GET /state` | none | Node `flags` (including `containerizers`, `isolation`, `work_dir`, `launcher_dir`), executors, tasks |
| `medios-node` | `POST /api/v1` | `{"type":"GET_FLAGS"}` | Effective `medios-node` startup flags |
| `medios-node` | `POST /api/v1` | `{"type":"LIST_FILES","list_files":{"path":"<sandbox>"}}` | Directory entries and byte sizes inside `<sandbox>` |
| `medios-node` | `POST /api/v1` | `{"type":"READ_FILE","read_file":{"path":"<file>","offset":0,"length":65536}}` | Total file `size` and base64-encoded `data` chunk |

## Pre-Flight Inspection Before Sizing a Job

Run two checks against a target cluster before hardcoding task `cpus`, `mem`, `gpus`, `gpu_metadata`, or `ContainerInfo`:

### 1. Query registered nodes, attributes, and exact resource metadata

```sh
curl -fsSL -X POST "http://${CONTROLLER_HOST}:5050/api/v1" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json' \
  -d '{"type":"GET_NODES"}' | python3 -m json.tool
```

Check four facts in `get_nodes.nodes`:
- **Active status:** Only nodes with `"active": true` receive tasks.
- **Offered CPU and memory bounds:** `medios-node` bounds auto-detected `cpus` and `mem` by its process affinity mask and cgroup v1/v2 limits, then reserves 1 GB of RAM when bounded memory is >= 2 GB (`docs/node-resources-in-containers.md`). Size task `cpus` and `mem` at or below `total_resources` minus `allocated_resources`.
- **Node attributes vs. resources:** Placement labels (`gpu`, `host`, `os`, `containerizer`) sit in `node_info.attributes` and are matched via `OfferConstraints` or client-side `Offer.attributes` checks without being consumed per task.
- **Typed resource metadata:** Hardware typing on scalar resources (for example `gpus` carrying `metadata.labels: [{"key":"class","value":"h100"}]`) is matched by exact equality in the allocator. A task requesting `gpus` must preserve the offer's `metadata` verbatim.

### 2. Read the node's active containerizer and `--work_dir`

`medios-node` runs a single containerizer (`--containerizers=medios` or `--containerizers=docker_shell`) and does not include `containerizers` in `Offer.attributes` unless the operator explicitly set `--attributes`. Query the node's `/state` or `GET_FLAGS`:

```sh
curl -fsSL -X POST "http://${NODE_HOST}:5051/api/v1" \
  -H 'Content-Type: application/json' \
  -d '{"type":"GET_FLAGS"}' | python3 -c '
import json, sys
flags = {f["name"]: f.get("value") for f in json.load(sys.stdin)["get_flags"]["flags"]}
for k in ("containerizers", "isolation", "launcher", "launcher_dir", "work_dir", "stores"):
    print(f"{k}={flags.get(k)!r}")
'
```

## Reading Live Task `stdout` and `stderr` Remotely

For tasks running under the default command executor (`medios-executor`), `medios-node` creates the sandbox at:

```text
<node_work_dir>/nodes/<node_id>/frameworks/<framework_id>/executors/<executor_id>/runs/<container_id>/
```

- `<executor_id>` defaults to `TaskInfo.task_id.value` (not `TaskInfo.name`) when `TaskInfo.executor` is omitted (`Node::getExecutorInfo` in `src/node/node.cpp`).
- `<container_id>` is assigned by `medios-node` at launch and arrives on `TaskStatus.container_status.container_id.value` in `TASK_STARTING` or `TASK_RUNNING` (or in `GET_TASKS` under `statuses[].container_status`).

Read `stdout` or `stderr` over HTTP without SSH access to the node:

```sh
curl -fsSL -X POST "http://${NODE_HOST}:5051/api/v1" \
  -H 'Content-Type: application/json' \
  -d "{\"type\":\"READ_FILE\",\"read_file\":{\"path\":\"${SANDBOX_PATH}/stdout\",\"offset\":0,\"length\":65536}}" \
| python3 -c 'import base64, json, sys; rf = json.load(sys.stdin)["read_file"]; sys.stdout.buffer.write(base64.b64decode(rf.get("data", "")))'
```

## Symptom Triage Matrix

| Observed symptom | Primary cause | Verification query |
|---|---|---|
| Subscribed framework receives zero `OFFERS` | Another framework holds outstanding offers without declining, roles are suppressed, `GPU_RESOURCES` capability was omitted on `SUBSCRIBE`, or `OfferConstraints` match zero nodes | `GET_FRAMEWORKS` (check `offered_resources` and `suppressed_roles`); `GET_NODES` (check `allocated_resources` and `attributes`) |
| Task transitions straight to `TASK_LOST` with no sandbox logs | `FrameworkInfo.user` is empty or does not exist on the node (`--switch_user=true`), or `--launcher_dir` lacks `medios-executor` | `GET_FLAGS` on node (`switch_user`, `launcher_dir`); `FrameworkInfo.user` in `GET_FRAMEWORKS` |
| Task transitions straight to `TASK_ERROR` (`REASON_TASK_INVALID`) | Missing or malformed `TaskInfo.principal` (must match `(operator\|team\|run):<name>`), duplicate `task_id`, `ContainerInfo.type` mismatch against `--containerizers`, `TaskInfo.finish` on a `DOCKER` task, or non-`STORE` volume (raw `host_path`) | `GET_TASKS` (`statuses[].message` names the rejected field) |
| Task fails immediately with `TASK_FAILED` (`REASON_CONTAINER_LAUNCH_FAILED`) | A `command.uris` artifact failed to download/extract, or `medios-fetcher` / `medios-containerizer` was omitted from a selective build in `--launcher_dir` | Check node log for `Failed to execute medios-fetcher` or `Failed to fetch all URIs`, and verify binaries in `launcher_dir` |
| Task fails in `TASK_STARTING` (`REASON_EXECUTOR_REGISTRATION_TIMEOUT`) | First-time OCI image provisioning (`medios` containerizer) or `command.uris` fetch exceeded `--executor_registration_timeout` (default `1mins`) | `GET_FLAGS` on node (`executor_registration_timeout`); increase to `15mins` for large ML images |
| Second `medios-node` on a host fails at startup on its runtime directory | Both nodes use the default `--runtime_dir` (`/var/run/medios` or `$TMPDIR/medios/runtime`) and contend for its lock (`#707`) | `GET_FLAGS` on the running node (`runtime_dir`); start the new node with its own `--runtime_dir` |
| `bound to loopback interface!` warning from controller, node, or scheduler driver | The process listens on `127.0.0.1`. Expected on a single-machine cluster; a problem only when a scheduler or node on another machine must reach it | `GET_FLAGS` (`ip`); set `--ip` or `LIBPROCESS_IP` to a routable address for multi-machine clusters |
| Non-`SUBSCRIBE` scheduler call returns `400 Bad Request` or `403 Forbidden` | Missing or stale `Medios-Stream-Id` header, or `SUBSCRIBE` stream already closed before `TEARDOWN` | Confirm `Medios-Stream-Id` matches the currently open `SUBSCRIBE` response header |
