---
name: medios-node-setup
description: Build or start medios-controller and medios-node across local macOS/Linux user-space development and Linux cgroup/GPU machines. Covers required --launcher_dir, LIBPROCESS_IP on macOS, cgroup v1/v2 auto-sizing and memory reserve, GPU assign vs. devices isolators, --executor_registration_timeout for OCI pulls, smoke verification, and clean node teardown.
---

# Stand Up and Configure `medios-controller` and `medios-node`

Start a local user-space cluster, join a Linux GPU host to `medios-controller`, or diagnose node startup and registration failures.

## 1. Local User-Space Cluster (macOS Apple Silicon or Linux, No Root)

`medios-node` requires `--launcher_dir` pointing to the directory containing `medios-executor`, `medios-containerizer`, `medios-fetcher`, and `medios-docker-executor`. Without `medios-executor` in `--launcher_dir`, tasks using the default command executor fail immediately with `TASK_LOST` (`#188`); without `medios-fetcher`, tasks carrying `command.uris` fail with `TASK_FAILED` (`REASON_CONTAINER_LAUNCH_FAILED`). When building selective CMake targets, build all helper binaries together:

```sh
cmake --build build --target \
  medios-controller medios-node medios-executor medios-containerizer medios-fetcher medios-execute
```

On macOS hosts where `$(hostname)` is not in DNS or `/etc/hosts`, export `LIBPROCESS_IP=127.0.0.1` so `libprocess` binds without failing hostname resolution (`#189`).

To run from a prebuilt release instead of a source build, follow the quick-start in `medios-lab/docs` (`docs/quick-start.md`): it downloads the release archive, checks its `.sha256`, and uses the archive's `bin/` as both the binary directory and `--launcher_dir`. The binaries print `medios 1.0.0` for `--version` regardless of the release tag (`#708`); identify a release by the commit in the archive name.

Three node flags matter on a machine that already runs, or may later run, another `medios-node`:
- **`--runtime_dir`:** defaults to `/var/run/medios` when writable, otherwise `$TMPDIR/medios/runtime` (`src/node/flags.cpp`). Every node on the host that takes the default shares that directory and its lock, so a second node fails to start (`#707`). Always pass a directory of the node's own, such as `"$WORK/node/runtime"`.
- **`--attributes=host:<name>`:** gives the node a readable name in `GET_NODES` and `/state` (`node_info.attributes`). Use the machine's short name, `host:$(hostname -s)`.
- **`--hostname`:** the name the controller and schedulers use to reach the node. Without it the node looks up a name for its IP and exits with `Failed to get hostname` if the lookup errors (`src/node/node.cpp`). Pass the node's DNS name when it has one; a local cluster bound to `127.0.0.1` can omit it.

```sh
BUILD_SRC="/path/to/medios/build/src"
WORK="/tmp/medios-local"
mkdir -p "$WORK/controller" "$WORK/node"

# 1. Start medios-controller
LIBPROCESS_IP=127.0.0.1 "$BUILD_SRC/controller/medios-controller" \
  --ip=127.0.0.1 \
  --port=5050 \
  --registry=in_memory \
  --work_dir="$WORK/controller" \
  >"$WORK/controller.log" 2>&1 &

# 2. Start medios-node with the in-tree medios containerizer (POSIX launcher, user space)
LIBPROCESS_IP=127.0.0.1 "$BUILD_SRC/node/medios-node" \
  --controller=127.0.0.1:5050 \
  --ip=127.0.0.1 \
  --port=5051 \
  --work_dir="$WORK/node" \
  --runtime_dir="$WORK/node/runtime" \
  --launcher_dir="$BUILD_SRC" \
  --containerizers=medios \
  --launcher=posix \
  --isolation= \
  --switch_user=false \
  --attributes="host:$(hostname -s);containerizer:medios" \
  --resources='cpus:2;mem:1024;disk:2048' \
  >"$WORK/node.log" 2>&1 &
```

Verify registration and run one smoke task:

```sh
curl -fsSL -X POST http://127.0.0.1:5050/api/v1 \
  -H 'Content-Type: application/json' \
  -d '{"type":"GET_NODES"}'

LIBPROCESS_IP=127.0.0.1 "$BUILD_SRC/medios-execute" \
  --controller=127.0.0.1:5050 \
  --name=smoke \
  --command='echo medios-ok'

# The task's stdout, in the sandbox (runs/latest links to the most recent run)
cat "$WORK"/node/nodes/*/frameworks/*/executors/smoke/runs/latest/stdout
```

`medios-execute` and the controller log a `bound to loopback interface!` warning when they listen on `127.0.0.1`. On a single-machine cluster that is expected: it means no other machine can reach them.

### Tear down a local cluster

1. Tear down each framework you started (`TEARDOWN` from the scheduler, or the tool's own retire command) so its tasks are killed and the controller drops it.
2. Stop the node, then the controller, with `SIGINT` or `SIGTERM` (`kill -INT <node-pid> <controller-pid>`).
3. Confirm nothing is still listening: `lsof -nP -iTCP:5050 -iTCP:5051 -sTCP:LISTEN` prints nothing.
4. Remove `$WORK` (controller and node work directories, the node's `--runtime_dir`, and the logs).

Stop processes by the PIDs you started. A host can run other `medios-node` processes (for example a fleet node on another port) whose executors look the same in `ps`.

## 2. Linux Containerizer & GPU Isolator Matrix

Each `medios-node` runs **one** containerizer (`FAC3-0025`). Declare it in `--attributes` (e.g. `containerizer:medios` or `containerizer:docker_shell`) so frameworks can filter offers cleanly:

| Node profile | `--containerizers` | Key `--launcher` / `--isolation` / module flags | Operational behavior (`docs/containerizer-fields.md`) |
|---|---|---|---|
| Linux OCI + cgroups + GPU device enforcement | `medios` | `--launcher=linux`, `--isolation=cgroups/cpu,cgroups/mem,cgroups/devices,filesystem/linux,docker/runtime,namespaces/pid,namespaces/ipc,com_medioslab_medios_gpu_assign,com_medioslab_medios_gpu_devices` (with `--modules` loading the GPU isolator library) | Enforces CPU/RAM cgroup limits, provisions OCI images, sets `CUDA_VISIBLE_DEVICES` to assigned UUIDs, and restricts `/dev/nvidia*` access via `cgroups/devices` |
| Linux GPU assignment without cgroup device lock | `medios` | Same without `cgroups/devices` and `com_medioslab_medios_gpu_devices` | Assigns GPU UUIDs in `CUDA_VISIBLE_DEVICES` (and binds device files into image rootfs), without blocking direct `/dev` opens |
| Docker daemon wrapper | `docker_shell` | `--containerizers=docker_shell --launcher_dir=...` (requires running `dockerd`) | Runs `docker run` via `medios-docker-executor`; whole GPUs `0..N-1` passed as `--gpus`; CPU/RAM accounted by controller only; stateless across `medios-node` restarts (`#149`) |

### First-Time Large OCI Image Pulls (`#484`)
For the `medios` containerizer, OCI image provisioning and `command.uris` fetching execute **before** the executor registers with `medios-node`, counting against `--executor_registration_timeout` (default `1mins`). On GPU nodes pulling multi-gigabyte CUDA/PyTorch images, pass:

```text
--executor_registration_timeout=15mins
```

## 3. How `medios-node` Auto-Sizes Resources in Containers or VMs

When `--resources` omits `cpus` or `mem`, `medios-node` computes the minimum of the host total, `sched_getaffinity`, and the tightest cgroup v1/v2 limit across its ancestor hierarchy, then withholds a **1 GB memory reserve** (when bounded memory is >= 2 GB; 50% otherwise). Check what `medios-node` will offer on a Linux host before starting it:

```sh
nproc                                 # affinity-bounded CPU count
getconf _NPROCESSORS_ONLN             # physical host CPU count
stat -fc %T /sys/fs/cgroup            # cgroup2fs (v2) vs tmpfs (v1/hybrid)
cat /proc/self/cgroup
```

Note: if `medios-node` is started inside an outer Medios task sandbox, unset inherited `MEDIOS_*` environment variables first so child flags (such as `--stores` or `--work_dir`) are not accidentally read from the parent task environment.

## 4. Clean Shutdown and Cloud Host Drain

Before terminating an ephemeral cloud VM (such as an AWS `g6` or RunPod GPU instance):
1. Confirm zero active tasks remain on that `node_id` via `POST /api/v1` `{"type":"GET_TASKS"}` on `medios-controller` (or retire/suppress the consuming framework).
2. Send `SIGUSR1` (not `SIGTERM`) to `medios-node` and wait for the `medios-node` process to exit before terminating the cloud instance. `SIGUSR1` triggers `Node::shutdown` (`src/node/posix_signalhandler.hpp`), which sends `UnregisterNodeMessage` to `medios-controller` and shuts down any remaining frameworks/executors cleanly; `SIGTERM` terminates `medios-node` immediately via the logging signal handler without running `Node::shutdown`, stranding tasks in `TASK_UNREACHABLE`.
