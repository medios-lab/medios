---
name: medios-workloads
description: Package commands, OCI/Docker container tasks, command.uris artifacts, STORE volumes, SECRET environment variables, and sidecar task observers for Medios, and recover task outputs from node sandboxes. Use whenever constructing TaskInfo payloads or choosing fields for medios versus docker_shell nodes.
---

# Package Tasks, Containers, Volumes, URIs, and Observers

`medios` (in-tree containerizer) and `docker_shell` (`medios-docker-executor`) honor different subsets of `TaskInfo` (`docs/containerizer-fields.md`). Check the target node's containerizer (`medios-inspect` skill) before building `TaskInfo`.

## 1. Containerizer Field Compatibility Matrix

"Ignored" means the task runs without warning as if the field were unset. "Refused" means the task terminates immediately in `TASK_ERROR` (`REASON_TASK_INVALID`).

| `TaskInfo` surface | `medios` containerizer | `docker_shell` containerizer |
|---|---|---|
| `ContainerInfo` envelope | `{"type":"MEDIOS","medios":{"image":{"type":"DOCKER","docker":{"name":"<image>"}}}}` (also accepts `type: "DOCKER"` when `filesystem/linux` + `docker/runtime` are enabled) | `{"type":"DOCKER","docker":{"image":"<image>"}}` only; `MEDIOS` envelope is not launched |
| `max_completion_time` | Honored (executor kills task at deadline) | Ignored |
| `command.environment` `VALUE` | Honored | Honored (`--env`) |
| `command.environment` `SECRET` | Honored | Ignored |
| `command.user` / `FrameworkInfo.user` | Honored when node switches user (image `User` is ignored; image container has no default `HOME` unless exported) | Ignored; runs as image `User` (override via `docker.parameters` `key:"user"`) |
| `finish` post-task hook (`DR-042`) | Honored on built-in command executor (`cap` required and `<= max_completion_time`) | **Refused** by controller (`REASON_TASK_INVALID`) |
| `volumes` (`STORE` source, `DR-036`) | Honored when `TaskInfo.resources` also lists the store's shared resource `store/<name>` (`filesystem/linux` for RO or absolute paths; `filesystem/posix` symlinks RW single-component relative paths when `readers: 0`) | Honored (`--volume`) when `TaskInfo.resources` lists `store/<name>` |
| `volumes` (raw `host_path` or `IMAGE` without `STORE`) | **Refused** by controller (`REASON_TASK_INVALID`, `DR-036`) | **Refused** by controller (`REASON_TASK_INVALID`, `DR-036`) |
| `linux_info.ipc_mode: PRIVATE` + `shm_size` | Honored with `namespaces/ipc` (`shm_size` in MB; default tmpfs `/dev/shm` is 50% RAM) | Honored (`--ipc=private --shm-size`; Docker default without `shm_size` is 64 MB, which OOMs PyTorch DataLoader workers unless raised) |
| `docker.parameters` | Ignored | Allowlisted keys only (`entrypoint`, `user`, `workdir`, `hostname`, `stop-signal`, `ulimit`, `init`, `read-only`, `tmpfs`, `add-host`, `dns`, `dns-search`, `dns-option`, `label`, `log-opt`); other keys refused |

## 2. Delivering Scripts and Archives via `command.uris`

List `http://`, `https://`, or `file://` artifacts in `command.uris` so `medios-fetcher` stages them into the task sandbox before the command starts — no SSH or custom image rebuild needed (`docs/task-uris.md`):

```json
{
  "command": {
    "shell": true,
    "value": "./run_eval.py --config conf/job.json > summary.json",
    "uris": [
      {"value": "https://artifacts.example.org/run_eval.py", "executable": true, "extract": false,
       "sha256": "<64 lowercase hex characters>"},
      {"value": "https://artifacts.example.org/bundle.tar.gz", "extract": true},
      {"value": "https://artifacts.example.org/job.json", "output_file": "conf/job.json", "extract": false}
    ]
  }
}
```

Key behaviors:
- `extract` defaults to `true` and automatically unpacks `.tar`, `.tar.gz`/`.tgz`, `.tar.bz2`, `.zip`, and `.gz` archives. Set `"extract": false` on standalone `.gz` data files if you want the compressed file preserved.
- `sha256` (optional, 64 lowercase hex characters) pins the fetched file: `medios-fetcher` refuses a file whose digest differs, before making it executable or extracting it, and the task fails like a failed download (`src/launcher/fetcher.cpp`). Set it on every script and dataset whose identity a result depends on.
- `file://` URIs and bare paths are copied from the filesystem of the node that runs the task. They work when the scheduler and node share a machine (or a mounted path); on a remote node the path must exist there.
- `cache` is accepted on the wire for compatibility and **always ignored** (`BYPASS_CACHE`); every task fetches fresh into its sandbox.
- `medios-node` must have `medios-fetcher` built and present in `--launcher_dir`; a missing `medios-fetcher` or failed URI download fails the task at `FETCHING` with `TASK_FAILED` (`REASON_CONTAINER_LAUNCH_FAILED`) and zero silent fallback.

## 3. Mounting Shared Dataset or Weight Stores (`STORE` Volumes)

For multi-gigabyte datasets or model weights shared across tasks on a host, the operator declares named stores in the node's `--stores` configuration, and tasks mount them via `STORE` volumes (`DR-036`) instead of re-fetching on every run:
- Every `TaskInfo` mounting a store named `<name>` must also include one copy of that store's shared resource (`store/<name>`) from the node's offer in `TaskInfo.resources`.
- On Linux nodes with `--isolation=filesystem/linux` (or `docker_shell`), mount read-only at an absolute container path (e.g. `/data/weights`).
- On user-space POSIX nodes (`--launcher=posix --isolation=`), `filesystem/posix` creates a symlink inside the sandbox: the store must declare `readers: 0`, and the task must request mode `RW` with a single-component **relative** `container_path` (e.g. `"weights"`, no `/`, `.`, or `..`).

## 4. Attaching Sidecar Task `observers` (`docs/task-observers.md`)

Attach up to 8 `observers` to a `TaskInfo` to run sidecar health/telemetry watchers inside the task's sandbox and cgroup. `medios-executor` polls each observer's stdout once per second and sets the newest line as the task's progress message (`<observer-name>: <line>`), writing observer stderr to `observers/<name>.stderr`. Observers have no authority to kill the task or reset stall timers, and terminate automatically with the task's process group.

```json
{
  "observers": [
    {
      "name": "nan",
      "command": {
        "shell": true,
        "value": "tail -F stdout | grep -m1 -i nan | sed 's/^/ISSUE /'"
      }
    },
    {
      "name": "gpu",
      "command": {
        "shell": true,
        "value": "while :; do nvidia-smi --query-gpu=utilization.gpu,memory.used --format=csv,noheader 2>/dev/null || exit 0; sleep 30; done"
      }
    }
  ]
}
```

## 5. Collecting Task Outputs

Keep control-plane output collection bounded:
- **Small structured summaries (`<= 16 MiB`):** Write `summary.json`, `metrics.tsv`, or logs to the sandbox working directory, capture `container_id` from the `TASK_STARTING` / `TASK_RUNNING` status update, and fetch via `POST http://<node-ip>:<node-port>/api/v1` `READ_FILE` at:
  `<node_work_dir>/nodes/<node_id>/frameworks/<framework_id>/executors/<executor_id>/runs/<container_id>/<filename>`
  (where `<executor_id>` is `TaskInfo.name` for default-command-executor tasks).
- **Large checkpoints and bulk predictions:** Write directly to object storage (S3/GCS) or a writable store volume rather than streaming hundreds of megabytes through `READ_FILE`.
