---
name: medios-sim
description: Test Medios allocation policies, gang admission, heterogeneous GPU metadata matching, external resource pools, and HTTP v1 scheduler protocol behavior on a laptop without GPUs or containers using Medios's in-tree simulators (Sim A and Sim B), then promote the scheduler unchanged to a live controller.
---

# Simulate Allocator and Scheduler Behavior Before Live GPU Runs

The repository includes in-tree simulation and synthetic-resource harnesses (`docs/Simulation.md`, `docs/allocator-benchmarks.md`) that run on a laptop without GPUs or container runtimes. Choose the tier that matches the question under test.

## Choosing the Simulation Tier

| Tier | Target / Entry point | What runs for real | What is synthetic / faked | Best question to answer |
|---|---|---|---|---|
| **Sim A: In-memory allocator** | `test_hierarchical_allocator_benchmarks`, `test_sorter`, `test_hierarchical_allocator` | `HierarchicalDRFAllocator`, `DRFSorter` / `RandomSorter`, quotas, role weights | No HTTP, no `medios-controller`, no `medios-node`; thousands of synthetic nodes in memory | DRF fairness, quota overhead, and allocation cycle latency at 30 to 3,000 nodes |
| **Sim B: In-process wire cluster** | C++ test binaries (`test_scheduler_http_api`, `test_resource_offers`, `test_resources_metadata`, `sim_framework_contention`, `test_external_resource_provider_sim`) via `tests/cluster.hpp`, or `medios-local --num_nodes=N` | Real `medios-controller`, real allocator, real `medios-node`, real `/api/v1/scheduler` wire | C++ test fixtures use `TestContainerizer` (accepts launches without running processes); `medios-local` runs an in-process cluster with real containerizers | Wire-protocol correctness: `OFFERS`, `ACCEPT`/`DECLINE`, metadata equality, contention, ERP v2 claims |
| **Synthetic-resource local daemon** | `medios-controller` + `medios-node --resources='cpus:16;mem:65536;gpus:4'` | Real daemons, real HTTP v1 wire, real `medios-executor` processes | Node advertises synthetic resource totals/attributes it does not physically own | Testing an external Python/Go HTTP scheduler's placement and lifecycle logic end-to-end before pointing it at a GPU cluster |

## 1. Running Sim A (Allocator & Sorter Scale Benchmarks)

`BENCHMARK_`-prefixed fixtures are excluded from default `ctest` discovery and skipped unless `--benchmark` is passed. Always set `LIBPROCESS_IP=127.0.0.1`:

```sh
# Build the allocator and sorter benchmark targets
cmake -B build -G Ninja -DMEDIOS_BUILD_TESTS=ON
cmake --build build --target test_hierarchical_allocator_benchmarks test_sorter

# Run the 30 / 300 / 3000-node quota benchmarks under the DRF sorter (params /0, /1, /2)
LIBPROCESS_IP=127.0.0.1 ./build/tests/test_hierarchical_allocator_benchmarks \
  --benchmark --gtest_filter='*WithQuotaParam.LargeAndSmallQuota/0:*WithQuotaParam.LargeAndSmallQuota/1:*WithQuotaParam.LargeAndSmallQuota/2'

# Isolate sorter cost if allocation cycle latency regresses
LIBPROCESS_IP=127.0.0.1 ./build/tests/test_sorter \
  --benchmark --gtest_filter='*BENCHMARK*'
```

Interpreting Sim A output:
- `Made K allocations in T` — primary batch allocation cycle latency under test.
- `Made 0 allocation in T` — steady-state second cycle once resources are exhausted; a non-zero allocation count here indicates an accounting or filter defect.

## 2. Running Sim B & Contention / Metadata Suites

Exercise multi-framework contention, typed resource metadata, or coordinated external resource pools in seconds:

```sh
LIBPROCESS_IP=127.0.0.1 ./build/tests/sim_framework_contention
LIBPROCESS_IP=127.0.0.1 ./build/tests/test_resources_metadata
LIBPROCESS_IP=127.0.0.1 ./build/tests/test_external_resource_provider_sim
```

To author a new protocol-level simulation in C++, use `Controller::start` and `Node::create` from `tests/cluster.hpp` paired with `TestContainerizer` (`tests/containerizer.hpp`), advertising synthetic resources and attributes on each fake node.

## 3. Sim-to-Real Promotion for External HTTP Frameworks

To test a Python or Go scheduler against heterogeneous multi-node topologies locally without modifying a line of scheduler code when moving to real GPUs:

1. Start one local `medios-controller` (`--port=5050 --registry=in_memory`) and two or more local `medios-node` processes on distinct ports (`5051`, `5052`), `--work_dir`s and `--runtime_dir`s (nodes left on the default runtime directory share its lock, and the second fails to start, `#707`), passing synthetic `--resources` and `--attributes` (for example `--attributes='gpu:l4;containerizer:medios' --resources='cpus:6;mem:24576;gpus:1'` on node 1 and `--attributes='gpu:h100;containerizer:medios' --resources='cpus:16;mem:65536;gpus:1'` on node 2, with `--switch_user=false` and `--isolation=`).
2. Run your scheduler against `http://127.0.0.1:5050` with a fast CPU command stand-in and verify offer filtering, resource carving, `READ_FILE` collection, and `TEARDOWN` (`GET /state` shows zero leaked active frameworks afterward).
3. Point the exact same scheduler at the production `medios-controller` URL; remember that synthetic local runs do **not** test real NVML device binding, OCI image pulls, or multi-host network partitions.
