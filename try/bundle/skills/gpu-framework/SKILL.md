---
name: medios-gpu-framework
description: Write a one-off Medios framework in Python that launches one task asking for a GPU, which checks the GPU with nvidia-smi, tests CUDA and computes three Euler sums in a CUDA kernel, then reads the task's JSON result and reports it. Use for step 2 of the GPU preview, after `bin/medios-try up --gpu` succeeded.
---

# Your first GPU framework

You write the framework yourself; it is the user's starting point for their
own GPU work, so keep it short and readable. The SDK calls you need are in
`skills/first-framework/sdk-reference.md`; read that file, not the rest of
`skills/first-framework/`, which is the CPU preview's step 2. Don't read the
SDK source.

## The task

The task runs `gpu_euler.py`, which sits next to this file, with
`bin/medios-cuda-python`. You don't write CUDA code; `gpu_euler.py` already
holds the kernel. It does four things and prints one JSON object on stdout:

1. Lists the NVIDIA device files and, when `nvidia-smi` is installed, each
   GPU's name, driver version and memory (`gpu`).
2. Opens the first GPU through CUDA and reports its name, compute capability
   and the driver and runtime CUDA versions (`cuda`).
3. Computes Σ 1/nˢ to N = 1,000,000 for s = 2, 4 and 6 in a CUDA kernel and
   compares each with π²/6, π⁴/90 and π⁶/945 (`sums`). The partial sum falls
   short of the series by less than 1/N, so a sum passes within 2/N = 2e-6.
4. Sets `ok` to true only if every sum passed, and exits 0 only then. Any
   failure is in `error`.

The output has these fields:

| Field | Contents |
| --- | --- |
| `gpu.device_files` | NVIDIA device files under `/dev` |
| `gpu.nvidia_smi` | a list of `{index, name, driver, memory}`, or null without `nvidia-smi` |
| `cuda.device` | the name of GPU 0 as CUDA reports it |
| `cuda.compute_capability` | for example `"7.5"` |
| `cuda.driver_cuda_version`, `cuda.runtime_cuda_version` | integers: 13020 is CUDA 13.2 |
| `sums` | a list of `{s, value, expected, diff, pass}` |
| `ok` | true only if every sum passed |
| `error` | present only on failure |

Give the task one launch, with these resources:

| Resource | Value | Why |
| --- | --- | --- |
| `gpus` | 1 | the controller counts the GPU as in use while the task runs |
| `cpus` | 1 | the host side of the task is one Python process |
| `mem` | 2048 (MB) | room for CuPy and the kernel compiler |

The command is a shell command with absolute paths, because the task runs in
its own working directory:

```sh
<bundle>/bin/medios-cuda-python <bundle>/skills/gpu-framework/gpu_euler.py
```

where `<bundle>` is the absolute path of this bundle directory.

The first run downloads CuPy and the CUDA runtime and compiler libraries from
PyPI into `state/`, a few hundred MB; later runs reuse them. The machine needs
only the NVIDIA driver, and it must support CUDA 13.2 or newer. `nvidia-smi`
prints that version in its header, labelled "CUDA Version" or, on newer
drivers, "CUDA UMD Version".

## Steps

1. Write `gpu_euler_framework.py` in the bundle directory. Read
   `state/run.json` for `controller_url`, `work_dir` and `node_port`. Accept
   only an offer whose `gpus` resource is at least 1, and decline others.
2. Run it: `bin/medios-python gpu_euler_framework.py`.
3. When the task finishes, read its stdout, parse the JSON and print the GPU
   name, the CUDA versions, and one line per sum with the value, the expected
   value and the difference. Exit 0 only if the task finished and `ok` is true.
4. Check that `GET <controller_url>/state` lists no active frameworks
   afterwards.

Report the GPU, the CUDA versions and the three sums to the user as the
verified result. If `ok` is false, report `error` and the task's stderr.

## What `gpus: 1` means here

The preview node runs without root, so it cannot give a task its own GPU. It
offers the number of GPUs `nvidia-smi -L` listed at `up`, and the controller
uses that count to decide how many GPU tasks run at once. A task that gets one
can still see every GPU on the machine. Tell the user this if they ask about
running several GPU tasks.
