"""Check for an NVIDIA GPU, test CUDA, and compute three Euler sums in a CUDA kernel.

Prints one JSON object on stdout and exits 0 only if every sum passes.
"""
import glob
import importlib.util
import json
import math
import os
import shutil
import subprocess
import sys

N = 1_000_000
EXPECTED = {2: math.pi**2 / 6, 4: math.pi**4 / 90, 6: math.pi**6 / 945}

# One thread block per 256 threads; each thread adds 1/n^s for a strided set
# of n, the block reduces in shared memory, and one atomicAdd per block adds
# the block's total to the result.
KERNEL = r"""
extern "C" __global__
void zeta(const long long n_max, const int s, double* out) {
    __shared__ double part[256];
    double t = 0.0;
    for (long long n = blockIdx.x * (long long)blockDim.x + threadIdx.x + 1;
         n <= n_max; n += (long long)gridDim.x * blockDim.x) {
        double x = (double)n, p = 1.0;
        for (int k = 0; k < s; k++) p *= x;
        t += 1.0 / p;
    }
    part[threadIdx.x] = t;
    __syncthreads();
    for (int w = blockDim.x / 2; w > 0; w >>= 1) {
        if (threadIdx.x < w) part[threadIdx.x] += part[threadIdx.x + w];
        __syncthreads();
    }
    if (threadIdx.x == 0) atomicAdd(out, part[0]);
}
"""


def finish(report: dict) -> None:
    print(json.dumps(report))
    sys.exit(0 if report.get("ok") else 1)


def gpu_check() -> dict:
    """Device files and nvidia-smi, if it is installed."""
    found = {"device_files": sorted(glob.glob("/dev/nvidia[0-9]*")),
             "cuda_visible_devices": os.environ.get("CUDA_VISIBLE_DEVICES")}
    if shutil.which("nvidia-smi") is None:
        found["nvidia_smi"] = None
        return found
    q = "index,name,driver_version,memory.total"
    r = subprocess.run(["nvidia-smi", f"--query-gpu={q}", "--format=csv,noheader"],
                       capture_output=True, text=True)
    if r.returncode != 0:
        found["nvidia_smi"] = {"error": (r.stderr or r.stdout).strip()}
        return found
    found["nvidia_smi"] = [dict(zip(("index", "name", "driver", "memory"),
                                    (x.strip() for x in line.split(","))))
                           for line in r.stdout.strip().splitlines()]
    return found


def use_wheel_headers() -> None:
    """Point cupy at the CUDA headers from the nvidia-cuda-runtime wheel.

    cupy compiles kernels with NVRTC, which needs cuda_runtime.h. On a machine
    with only the NVIDIA driver, those headers come from the pip wheel, and
    cupy does not search the wheel's directory unless CUDA_PATH names it.
    """
    if os.environ.get("CUDA_PATH"):
        return
    spec = importlib.util.find_spec("nvidia")
    for root in (spec.submodule_search_locations if spec else []):
        for cu in sorted(glob.glob(os.path.join(root, "cu[0-9]*"))):
            if os.path.exists(os.path.join(cu, "include", "cuda_runtime.h")):
                os.environ["CUDA_PATH"] = cu
                return


def main() -> None:
    report = {"gpu": gpu_check(), "cuda": None, "sums": [], "ok": False}
    if not report["gpu"]["device_files"]:
        report["error"] = "no NVIDIA device files under /dev; this task did not get a GPU"
        finish(report)

    use_wheel_headers()
    try:
        import cupy as cp
        dev = cp.cuda.Device(0)
        props = cp.cuda.runtime.getDeviceProperties(0)
        report["cuda"] = {
            "device_count": cp.cuda.runtime.getDeviceCount(),
            "device": props["name"].decode(),
            "compute_capability": f"{dev.compute_capability[0]}.{dev.compute_capability[1]}",
            "driver_cuda_version": cp.cuda.runtime.driverGetVersion(),
            "runtime_cuda_version": cp.cuda.runtime.runtimeGetVersion(),
            "cuda_path": os.environ.get("CUDA_PATH"),
        }
        kernel = cp.RawKernel(KERNEL, "zeta")
        ok = True
        for s, want in EXPECTED.items():
            out = cp.zeros(1, dtype=cp.float64)
            kernel((256,), (256,), (cp.int64(N), cp.int32(s), out))
            got = float(out.get()[0])
            diff = abs(got - want)
            # The partial sum to N falls short of the series by less than 1/N.
            passed = diff <= 2 / N
            ok &= passed
            report["sums"].append({"s": s, "value": got, "expected": want,
                                   "diff": diff, "pass": passed})
        report["ok"] = ok
    except Exception as e:  # report CUDA failures as JSON, not a traceback
        report["error"] = f"{type(e).__name__}: {e}"
    finish(report)


if __name__ == "__main__":
    main()
