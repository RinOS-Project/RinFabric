# RinFabric RPC benchmarks

## Authenticated loopback (no GPU)

Build with TLS enabled and tests enabled using the normal CMake configuration. Run:

```sh
ctest --test-dir build -C Release -R '^rpc_batch_loopback_benchmark$' -V
```

CTest creates the mutual TLS fixture automatically. The benchmark uses a fake device backend and a loopback connection; it compares eight identical asynchronous DtoD operations submitted individually versus a single v2 submission batch. A context fence separates phases, and setup, teardown and fences are outside the measured snapshots. JSON reports frame counts, complete application frame bytes (including 20-byte headers), exchange latency sum/max/bins, and batch records. Exact counts and frame lengths are regression gates; timings are not. Local validation rejection must not increment the RPC count.

Expected protocol counts, not measured hardware results:

| Phase | RPC | TX bytes | RX bytes |
| --- | ---: | ---: | ---: |
| Sequential | 8 | 544 | 256 |
| Batch v2 | 1 | 468 | 120 |

Use `RINFABRIC_RPC_METRICS=1` for per-session JSON summaries from normal clients. The summaries exclude TLS/TCP/IP overhead, partial frames, handshake, queue time, and GPU execution time. Do not extrapolate loopback timings to real networks or CUDA workloads. No pinned/scratch memory high-water metrics yet.

For real hardware follow-up, measure identical workloads with batching off/on, record negotiated feature flags, frame limit, GPU/driver, RTT, link capacity, transfer bytes, synchronization and correctness results. Keep warm-up and timed runs separate and report multiple repetitions. No hardware benchmark results are claimed by this test.
