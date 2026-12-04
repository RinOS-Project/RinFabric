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

## Queue and memory diagnostics

With `RINFABRIC_RPC_METRICS=1`, collect stderr JSON lines from both client and server. `RINFABRIC_QUEUE_METRICS` describes each joined lane. Compute mean claim wait as `wait_total_ns / claimed`, peak outstanding fraction as `peak_outstanding / capacity`, worker busy fraction as `busy_ns / lifetime_ns`, and batch formation rate as `batch_jobs / eligible_dispatched` (omit ratios with zero denominator). `RINFABRIC_TRANSFER_MEMORY_METRICS` distinguishes retained upload snapshots from process-wide deferred download scratch. `RINFABRIC_PINNED_METRICS` distinguishes server session and process charged pinned memory. These are budget-accounted bytes, not measured physical RSS or GPU VRAM. Global high-water is process lifetime cumulative, not additive across contexts. Run client/server in fresh processes for each comparative sample if isolated peaks are required. Queue and memory correctness is checked by existing GPU-free regression targets; no timing thresholds are used.
