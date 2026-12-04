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

## Real GPU and network: direct RPC comparison

Build Release with TLS enabled. Start a mutually authenticated memory server on the allowed GPU with enough device allocation quota (two buffers of commands × bytes per copy). Run from the client:

```sh
./build/rinfabric-rpc-benchmark SERVER_IP 7443 ca.pem client.pem client.key SERVER_DNS 0 1048576 8 30 5 > rpc.jsonl
```

Arguments: GPU ordinal, bytes per copy (1 byte–8 MiB), commands (2–16), repetitions (1–1000), warmups (0–100); total logical bytes at most 64 MiB per sample. Both modes run in the same authenticated session, alternating order, with a fresh deterministic input and zeroed destination outside timing. Each sample records actual negotiated features and frame limit, submission-only elapsed time, submission+context-fence elapsed time, exact RPC metrics for both, and byte-for-byte verification. Setup, warmup and verification transfers are not timed. The DtoD logical bytes are GPU-local copy traffic, **not link throughput**. No result if required v2 capabilities are absent; no silent fallback.

## Real GPU and network: application-facing CUDA proxy

Build with RINFABRIC_BUILD_CUDA_PROXY=ON and TLS. Use remote-only routing, configure RINFABRIC_HOST, RINFABRIC_PORT, RINFABRIC_CA, RINFABRIC_CERT, RINFABRIC_KEY, RINFABRIC_PEER (or RINFABRIC_ENDPOINTS), and enable server pinned staging for roundtrip. Linux example:

```sh
export RINFABRIC_RPC_METRICS=1 RINFABRIC_HOST_ASYNC_D2D=1
RINFABRIC_HOST_ASYNC_BATCH=0 ./build/rinfabric-proxy-benchmark 0 dtod 1048576 8 30 5 > proxy-off.jsonl 2> proxy-off.metrics
RINFABRIC_HOST_ASYNC_BATCH=1 ./build/rinfabric-proxy-benchmark 0 dtod 1048576 8 30 5 > proxy-on.jsonl 2> proxy-on.metrics
````

For HtoD/DtoD/DtoH roundtrip (one logical copy; larger transfers exercise streaming):

```sh
export RINFABRIC_REMOTE_LOCKED_HOST=1 RINFABRIC_HOST_ASYNC_H2D=1 RINFABRIC_HOST_ASYNC_D2H=1 RINFABRIC_HOST_ASYNC_STREAM_DOWNLOAD=1
RINFABRIC_HOST_ASYNC_BATCH=0 RINFABRIC_HOST_ASYNC_BATCH_STAGING=0 RINFABRIC_HOST_ASYNC_BATCH_WAVES=0 RINFABRIC_HOST_ASYNC_BATCH_COLLECT=0 ./build/rinfabric-proxy-benchmark 0 roundtrip 10485760 1 30 5 > roundtrip-off.jsonl 2> roundtrip-off.metrics
RINFABRIC_HOST_ASYNC_BATCH=1 RINFABRIC_HOST_ASYNC_BATCH_STAGING=1 RINFABRIC_HOST_ASYNC_BATCH_WAVES=1 RINFABRIC_HOST_ASYNC_BATCH_COLLECT=1 ./build/rinfabric-proxy-benchmark 0 roundtrip 10485760 1 30 5 > roundtrip-on.jsonl 2> roundtrip-on.metrics
```

The roundtrip uses two OS-locked buffers; configure the OS lock limit for their total size, never silently fall back. Proxy bytes per copy <=16 MiB, commands 1–16, total <=64 MiB, roundtrip commands must equal 1. GPU ordinal is the proxy logical index. Requested flags are recorded, not proof of negotiated activation: inspect queue/RPC diagnostics for actual batching. Both modes poison GPU destination before timing, fence before timing, and verify the completed result. Compare submission and stream-fenced time separately. Roundtrip logical bytes is one payload size; it crosses the network in both directions and has an additional GPU-local copy. Do not treat it as one-way link speed. Use fresh processes per variant; collect server diagnostics too. Aggregate metrics include setup/warmup/verification, unlike per-sample timing. Alternate run order over independent runs and record GPU model/driver, OS, build SHA, link capacity and measured RTT separately; the tools do not automatically probe them. Only accept runs with exit 0, final complete marker and all expected verified samples. No real hardware runs are performed by CI.

The authenticated `rpc_batch_loopback_benchmark` also compares ten sequential receipt queries with two ordered pipeline windows (8 + 2). JSON reports matching frame counts/bytes and peak inflight requests, with one deliberately unknown receipt. Timing is informational. The pipeline reduces wait boundaries, not bytes or number of RPCs. It is not expected to beat the specialized batch query in every environment. For proxy experiments compare `RINFABRIC_RPC_QUERY_PIPELINE=0` and `=1` with other flags fixed; inspect actual pipeline counters before drawing conclusions. Real network results pending.

Synchronous DtoH readback can additionally use `RINFABRIC_RPC_READ_PIPELINE=1` on negotiated peers. The proxy benchmark records this flag along with the query-pipeline flag. The timed async roundtrip path does not use synchronous DtoH; in `dtod` mode the synchronous verification read is outside sample timing. Therefore do not interpret those sample timings as a read-pipeline benchmark. Use RPC counters and a dedicated timed synchronous DtoH workload for real network comparisons (pending). GPU-free mTLS regressions compare ten sequential/pipelined chunks with deterministic backend data, verify older-peer fallback, and inject lost/malformed/rejected responses. No speedup claim.

The proxy benchmark records `RINFABRIC_RPC_WRITE_PIPELINE`; synchronous setup uploads may use it but are outside timed intervals. Do not treat the existing async roundtrip or DtoD timings as a dedicated write-pipeline comparison. GPU-free mTLS regression verifies complete and partial HtoD writes, untouched skipped suffixes, older-peer fallback, invalid skipped response and connection loss. Dedicated timed synchronous upload/read workload and real hardware measurements remain pending.
