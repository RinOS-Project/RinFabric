# Roadmap

- [x] Repository layout and protocol framing scaffold.
- [x] Bounded frame codec and loopback TCP stream with I/O deadlines.
- [x] GPU-free GitHub Actions core build/test matrix (Linux TLS on/off and Windows TLS off; run #4 passed, CUDA proxy excluded).
- [x] Linux CUDA Toolkit 12.8.1 GPU-free proxy build/test workflow, including manual integration executable compilation and direct driver dependency check (workflow added; results pending).
- [x] Linux CUDA 12.8.1 proxy CI #3: all targets compiled and linked, 34/34 GPU-free CTests passed, no direct vendor driver/runtime dependency.
- [x] Windows CUDA 12.8.1 proxy CI with OpenSSL, Debug build and PE dependency inspection (workflow added; results pending).
- [ ] Verify Windows CUDA proxy CI results, TLS test registration and expand supported Toolkit versions.
- [x] Numeric IPv4 TCP connect/listen with bounded setup deadlines and explicit bind address.
- [x] TLS 1.3 transport with mandatory mutual certificate and DNS SAN verification (implementation only).
- [ ] Execute TLS integration tests on Ubuntu and Windows; real LAN interoperability and IPv6.
- [ ] Certificate lifecycle, graceful TLS shutdown and multi-peer authorization.
- [x] HELLO/WELCOME negotiation codec, authenticated TLS negotiation and connection-local quota ledger (implementation only).
- [ ] Execute negotiation integration test over TLS; owning session, dispatcher, actual GPU resource cleanup and global quotas.
- [x] CUDA Driver API dynamic loading, local device probe and device-list RPC codec/dispatch (implementation only).
- [ ] Run device discovery on real NVIDIA hardware and test RPC over authenticated LAN.
- [x] Single-connection authenticated CUDA memory smoke server/client (implementation only).
- [x] Opt-in bounded concurrent memory server with whole-session global byte/object budget reservation and per-connection workers (implementation only).
- [ ] Production daemon: real concurrent TLS tests, cleanup failure accounting, per-identity authorization, cancellable shutdown, physical VRAM overhead accounting and secure execution isolation.
- [x] Dedicated CUDA context and synchronous allocation/copy backend with connection-local memory session (implementation only).
- [x] Memory RPC dispatcher, TLS client and owning server loop (implementation only).
- [x] Automatic bounded upload/download chunking with acknowledged progress (implementation only).
- [ ] Verify memory backend and smoke tools on NVIDIA hardware; TLS memory RPC integration tests, global quotas and cleanup diagnostics.
- [x] CUDA stream/event lifecycle, record, wait and synchronization RPC with shared object quota (implementation only).
- [ ] Real CUDA stream/event tests and TLS integration; async transfers, pinned staging, event query/timing, cross-device copies and kernel launch.
- [x] Logical virtual address registry and remote pointer adapter with bounds and session invalidation (implementation only).
- [x] Configurable non-reusing virtual address namespace and experimental CUDA VMM reservation owner (implementation only).
- [x] Opt-in native VMM namespace in proxy initialization with fail-closed reservation and process-lifetime ownership (implementation only).
- [ ] Validate native VMM reservation against actual local allocations/host address namespaces on Linux and Windows; hybrid collision-free routing and remote pointer TLS tests.
- [x] Opt-in remote-only CUDA ABI shim for basic context and synchronous memory calls (implementation only).
- [x] Authenticated pre-context device discovery on the memory connection; proxy name, physical total memory and compute capability attributes (implementation only).
- [x] Quota-aware CUDA memory info RPC and cuMemGetInfo_v2 proxy (implementation only).
- [x] Restricted primary context retain/release, state query, current context and owner-thread stack APIs (implementation only).
- [x] Serialized cross-thread access to one remote context with independent thread-local context stacks and lazy stale-binding invalidation (implementation only).
- [x] Sequential context recreation via fresh authenticated connections with non-reused context/session tokens and device metadata consistency checks (implementation only).
- [x] Multiple live remote contexts with per-context connections and resource maps, process-wide unique tokens and current-context routing (implementation only).
- [x] Negotiated primary context reset on the existing connection, checked native teardown/recreation and stale resource invalidation (implementation only).
- [ ] Compile against supported CUDA Toolkit versions, verify exported ABI, primary reset and multi-context isolation integration; full context stack semantics, parallel RPC, extended device attributes and global quota accounting.
- [x] Explicit stream/event/context synchronization exports and conservative CUDA symbol resolver (implementation only).
- [ ] Validate CUDA ABI resolver versions/status semantics and exported symbols against real toolkit headers; proxy stream/event integration tests.
- [x] PTX file/length-bearing module proxy, function handles and explicit parameter schema kernel launch (implementation only).
- [x] Negotiated function parameter metadata RPC and proxy schema width/count validation before argument reads (implementation only).
- [x] Proxy module format detection, length-bearing binary loading and PTX-only cuModuleLoadData/DataEx subset (implementation only).
- [x] Conservative PTX entry declaration schema inference with remote width/count validation (implementation only).
- [x] CUDA launch extra packed buffer support for validated scalar/pointer schemas with cached remote offsets and bounds checks (implementation only).
- [ ] Untyped 64-bit pointer data-flow analysis or authoritative compiler metadata, CUBIN/fatbin metadata, standard pointer-only binary module loading, JIT options, aggregate packed parameters and proxy kernel integration tests; validate parameter metadata on real drivers.
- [x] Configured multi-endpoint remote device enumeration and device-specific context/primary routing (implementation only).
- [x] Negotiated GPU UUID discovery, duplicate UUID rejection, reconnect UUID comparison and CUDA UUID exports (implementation only).
- [x] Bind OPEN and RESET to expected native context UUID (implementation only).
- [ ] Verify UUID API/ABI and MIG semantics on real drivers; independent endpoint credentials, discovery expiry handling and multi-device integration tests.
- [x] Standalone typed native CUDA driver dispatch table and local memory round-trip smoke executable (implementation only).
- [x] Immutable unified device registry with native/remote route metadata, stable logical indices and cross-route UUID duplicate rejection (standalone implementation).
- [x] Use frozen device registry for remote-only proxy discovery, metadata queries and endpoint/UUID-bound context routing (implementation only).
- [x] Standalone scoped native context owner with checked push/pop and caller context restoration (implementation only).
- [x] Standalone native allocation provenance and bounds registry rejecting overlap with remote reserved namespace (implementation only).
- [x] Experimental opt-in hybrid explicit contexts and synchronous memory routing with native range validation (implementation only).
- [x] Restricted native primary retain/release/state/flags with logical handles and one owned native retain (implementation only).
- [x] Native explicit stream/event create/destroy, record/wait/synchronize via context-local logical handles (implementation only).
- [x] Native PTX and bounded binary module loading, context-local function handles, unload invalidation and optional parameter metadata forwarding (implementation only).
- [x] Native kernel launch with explicit or conservative PTX schema, native parameter metadata and context-owned pointer argument checks (implementation only).
- [x] Reserve CUDA special stream token namespace and support native implicit/legacy/per-thread stream handles in synchronization, event record/wait and kernel launch (implementation only).
- [x] Negotiated remote legacy default stream using reserved wire stream zero for sync, record/wait and launch (implementation only).
- [x] Restricted remote explicit PTDS emulation with negotiated client-thread stream mapping and bounded context-lifetime retention (implementation only).
- [ ] Validate legacy/PTDS ordering on real CUDA, thread-exit reclamation, PTDS ABI aliases/resolver variants and synchronous-copy semantics.
- [ ] Verify hybrid build and hardware behavior; native primary reset/external ownership, primary resource teardown, default streams, address collision tests, cross-device transfer, full ABI versioning and symbol resolution.
- [x] PTX module/function lifecycle, typed scalar/buffer argument translation and kernel launch RPC (implementation only, opt-in trusted CLI mode).
- [x] Experimental standalone CUBIN/fatbin RPC loading with structural extent checks and negotiated 8/16-bit scalar argument support (implementation only).
- [ ] Real CUBIN/fatbin compatibility tests, binary streaming above frame limit, comprehensive executable validation/isolation, aggregate argument ABI metadata, CUDA error mapping and real kernel smoke test execution.
- [x] Opt-in remote vector addition smoke CLI with exact result verification (implementation only).
- [ ] PyTorch integration: allocator, autograd, training and inference validation.
- [ ] CUDA Graph capture/replay, batching and asynchronous transfer.
- [x] Synchronous explicit-context cuMemcpyPeer staged transfer across native/remote routes with full-range validation and bounded host buffer (implementation only).
- [x] Conservative CUDA direct-peer capability query and enable/disable rejection, distinct from host-staged copies; export/resolver and uninitialized tests (implementation only).
- [ ] Validate peer transfers and queries on real GPUs, implement actual direct-peer access with ownership and lifecycle validation, async peer copy and direct transport.
- [x] Shared/exclusive process gate and per-context native synchronization lock; independent native context sync can overlap (implementation only).
- [x] Internally serialized remote VA registry; independent native/remote context synchronization under shared process gate and context mutex (implementation only).
- [x] Context-local parallel memory info, allocation/free and synchronous HtoD/DtoH/DtoD with internally synchronized native ranges and serialized native allocation lifecycle (implementation only).
- [x] Context-local stream/event lifecycle and kernel launch parallel dispatch with short token allocator lock (implementation only).
- [x] Shared process gate and deadlock-avoiding two-context locking for staged peer transfers; same-context path locks once (implementation only).
- [x] Context-local module loading/unloading, function lookup, parameter query and schema registration under shared gate and token allocator lock (implementation only).
- [ ] Verify concurrent memory, sync, launch, module lifecycle and peer copies over TLS, fault isolation; audit context lifecycle lock scope.
- [ ] Multi-GPU model/pipeline parallelism; NCCL interoperability.
- [ ] RDMA and GPUDirect capability detection, fallback and benchmarks.
- [ ] NVML proxy; Windows packaging; optional kernel modules only when justified.
- [ ] HIP and Level Zero backends; security audit and license review.

- [x] Replace failing Windows CUDA network installer with official versioned redistributable archives, SHA-256 verification and header/compiler checks (CI verification pending).

- [x] Windows CUDA archive setup and CMake configuration verified in CI #5; fix MSVC C2375 by using an explicit version-aware module-definition export list (rebuild pending).

- [x] Windows CUDA 12.8.1 CI #6 compiled and linked all targets and passed 34/34 GPU-free CTests; final export check falsely rejected Debug incremental-link annotations.
- [x] Correct Windows dumpbin export parsing and compare full generated DEF export set (CI rerun pending).

- [x] Native CUDA page-locked host allocation/free with exact base and context ownership, pre-reserved quota, exports and tests (implementation only).
- [ ] Remote-only pinned staging and server-side DMA registration; host register/unregister, portable/mapped flags, async transfer leases and completion tracking; recover uncertain native allocation on poisoned context and test actual hardware.

- [x] Move-only host allocation leases with checked owner/range, reference accounting and free rejection while leased; GPU-free lifetime tests (foundation only).
- [ ] Integrate host and device leases into real async submissions and completion, including failed/uncertain completion quarantine; serialize ledger access for shared-gate submissions.

- [x] Per-context device allocation-base leases for native and remote ranges, free/reset/close guards, remote primary retain preservation on rejected close and native primary live-allocation guard (foundation only).
- [ ] Wire leases into async completion tracking and quarantine; verify real submissions, synchronization, error paths and device free semantics.

- [x] Bounded context-owned transfer completion ledger, monotonic tickets, reserved/submitted/uncertain transitions, confirmed stream/context fences and lease retention tests (foundation only).
- [ ] Integrate real native async transfer submissions and successful synchronization fences; stable stream identity, host ledger synchronization, stream destroy policy and uncertain failure recovery. Remote async protocol remains pending.

- [x] Tagged stable legacy/explicit/per-thread completion stream identities; successful stream/context fences release tracked leases under host ledger mutex, failed fences retain them, pending explicit stream destroy rejected (foundation integration).
- [ ] Actual native async enqueue, host lease acquisition under mutex, PTDS ABI and event-generation completion; GPU hardware validation.

- [x] Native HtoD/DtoH/DtoD async v2 enqueue with typed optional driver symbols, full-range validation, pre-reserved leases, completion fences and conservative uncertain submission retention (implementation only).
- [ ] Native async integration hardware test, event/query retirement, standard free semantics, remote async staging/protocol, pageable host handling and poisoned context recovery.

- [x] Event record snapshots of stream/ticket prefix, successful event synchronize retires only covered leases, failed record invalidates snapshot, re-record and later-submission tests (implementation only).
- [ ] Native stream/event query APIs and hardware validation; transitive event-wait dependencies and remote async completion semantics remain pending.

- [x] Native cuStreamQuery/cuEventQuery via optional driver symbols; successful queries retire covered leases, NOT_READY retains state, other errors quarantine; resolver and manual polling tests (implementation only).
- [ ] Remote nonblocking query RPC and status mapping, actual hardware query validation and async remote transfers.

- [x] Opt-in remote server CUDA pinned staging for synchronous transfers, lazy 1 MiB/session and process-wide 64 MiB budget, fence before reuse, quarantine on uncertain failure (implementation only).
- [ ] Remote client pinned allocation and async protocol, per-stream staging pools and nonblocking completion, real GPU tests and performance tuning.

- [x] Opt-in remote client OS-locked host allocation, page-rounded quota, distinct CUDA/OS allocation kind and cleanup after disconnect; GPU-free OS tests (implementation only).
- [ ] Remote async transfer protocol and DMA staging; no CUDA or RDMA registration of client OS-locked pages, hardware and network tests pending.

- [x] Negotiated remote stream/event query RPC (feature_sync_query), typed NOT_READY wire result, dispatcher/session/backend/client/proxy wiring and GPU-free protocol tests (implementation only).
- [ ] Remote async enqueue/data collection protocol and server-side DMA lifetime tracking; real TLS/GPU query test and fault injection.

- [x] Negotiated remote DtoD async enqueue opcode, typed native CUDA dispatch, bounded server and client lease tracking, query/event/context retirement and free/stream guards (implementation only).
- [ ] Real GPU/TLS DtoD async test, disconnect and uncertain completion recovery, remote HtoD/DtoH staging protocol and server-side host lifetime management.

- [x] Negotiated single-frame remote HtoD async enqueue, bounded per-session pinned DMA slots, private completion events and client/server leases (implementation only).
- [ ] Multi-frame atomic/partial submission handling, remote DtoH collection, staging quarantine recovery and actual TLS/GPU validation.

- [x] Remote DtoH async server DMA slots and negotiated enqueue/collect RPC, monotonic tickets, exact-size collection, source lease until collection, GPU-free dispatcher tests (transport layer only).
- [ ] Connect DtoH RPC to CUDA proxy host destination writeback before successful stream/event/context fence; preserve ordering and lease lifetime on failed collection, handle overlapping host destinations; real hardware test.

- [x] Remote DtoH proxy writeback before successful matching stream/event/context fence, protected host destinations, no generic fence retirement before collection; server stream destroy guard (restricted implementation).
- [ ] Remove conservative single-stream and event-wait restrictions with dependency tracking, multi-frame transfers, failure recovery, full TLS/GPU integration and performance tests.

- [x] Bounded explicit-stream event dependency ticket snapshots, transitive wait propagation, remote DtoH collection via dependent stream/event fence, overlap protection and uncertainty guard (restricted initial implementation).
- [ ] Track implicit legacy/default stream ordering, retire transitive server/client device leases, remove synchronous host copy restrictions, GPU/TLS validation and multi-frame transfer support.

- [x] Submission-time implicit legacy/blocking stream dependency snapshots for remote async copies, event record/wait and kernel launch, with conservative ambiguous-fence guards (initial implementation).
- [ ] Verify legacy stream fence semantics on hardware; remove untracked mixed-fence and synchronous-copy restrictions, retire transitive device leases on both peers, multi-frame async transfers.

- [x] Fix GCC nested TicketSet default-argument build failure; negotiated server/client transitive lease retirement, exact ticket sets, command dependency publication and partial fence uncertainty guard (implementation only).
- [ ] Verify real GPU/TLS transitive retirement, sync-copy restrictions, multi-frame async and uncertain disconnect recovery.

- [x] Remote synchronous HtoD/DtoH/DtoD conservatively drain pending tracked work and host writebacks before copy, post-copy context fence, negotiated server fence and single client deadline (implementation only).
- [ ] Optimize synchronous ordering to stream-scoped fences where safe; multi-frame async transfer, network/hardware validation and disconnect recovery.

- [x] Bounded multi-frame remote HtoD async upload (up to eight chunks, one absolute deadline, acknowledged prefix accounting and whole-range lease on partial/uncertain failure; initial implementation).
- [ ] Large HtoD beyond eight chunks, pool backpressure/credit protocol without partial submission, multi-frame DtoH, real GPU/TLS tests and bandwidth measurements.

- [x] Bounded multi-frame Remote DtoH async enqueue/collection with up to eight segment tickets, whole-range host/device leases, definite-prefix recovery and ambiguous-segment quarantine (initial implementation).
- [ ] Large transfers beyond eight chunks, credit/backpressure protocol, recover unknown download tickets and real TLS/GPU tests.

- [x] Negotiated transfer-credit observation RPC, reusable upload slots and download collection capacity, tracker/global pinned-budget limits, validated client response (initial implementation).
- [ ] Actual credit reservations/backpressure, client integration and streaming transfers beyond eight chunks; credit observations are advisory, not grants.

- [x] Negotiated staging reservation RPC materializes session-owned idle pinned buffers and private events under atomic global budget; enqueue prefers existing allocations, validates session capacity (initial preallocation phase).
- [ ] Client-side reservation integration, stream-aware transfer credit consumption and backpressure, larger-than-eight-chunk streaming and idle pool reclamation.

- [x] CUDA proxy automatic negotiated pinned staging preallocation before remote HtoD/DtoH submission, exact chunk counts, common RPC deadline and safe cancellation on preallocation failure.
- [ ] Dynamic bounded backpressure and larger streaming transfers; integration fault-injection and real GPU verification.

- [x] Credit-driven bounded HtoD upload waves with per-wave staging reservation, deadline-bounded credit polling, up to 64 chunks per API call (initial streaming implementation).
- [ ] Server ledger reclamation without context fences, DtoH streaming beyond eight chunks, fair idle staging reclamation and real GPU/TLS throughput tests.

- [x] Server HtoD private-event completion reaps exact tracker tickets before slot reuse, restores upload credits without a context-wide fence, and ignores previously fence-retired IDs; GPU-free >128 submission test.
- [ ] DtoD private completion reclamation, DtoH streaming and client-side logical ticket reclamation, actual TLS/GPU performance and fault testing.

- [x] DtoD private-event auto retirement with bounded 32-event pool, exact monotonic ticket reporting and explicit-fence overflow fallback; GPU-free >128-copy and failure tests (initial implementation).
- [ ] DtoH large streaming, client logical completion reclamation, overflow DtoD automatic recovery and real GPU validation.

- [x] Credit-driven DtoH streaming up to 64 chunks, early private-ticket collection into bounded client scratch, deferred host visibility and whole-range lease protection (initial implementation).
- [ ] Client logical ticket reclamation, larger transfer caps, full asynchronous host progress, idle pool reclamation, real GPU/TLS and failure testing.

- [x] Remote client tracker-pressure reclamation via nonblocking exact-stream query; retire submitted non-writeback tickets only, preserve uncertain and deferred DtoH leases, share submission deadline.
- [ ] Per-transfer client completion IDs, proactive bounded polling, native path reclamation, DtoH visibility/recovery and real GPU validation.

- [x] Separate bounded streaming limits: HtoD 256 MiB/1024 chunks, DtoH 128 MiB/512 chunks, independent byte/request caps, no new enqueue after local deadline expiration, and 1024-chunk planner regression test.
- [x] Configurable remote async transfer byte caps, enqueue deadline and process-wide deferred DtoH scratch budget; parser boundary assertions and concurrent budget CTest registered (implementation only; build/test pending).
- [x] Completed CUDA staging buffer reclamation under 75% shared budget pressure and 30-second expiry on owner-thread credit queries (initial implementation only).
- [ ] Owner-thread periodic idle reclamation even without incoming RPCs; reservation lifetime and fairness across sessions, synchronous staging cache reclamation, configurable thresholds and GPU-free regression coverage.
- [ ] Full host-asynchronous scheduling, proactive bounded polling and exact completion IDs; preserve deferred DtoH visibility and uncertain lease protection.
- [ ] Build and execute new CTests on supported platforms; real TLS/GPU throughput including >64 MiB transfers, fault injection and memory budget validation.

- [x] TLS owner-thread idle maintenance regression: wait for callback before sending a frame and verify successful frame receipt (Linux TLS-enabled GPU-free build: 41/41 CTests passed on source snapshot with regression applied; Windows and CUDA hardware pending).

- [x] GPU-free session idle-maintenance regression: exact upload/copy completion retirement, pending copy and uncollected download lease retention, and maintenance error propagation. CUDA staging free failures now propagate from periodic maintenance and upload reaping while quarantining the affected slot and retaining its budget charge.
- [x] Linux TLS-enabled Release build and 41/41 CTests passed for this snapshot (including idle-maintenance regression).
- [ ] Validate actual CUDA staging free failures, reservation fairness and expiry under concurrent authenticated sessions; Windows/CUDA proxy and hardware validation remain pending.

- [x] Distinguish fresh staging reservations from completed caches; bounded non-renewing pressure grace, full-budget cache reclamation with fixed quotas, sticky staging free failure after successful DtoH collection, and GPU-free reclaim policy checks.
- [ ] Validate reservation pressure grace and deferred cleanup failure on real CUDA/TLS sessions; hardware FIFO validation remains pending.
- [x] Atomically charge all missing pinned staging chunks in one global CAS after owner-thread slot selection; publish reservation flags only after complete materialization. On driver failure release unused charges and reclaim confirmed new buffers, retaining quarantined charges. Fixed/adaptive quota and concurrent batch contention tests: Linux TLS Release 41/41 CTests passed.
- [ ] Test real CUDA allocation/rollback failures and concurrent TLS sessions. Credit observations remain advisory.
- [x] Bounded FIFO admission for new pinned staging charges (64 session waiters, 3-second non-renewing expiry); cancel on session teardown, incompatible request or local quota/ledger denial. Advisory credits no longer reject contended explicit reservations before admission; client retries limit replies within a 2.5-second window and its RPC deadline. GPU-free FIFO/expiry/disconnect and session-ledger regressions; Linux TLS Release 41/41 CTests passed.
- [x] Add negotiated staging control (feature bit 1048576, opcode 64): idempotent owner-session FIFO cancellation, distinct staging_busy status for shared admission contention, legacy limit mapping, client bounded retry/cancel and CUDA proxy mapping. Add GPU-free admission and dispatcher compatibility regressions.
- [ ] Run the new regressions and end-to-end TLS client cancellation/retry tests; verify actual CUDA/TLS multi-session fairness, pressure reclaim latency and driver rollback. Cached reuse and requests that never reach admission are not FIFO-ordered.

- [x] Add mutual-TLS integration coverage for negotiated staging retry, immediate local quota denial, retry-window cancellation, idempotent explicit cancellation, session reuse and legacy feature fallback. Keep the retry admission cutoff separate from the caller's transport deadline to avoid disconnecting solely due to a local retry window.
- [ ] Confirm new TLS regressions in CI and cover malformed staging replies, deadline exhaustion and multi-session real CUDA contention before claiming end-to-end hardware support.

- [x] Fix Windows TLS build error C2589/C2059 caused by the Windows min macro in the OpenSSL include chain; define NOMINMAX before includes in tls.cpp (Windows CI verification pending).
- [x] Add negotiated per-submission HtoD/DtoD receipts and exact transfer query (feature 2097152, opcode 65) in server session, dispatcher and RemoteMemory. Bounded 512-entry identity history, no false completion for unissued/evicted IDs, no-op DtoD sentinel, legacy reply compatibility; add GPU-free dispatcher and mutual-TLS tests.
- [x] Receipt transport and Windows TLS fix: Core and CUDA proxy GPU-free workflows passed for 3306850 (including Windows CUDA build).
- [x] Negotiate receipts in CUDA proxy; preallocate per-logical-transfer receipt storage before DMA; aggregate all HtoD chunk acknowledgements, track DtoD receipt, and use a bounded exact-query first pass on tracker pressure with stream-fence fallback. Preserve uncertain submissions and deferred DtoH writeback leases. Add ledger and multi-chunk mutual-TLS regressions.
- [ ] Confirm proxy integration regressions in CI; add fair proactive polling outside tracker pressure, batched query RPC, fault injection and real GPU tests. Long transfers may evict earlier receipts; retain leases until an explicit positive fence in that case.

- [x] Add negotiated batch receipt query (feature 4194304, opcode 66, at most 32 IDs and bounded by frame size); reap backend completion events at most once per direction per batch. Validate all response statuses before exposing any result. Preserve single-ID fallback for older peers.
- [x] Add round-robin receipt selection across logical tickets and cooperative proactive polling at 32 occupied ledger entries for batch-capable remote peers. Do not query whole streams on proactive passes with free capacity; pressure fallback remains. Add GPU-free fairness, mixed-result/invalid-frame and TLS batch regressions.
- [ ] Verify these regressions in CI; tune the provisional proactive threshold and batch size with real hardware and network measurements. Fully asynchronous idle progress, native polling and independent host scheduling remain pending.

- [x] Add try-shared lifecycle admission and round-robin nonblocking context selection; opt-in Linux idle progress worker (`RINFABRIC_IDLE_PROGRESS=1`) with one batch receipt query per 20 ms pass and a 1 s RPC deadline. Stop/join before state destruction or on final context close; skip busy/native/uncertain contexts; no stream fallback or DtoH writeback from worker. Add GPU-free lifecycle and progress tests.
- [ ] Verify idle worker CI and actual remote CUDA behavior, including slow/disconnected peers, latency and process lifecycle; design Windows loader-safe worker shutdown and fork/unload policy before enabling by default. Native progress and independent host submission scheduling remain pending.

- [x] Add bounded native stream-query reclamation: up to eight queries at async submission boundaries with 32 occupied tickets, and one query per opt-in Linux idle tick. Rotate stream candidates; use native context push/pop verification, exact logical stream identity, and retain uncertain tickets. Foreign PTDS is never queried; cooperative owner thread may query its own PTDS. Add GPU-free selection/lease regressions and an opt-in native hardware smoke mode without public fences.
- [ ] Verify native progress CI and hardware smoke; tune query budgets, cover PTDS owner exit, prior asynchronous errors and shared primary contexts. Per-transfer native private events, Windows idle lifecycle, fork/unload and full independent host submission remain pending.

- [x] Add opt-in native private completion events (`RINFABRIC_NATIVE_PRIVATE_EVENTS=1`): bounded context-owned event table, create before DMA and record on the original submitting stream/thread, exact ticket retirement via event query with verified context restoration, public-fence cleanup and quarantine on ambiguous destroy. Background polling can now retire PTDS via a recorded event without querying another thread's stream. Add GPU-free event ownership/capacity tests and optional PTDS hardware smoke.
- [ ] Verify private-event mode CI and actual GPU failure injection, PTDS owner exit and primary-context cleanup. Native private events remain experimental; bounded cleanup and query budgets require performance measurements. Windows idle lifecycle and fully asynchronous host submission remain pending.

- [x] Move large transfer completion test ledgers to heap allocation, matching production context ownership, after Windows Core CI 532ef44 reported SEGFAULT in async_transfer_completion and async_transfer_budget_concurrency while both Linux jobs passed. Fixed-size dependency tables accumulating in the test main stack frame are the suspected cause; confirm in Windows CI before closing this regression.

- [x] Core CI for 68d07ee passed on Windows and Linux (TLS on/off), including the heap-allocated completion ledger tests; no hardware validation implied.
- [x] Implement standalone host submission lane: bounded FIFO (64 jobs including executing work), caller-selected byte budget, monotonic admission IDs, futures for submission outcome, queued cancellation and expiry, explicit close/stop/join, no automatic replay on exceptions. GPU-free FIFO/quota/cancel/expiry/shutdown tests.
- [ ] Integrate one lane per remote context with owned staging payloads and transfer leases; define enqueue-vs-GPU completion, fence ordering and async error propagation, drain before reset/close, preserve deferred DtoH and PTDS identity. Do not enable proxy queued submissions or Windows DLL workers until lifecycle integration is complete.

- [x] Connect host submission lane to opt-in Linux remote DtoD async (`RINFABRIC_HOST_ASYNC_D2D=1`, receipt/dependency/sync capabilities required). One outstanding CPU-side handoff per context; pre-reserved device leases and scalar arguments, independent RPC dispatch, return on queue acceptance, finalize enqueue outcome before any subsequent guarded context/pair/lifecycle operation. Idle worker finalizes only ready futures; delayed errors surface on next guard, uncertain submissions retain leases. Add optional parallel-memory hardware smoke path.
- [ ] Verify DtoD integration in CI and actual remote GPU/TLS, including delayed error, disconnect, event order and teardown; replace single-handoff drain with multiple ordered commands and integrate owned HtoD/DtoH, kernels and fences. Linux opt-in only; Windows loader-safe lifecycle remains pending.

- [x] Expand experimental Linux remote DtoD handoff to a fixed 16-entry same-logical-stream FIFO; finalize ready prefix in order, drain before stream changes, public operations or capacity exhaustion, avoid connection reads/polling while a lane owns it. Fail-stop queue cancels unclaimed suffix on rejected/uncertain/expired dispatch and disables lane after reporting the first delayed error, retaining ambiguous leases. Add deterministic GPU-free fail-stop regressions and 17-copy PTDS hardware smoke sequence.
- [ ] Verify same-stream pipeline CI and hardware/fault injection; expand to cross-stream speculative dependency planning, multi-request wire transport and owned HtoD/DtoH payloads, kernel/fence integration. Windows worker remains disabled.

- [x] Extend the opt-in Linux DtoD host pipeline to multiple cached logical streams (legacy, explicit blocking and cached PTDS). Reserve/pin dependency destinations before queue admission, compute implicit dependency snapshots from the acknowledged FIFO prefix immediately before marking each ticket submitted, and release pins on cancellation/finalization. Drain before uncached PTDS creation, public operations and capacity exhaustion. Add GPU-free dependency/pin exhaustion regressions and a mixed-stream hardware smoke sequence.
- [ ] Confirm mixed-stream pipeline CI and hardware semantics, including failure injection and PTDS lifecycle; integrate owned HtoD/DtoH payloads and kernel/event commands. Wire still dispatches sequential RPCs; Windows workers remain disabled.

- [x] Integrate opt-in owned HtoD snapshots into the Linux DtoD host pipeline (`RINFABRIC_HOST_ASYNC_H2D=1` together with `RINFABRIC_HOST_ASYNC_D2D=1`, negotiated HtoD/receipt support). Bound snapshot bytes to 16 MiB per context including ready-but-unfinalized jobs; drain on aggregate pressure, use existing direct submission for larger individual transfers. Worker writes private receipt arrays, finalizer copies only positive full acknowledgements to preallocated ledger slots. Preserve host/device leases, reject overlapping deferred writebacks, stop suffix on partial/ambiguous upload. Add GPU-free snapshot and outcome tests plus optional pinned HtoD-to-DtoD hardware smoke.
- [ ] Verify HtoD pipeline CI and real GPU/TLS fault injection; measure snapshot copy overhead and tune aggregate process budget. DtoH and kernel/event queue integration, Windows lifecycle and wire multiplexing remain pending.

- [x] Add opt-in Linux queued DtoH (`RINFABRIC_HOST_ASYNC_D2H=1` with DtoD flag): up to eight chunks, worker-private bounded receipt segments, reservation before DMA on lane, pinned destination/device leases and overlap checks before admission. Finalizer imports metadata in FIFO order; only public positive fences collect bytes. Partial/unknown replies stop suffix and keep leases; ambiguous segments use zero IDs. Larger streaming downloads retain direct path. Add GPU-free reservation/partial/duplicate/exception and deferred publication tests plus hardware smoke.
- [ ] Confirm queued DtoH CI and real GPU/TLS; extend to streamed DtoH with independently owned scratch, add kernel/event queue integration, Windows lifecycle, and wire multiplexing.

- [x] Core and CUDA proxy GPU-free CI passed for 9d39ea8 (bounded DtoH integration).
- [x] Integrate experimental Linux kernel launch into the shared 16-entry host FIFO (`RINFABRIC_HOST_ASYNC_KERNEL=1` with DtoD and trusted-kernel flags). Own fixed-size marshalled argument values, validate wire/shape before admission, pin dependency destinations, publish only acknowledged prefix, stop on any backend error. No transfer receipt for kernels; existing server free/unload GPU fences and client drain guard lifetime. Add GPU-free argument snapshot/validation and optional repeated kernel hardware smoke.
- [ ] Verify queued kernel CI and real GPU/TLS; add event record/wait FIFO integration and per-kernel GPU completion tracking if required. Streaming DtoH, Windows worker lifecycle and wire multiplexing remain pending.

- [x] Add opt-in Linux event record/wait to the shared host FIFO (`RINFABRIC_HOST_ASYNC_EVENTS=1` with DtoD flag and negotiated sync). Pin dependency destinations, resolve event generations in acknowledgement order, preserve old snapshot on unexecuted record, invalidate on ambiguous record, never mark reserved suffix tickets uncertain. Drain before public queries/fences and object destruction. Add GPU-free generation/re-record/cancellation tests and mixed kernel/event hardware smoke.
- [ ] Verify queued event CI and real GPU/TLS including failed re-record, dependency retirement and DtoH writeback; add batched wire submission and streamed DtoH, Windows worker lifecycle. Event query/synchronize remain direct after drain.

- [x] Add negotiated v1 submission batch RPC (opcode 67, feature bit 8388608) for up to 16 fixed-width DtoD/event record/event wait commands. Validate entire frame before execution; explicit attempted prefix, first failure and skipped suffix; strict client validation of statuses/receipts before publication, no replay on lost response. Server advertises capability; GPU-free dispatcher and authenticated TLS tests added.
- [ ] Connect host FIFO to RemoteMemory submission batches (group eligible commands, resolve wire handles safely, finalize per-command receipt/status; preserve individual absolute deadlines). Extend allowlist to kernel and staged transfers with bounded variable payloads. Validate current CI and hardware; actual automatic batching not yet connected.

- [x] Connect negotiated submission batch v1 to opt-in Linux host FIFO (`RINFABRIC_HOST_ASYNC_BATCH=1` with DtoD flag). Opportunistically group contiguous DtoD/event commands up to 16 and negotiated frame bounds, preserve ordinary task barriers, use earliest transport deadline, resolve wire handles before admission, and finalize individual outcomes/receipts. Lost or malformed replies retain uncertain leases for the entire claimed batch; validated skipped suffix cancels, never replay. Add GPU-free grouping/deadline/failure/barrier regression tests. Previous 4eb61e2 Core and CUDA proxy CI passed.
- [ ] Verify automatic batch integration CI and hardware/latency; extend protocol to variable-length kernel and staged transfer records, add explicit performance counters and independent transport multiplexing. No change to Windows worker policy.

- [x] Add negotiated variable-length submission batch v2 (opcode 68, feature 16777216), preserving v1 wire format. Kernel records carry owned typed arguments and shape, up to 64 arguments; capability/shape/length validation precedes any dispatch. Shared fail-stop response and server session methods. Proxy groups kernels with DtoD/events within actual negotiated byte limits, falls back to direct kernel RPC for v1/oversize. Add GPU-free wire and grouping tests plus v1/v2 authenticated TLS DtoD coverage.
- [ ] Validate v2 CI and real GPU mixed kernel batch; extend staged transfer commands, add transport metrics and multiplexing. No per-kernel GPU completion receipt yet.

- [x] Extend negotiated batch v2 with single-chunk staged HtoD/DtoH (feature 33554432, separate opt-in `RINFABRIC_HOST_ASYNC_BATCH_STAGING=1`). Reuse immutable upload snapshot, preserve per-context byte quota, reserve one staging slot immediately before each command on server, cancel contention waiter and fail-stop without replay. Distinguish download collection IDs from exact copy/upload receipts; import DtoH segment on context owner and collect only after public fence. Multi-chunk and oversize transfers remain ordinary FIFO barriers. Add fake-backend mixed batch, malformed suffix, reservation contention, separate-ID and TLS upload regression tests.
- [ ] Validate staged batching CI and real GPU under quota/latency pressure; add multi-chunk batch support with explicit per-transfer partial results and reservation waves. Transport counters, multiplexing and streamed DtoH queue integration remain pending.

- [x] Add opt-in multi-chunk staged batch waves for queued HtoD and bounded DtoH (`RINFABRIC_HOST_ASYNC_BATCH_WAVES=1` plus staged batching). Preserve logical chunk boundaries and preallocated receipt counts; alias immutable upload slices, group up to eight records by request/reply frame limits, retain validated prefix on failure, no replay. DtoH imports collection IDs only, with an uncollectable marker for ambiguous suffix. Multi-chunk jobs remain FIFO barriers; if two records cannot fit initially, use existing direct path. Add GPU-free wave sizing, lost second reply, partial rejection, cross-wave receipt regression and unknown download tests.
- [ ] Validate wave CI and real GPU; add independently owned streaming DtoH scratch/collection and performance counters. Per-record server admission still fails fast under contention; no atomic wave reservation or retry. Multi-chunk mixing with other logical jobs is not implemented.

- [x] Integrate opt-in queued streaming DtoH (`RINFABRIC_HOST_ASYNC_STREAM_DOWNLOAD=1` with DtoD/DtoH queue flags). Preallocate worker-private DeferredDownload using the same process-wide scratch budget, reserve credit-bounded waves, collect intermediate waves privately, leave final IDs for public synchronization. Move scratch ownership into reserved ledger on FIFO finalization, preserving acknowledged prefix and uncollectable marker for ambiguous submission/collection; never replay a consumed ID. GPU-free regression covers multi-wave success, partial submission loss, collection loss, zero credits, lease/budget and public writeback.
- [ ] Validate queued streaming DtoH CI and real GPU under quota pressure; add batched streamed submission/collection and transport counters. Latest pre-change Core CI passed after TLS fixture repair; CUDA proxy verification pending.

- [x] Connect queued streamed DtoH wave submission to negotiated staged batch v2 when the existing batch-wave flags are enabled. Observe download credits, bound each wave to eight records, use per-record server reservation without duplicate client reserve; singletons or undersized frames retain the ordinary path. Validate cross-wave IDs and byte prefix before importing evidence, retain uncollectable marker on ambiguous submission, never retry. Add GPU-free success, partial rejection, lost reply, duplicate ID and malformed-prefix regressions.
- [ ] Add batch download collection with an explicit consumed-prefix/payload contract and frame bounds; validate streamed batch CI and real GPU, atomic wave reservation, metrics and transport multiplexing. Collection remains individual RPCs.

- [x] Add negotiated download collection batch (opcode 69, feature 67108864). Up to eight unique ID/size records; full envelope validation and response allocation before destructive collection. Fixed response slots with status and requested payload length, zero padding for failed/skipped slots, fail-stop on first non-success; validate whole vector before publishing consumed prefix. Integrate private intermediate-wave scratch collection in queued streamed DtoH with separate `RINFABRIC_HOST_ASYNC_BATCH_COLLECT=1` opt-in, frame-aware smaller chunks and singleton fallback on explicit not-ready. No retry after ambiguous collection. Add dispatcher, mTLS and worker prefix/loss tests.
- [ ] Verify collection batch CI and real GPU throughput, extend batching to final public-fence collection, add atomic wave reservation and performance metrics. Fixed padding trades response bandwidth for predictable bounded frame size; no multiplexing.

- [x] Preserve explicit `not_ready` in collection batch server/client validation (previous CI failures in sync_rpc_dispatch and tls_mutual). Extend batch collection to final public-fence writeback: only contiguous live segments in a covered logical slot, bounded by negotiated frame, validated prefix retired exactly once; explicit not-ready retains the unconsumed suffix, ambiguous or malformed response blocks the slot. Context, stream and event fence paths share this implementation; singleton fallback retained. Add GPU-free dependency isolation, partial retry, frame-prefix and ambiguous response regression coverage.
- [ ] Verify final collection CI and hardware throughput, add atomic wave staging reservation, metrics and transport multiplexing. Final batching does not combine separate logical tickets or change existing fence semantics.

- [x] Negotiate scoped atomic staging-wave admission (feature 134217728, existing opcode 68). Group contiguous same-direction staged records into runs of at most eight; use existing CUDA pinned-budget atomic allocation before first DMA, enforce reserved-slot-only consumption, and release unused grants on completion/failure via RAII. Preserve prior successful prefixes and legacy per-record admission. Unused buffers become normal reclaimable charged caches, not immediate frees; no rollback of submitted DMA or atomic mixed-direction admission. Add fake-backend grant-count, quota denial and partial failure regressions. Pre-change Core and CUDA proxy CI both passed.
- [ ] Verify wave admission CI and real GPU contention/pressure behavior; add CUDA backend-specific reserved-slot tests, mixed-direction atomic admission if justified, transport metrics/benchmarks and multiplexing.

- [x] Add owner-thread per-session RPC metrics: attempted exchanges, complete application frame bytes/counts, outer I/O/status failures, latency sum/max/fixed bins, submission/collection batch requested and validated record counts, skipped submissions, partial and not-ready collections. Opt-in JSON summary on session destruction (`RINFABRIC_RPC_METRICS=1`); no wire change or sensitive payloads. Add authenticated fake-backend loopback benchmark comparing eight direct DtoD calls with one v2 batch, exact count/byte regression assertions, and partial collection metrics regression.
- [ ] Verify metrics CI, add host queue wait/depth/formation and pinned/scratch memory high-water counters, hardware and network throughput benchmarks, then transport multiplexing. Current metrics exclude TLS/TCP overhead, GPU time and local validation failures; no speedup claim.

- [x] Add queue telemetry: accepted/claimed jobs, admission and final-outcome counters, eligible dispatches, batch groups/jobs and singleton dispatches, admission-to-claim latency sum/max, worker busy time and lane lifetime, outstanding/charged-byte high-water marks. Snapshot under existing queue mutex; JSON on joined lane teardown via RINFABRIC_RPC_METRICS. Add process/session pinned charged high-water, process deferred scratch charged high-water, context retained upload snapshot high-water and opt-in teardown summaries. Deterministic queue accounting and concurrent budget regressions; no wire change.
- [ ] Verify telemetry CI and measure real GPU/network workloads. Add repeated workload benchmark with hardware and network configuration capture; then design transport multiplexing. Counters report charged memory, not GPU VRAM/RSS or allocator overhead; no performance claim.

- [x] Add manual hardware/network benchmark executables: authenticated direct RPC DtoD sequential vs batch-v2 paired samples, and remote-only CUDA proxy DtoD/async HtoD-DtoD-DtoH workloads with caller-configured queue/batch flags. Bound arguments and allocations, separate warmups, use fresh nonzero input and poisoned destination, verify every sample, separate API submission and public-fence time, report JSONL and completion marker. Build in normal TLS/proxy configurations; never register real hardware runs as GPU-free tests. Repair Windows queue test stack pressure by moving large fixtures to heap (CI confirmation pending).
- [ ] Run real remote GPU comparisons, capture environment/actual negotiation/diagnostics, calculate throughput and tail latency over repeated runs; implement multiplexed transport with bounded inflight requests, single connection owner and failure semantics. No hardware results yet.

- [x] Add first bounded ordered RPC pipelining path for transfer receipt queries (feature 268435456; existing opcode 65). One TLS owner sends up to eight small requests before reading responses; strictly validate ordered request IDs and complete status vector before publishing any query evidence, close on malformed/lost/fatal reply, never replay. Opt-in selection via RINFABRIC_RPC_QUERY_PIPELINE=1, preserve default batched query path. Add pipeline metrics, authenticated loopback comparison and fault tests including a peer that withholds replies until the full window arrives.
- [ ] Verify CI and real network timings. Extend transport pipelining to other independent bounded operations only after defining dependency/failure semantics, then design asynchronous bidirectional scheduler with byte credits and out-of-order demultiplexing. Existing server executes FIFO; no concurrent SSL access, parallel CUDA execution, destructive operations or arbitrary multiplexing implemented yet.

- [x] Generalize the ordered read pipeline into one bounded owner-thread window executor shared by receipt queries and synchronous DtoH. Negotiate read-pipeline feature 536870912; existing download opcode 36, up to eight requests, at most 1 MiB per payload and 8 MiB total expected payload per window. Restrict read allocation to each expected reply size; publish validated contiguous byte prefix only, close connection on failure, never replay. Opt-in RINFABRIC_RPC_READ_PIPELINE=1 on production download_all, legacy fallback. Add authenticated multi-window real-dispatch fake-backend and malformed/lost/rejected response tests; record requested flags in proxy benchmark.
- [ ] Verify read pipeline CI and real hardware/network timings. Add fail-stop protocol for pipelined mutating operations before enabling uploads/launches; bidirectional scheduler with bounded byte credits and out-of-order response demultiplexing remain pending. Previous query pipeline Core CI passed; CUDA proxy CI pending at inspection.

- [x] Implement negotiated fail-stop synchronous HtoD pipeline (feature 1073741824, opcode 70). A contiguous window of up to eight bounded chunks has explicit repeated handle/offset/count/index/total; full destination-window range checked before first write. Reject malformed or interleaved records, skip remaining well-formed records after first execution failure, and drain/validate skipped responses before reuse. Count only acknowledged bytes; disconnect on ambiguous or driver-error outcome; never replay. Integrate opt-in RINFABRIC_RPC_WRITE_PIPELINE=1 into production upload_all and capability negotiation; legacy fallback. Add dispatcher, mTLS multi-window data verification, failure, malformed suffix and lost reply regressions.
- [ ] Verify write pipeline CI and real hardware/network throughput; extend fail-stop contract to DtoD and other mutating operations, then implement a bounded bidirectional scheduler. Current HtoD window is not transactional; prior accepted writes cannot be rolled back, failing chunk may have changed, and only one direction has large payloads. Feature word has only bit 31 remaining; design capability extensibility before exhausting it.

- [x] Extend capability negotiation without changing the legacy 12-byte HELLO/WELCOME. Reserve legacy bit 31 as a mutual extension marker; negotiate up to eight additional 32-bit words using versioned, canonical bounded extension HELLO/WELCOME (opcodes 3/4, handshake ID 1). Intersect offered bits, reject unsolicited bits, invalid lengths/versions and missing required extensions; retain application ID 2 and legacy fallback only when marker absent. Wire into production memory server and CUDA proxy. Add codec and mTLS compatibility/fault coverage. No operation bits advertised until implemented.
- [ ] Verify extension negotiation CI; use extended bit registry for fail-stop DtoD and asynchronous command windows, then bounded bidirectional scheduling and out-of-order response routing. Previous write-window Core CI passed; CUDA proxy and real GPU verification remain pending.

- [x] Implement opt-in ordered fail-stop asynchronous DtoD command windows (extension word 0 bit 0, opcode 71). Bounded 2–8 homogeneous copy submissions in the existing batch client, consecutive IDs, per-record execution status/receipt, skipped suffix and all-or-none evidence publication. Production server/proxy negotiate the extension; existing mixed/larger batches remain unchanged. Add dispatcher regressions for negotiation, no-op, invalid handle, skipped suffix and interleaving rejection (implementation only).
- [ ] Compile and run GPU-free CI, add authenticated TLS success/lost/malformed reply and real GPU tests for DtoD windows; measure against ordinary batches. General bidirectional scheduling, byte credits and out-of-order routing remain pending.

- [x] Extend ordered windows to mixed DtoD/event record/event wait/kernel launch (extension word 0 bit 1, opcode 72). Preserve opcode 71, share fail-stop/receipt validation, reject mixed wire windows, gate kernels by existing capabilities, bound variable arguments and exclude staged transfers. Add opt-in RINFABRIC_RPC_COMMAND_WINDOW production batch selection and explicit client API, authenticated fake-backend partial-rejection and negotiation fallback tests (implementation only).
- [ ] Verify mixed-window CI, add successful event/kernel dispatch and malformed/lost response tests; benchmark against existing batch and implement bounded bidirectional scheduler with credits. Staged DMA and out-of-order responses remain separate pending work.

- [x] Add negotiated read-only credit scheduler (extension word 0 bit 2) with sliding bounded request/reply byte charges, single TLS owner, ID-first reply allocation and out-of-order demultiplexing. Hold buffered replies/credits until contiguous publication; close on unknown/duplicate/unsent IDs or loss. Opt-in production query/download selection, telemetry, authenticated real-dispatch and out-of-order/credit/loss regressions (implementation only). Existing FIFO server remains unchanged.
- [ ] Verify scheduler CI and GPU/network performance; implement nonblocking TLS/TCP bidirectional transport pump with bounded encrypted buffers before admitting large payloads in both directions. Design dependency-aware server scheduling and actual out-of-order emission; mutating windows and destructive collections retain existing semantics.

- [x] Implement nonblocking TCP try-read/write and combined readiness wait, single-owner bounded TLS scatter-send/receive exchange pump, partial encrypted flush, absolute timeout and fail-closed behavior. Integrate opt-in RINFABRIC_RPC_TLS_EXCHANGE into existing ordered command windows with exact-size reply validation and telemetry; add authenticated simultaneous large bidirectional byte exchange, timeout and production command-window regressions (implementation only).
- [ ] Verify pump CI and Windows/Linux stress/backpressure, TLS control-message handling and hardware/network measurements. Connect variable-size framed RPC and bulk mixed-direction traffic under negotiated byte credits; actual server out-of-order scheduling remains pending. No claim of full-duplex GPU RPC or speedup yet.

- [x] Implement negotiated mixed synchronous HtoD/DtoH bulk window (extension word 0 bit 3, opcode 73), exact variable-size request/reply envelopes, bounded per-direction frame bytes, scatter-send duplex exchange and private validated readback, fail-stop suffix and zero padding. Add opt-in production download_all routing, explicit mixed API and authenticated fake-backend full/partial/unsupported tests (implementation only).
- [ ] Verify bulk CI, add malformed/lost/over-budget regressions, integrate upload window pump while preserving whole-range admission and proxy-level mixed transfer grouping/async staging. Actual out-of-order server execution, dependency-aware scheduling and GPU hardware measurements remain pending.

- [x] Connect existing whole-window-checked opcode 70 HtoD upload_all/ upload_pipelined to opt-in TLS duplex scatter-send (RINFABRIC_RPC_TLS_EXCHANGE=1), preserve validated acknowledgement prefix after loss and reject malformed/skipped replies without replay. Fix potential symmetric write-backpressure stall by decoupling SSL read progress and reserving write headroom. Split duplex/bulk/upload-pump mTLS tests into independent CTest entries; add success, rejection, fallback and lost/malformed suffix tests for pump upload. Prior c0fe27e Core Linux TLS-on tls_mutual timed out at 30 seconds; exact failing subcase was not logged. Linux TLS-off and Windows passed.
- [ ] Verify repaired Core/CUDA CI and real GPU throughput; integrate proxy mixed async staging/command grouping with bounded payload ownership and completion semantics. Synchronous calls cannot be silently deferred across API boundaries; general out-of-order server scheduling remains pending.

- [x] Integrate existing proxy queued mixed v2 staging groups and multi-chunk waves with opt-in TLS scatter transport; retain opcode 68, server wave admission, immutable snapshot leases, result validation and completion contracts. Avoid contiguous upload assembly, validate variable outer response size, pre-send fallback for span/byte limits only. Add telemetry and isolated real-dispatch mixed staging regression (implementation only).
- [ ] Verify staged scatter CI and proxy real-device throughput. Next: bounded variable-size receive pump/collection integration and server dependency-aware scheduling; actual asynchronous HtoD/DtoH overlap, NCCL/PyTorch, and RDMA remain unverified.

- [x] Optimize staged DtoH collection: preallocate one private reply body, validate header before receive, eliminate MemoryReply payload assembly in opt-in batch path; preserve all-window validation and consumed-prefix publication. Close on ambiguous outer rejection. Single collection server builds final wire payload before consuming ID. Add direct collection metrics and authenticated success/partial/fault tests (implementation only).
- [ ] Verify direct collection/staged scatter CI, benchmark host memory/throughput. Next implement bounded server scheduling and dependency-aware response emission; no general out-of-order GPU execution or real-device speedup claim yet.

- [x] Implement negotiated server read response groups (word 0 bit 4, opcode 74), complete-envelope admission under logical request/reply credits, read/query allowlist and active-window barriers, FIFO owner-thread execution with size-prioritized response emission. Integrate client ID routing/ordered publication and logical-vs-physical metrics; remove redundant normal download reply copy; add real mTLS reordered response regression and retain bit-2-only path (implementation only).
- [ ] Verify read-response CI; add adversarial group admission and query retirement tests. Next implement bounded asynchronous server transport/dispatch separation and dependency-aware execution of genuinely independent GPU operations. Current scheduling reorders only emitted responses, not GPU execution, and is opt-in. Real-device measurements remain pending.

- [x] Implement opt-in dedicated server dispatcher owner (extension bit 5), bounded single-envelope/one-response mailbox, owner-thread idle maintenance and teardown, opcode 75 streaming read groups with shared full admission and FIFO execution. Network sends ready replies while owner executes next record. Production proxy/server env negotiation, read scheduler routing/metrics and deterministic gated overlap test added (implementation only).
- [ ] Verify dedicated-lane CI and GPU driver thread affinity under real devices. Next extend bounded streaming to async staged commands/collection and build dependency-aware execution of independent operations. No hard cancellation of in-progress CUDA calls or general concurrent GPU scheduling yet.

- [x] Switch routine remote optimization policy to automatic defaults: read/write pipeline, TLS exchange/scatter, direct collection, negotiated stream worker, Linux host submission/batch/staging/collection, driver-symbol-gated pinned staging. Explicit zero disables. Prefer compact command/query batches and small singleton RPCs; use mixed bulk fallback only where useful. Preserve trusted-kernel authorization, Windows lifecycle constraints and experimental idle/native modes. Add default-path regression and policy docs (implementation only).
- [ ] Verify default-policy CI and real device correctness/throughput, staging pressure and error latency; measure route cost and remove redundant alternatives only after evidence. Continue dependency-aware execution after default path verification.

- [x] Stream compact async submission response (bit 6/opcode 76) through the bounded GPU-owner/network mailbox, no extra frame overhead. Share v2 full admission/staging/fail-stop execution, allocate response pieces before mutation, preserve all-vector acknowledgement semantics and no replay. Automatically select eligible work-bearing groups; explicit zero disables. Add scatter/contiguous mTLS regression (implementation only).
- [ ] Verify submission-stream and default-policy CI. Next stream large destructive collection replies with bounded private validation; implement dependency-aware independent execution only with explicit stream/event/resource ordering guarantees. No real GPU throughput or general parallel CUDA dispatch claim.

- [x] Stream large staged DtoH collection replies (bit 7/opcode 77) through the dedicated owner lane with preallocated final record buffers, independent network piece-length checks, fail-stop/zero padding and whole-response client validation. Default automatic selection for >=2 tickets and >=64 KiB; explicit zero disables. Real mTLS large fake-backend roundtrip and malformed/lost reply tests (implementation only).
- [ ] Verify collection streaming CI and measure actual overlap; next implement dependency-aware GPU execution scheduling with explicit stream/event/resource ordering and bounded admission. Do not reorder destructive operations or claim arbitrary independent kernel execution until dependency contracts are established.

- [x] Implement bounded explicit DtoD DAG (bit 8/opcode 78), auto-negotiated, shared range/stream/explicit predecessor planner with deterministic ready waves, preflight and preallocated CUDA event bridges via existing dependency-retirement path. Validate result order and receipts, preserve fail-stop in plan order, close on ambiguous event/driver failure. GPU-free authenticated integration tests and docs (implementation only).
- [ ] Verify graph CI and actual GPU overlap; expose graph submission to higher-level distributed tensor/collective APIs, add explicitly described HtoD/DtoH and kernel resource effects, budget-aware staging admission and cross-graph lifetime/event contracts. Do not silently reorder ordinary CUDA FIFO fail-stop batches or infer arbitrary kernel memory effects.

- [x] Harden collection stream receive independently of TLS pump: preallocate response before destructive request even when pump disabled or over budget. Remove post-invalid-header body send race from fault test and report failing subcase/metrics. Prior 9cc24f7 Linux TLS-on Core CI failed collection_stream (52/53 passed), TLS-off and Windows passed; exact failing assertion unavailable, rerun required.

- [x] Extend explicit GPU DAG to mixed v2 HtoD/DtoD/DtoH/kernel nodes (bit 9/opcode 79), automatic negotiation, shared wire parsing, range hazards and conservative global kernel barriers, preflight and staging-credit checks with scoped grants, event edges and original-index receipt validation. Add authenticated fake-backend mixed execution/failure/collection regression; remove per-launch native arg vector allocation (implementation only).
- [ ] Verify mixed DAG/Core/CUDA CI and prior collection fix; integrate explicit graph API with distributed tensor/collective layer. Add audited kernel effects contract and cross-graph lifetime/admission; no arbitrary kernel reordering or guaranteed concurrent GPU execution. Actual hardware performance pending.

- [x] Implement rank-indexed distributed tensor views and synchronous bounded TLS collective coordinator (broadcast, equal-shard allgather, FP32 host sum allreduce), automatic existing transfer path selection, checked sizes/aliasing, per-rank confirmed prefix and fail-stop partial failure reporting. Add real two-session mTLS regression and API docs (implementation only).
- [ ] Verify collective CI and real multi-GPU devices. Next add rank-local DAG integration and distributed completion/fencing, concurrent cross-rank transport, GPU reduction/ring algorithms, rendezvous and PyTorch integration. Reference collectives are CPU-mediated and sequential, not NCCL/RDMA or a transparent CUDA replacement.

- [x] Implement default bounded concurrent collective rank waves with reusable per-operation workers, parallel fanout and read/reduce/fanout, deterministic FP32 order, joined failure accounting and per-rank masks. Integrate rank-local DAG submit and distinct-stream completion fences with allreduce_after_graphs; all-rank client preflight and graph failure gate. Add gated two-session overlap and graph/fence regression (implementation only).
- [ ] Verify concurrent collective CI and earlier mixed DAG CI; add GPU-native reduction, pipelined ring/tree algorithms, cross-rank data dependencies/rendezvous, NCCL/PyTorch and hardware benchmarking. Host-mediated barrier and reduction remain synchronous APIs.

- [x] Implement fixed GPU FP32 addition RPC (bit 10/opcodes 80/81), bounded validated memory ranges, cached server-owned PTX and context fences independent of arbitrary kernel authorization. Default large AllReduce selects root GPU accumulator with quota-accounted scratch, parallel peer reads and GPU-local root input/output; safe pre-output fallback and cleanup. GPU-free mTLS selection/result regression (implementation only).
- [ ] Verify CI backlog and actual PTX on CUDA hardware; measure host versus GPU route costs and implement distributed ring/reduce-scatter/allgather rather than centralized GPU gather. No real-device speedup claim.

- [x] Add GPU ring ReduceScatter and AllReduce (N-1 reduction + N-1 gather rotations), bounded shared host relay and quota-accounted per-rank scratch, default size/rank selection, CPU ReduceScatter fallback and explicit ring API. Preserve input lifetime, report noncontiguous publication and partial failure, add three-session tail/alias/fallback regression (implementation only).
- [ ] Verify CI backlog and real GPU ring. Next tree reduction and adaptive topology/cost selection; implement direct peer transport/rendezvous to eliminate coordinator relay. Native NCCL/PyTorch integration still pending.

- [x] Implement binary GPU Tree AllReduce with reverse-tree distribution, non-power-of-two groups, bounded per-rank scratch (leaves one buffer), per-chunk publication and fail-stop cleanup. Add observed mixed-RPC service cost planner and automatic tree/ring selection with explicit APIs; three-rank regression (implementation only).
- [ ] Verify queued Core/CUDA CI and hardware performance. Add explicit physical topology/rank transport metadata, direct peer rendezvous/transfer, measured latency and bandwidth probes and adaptive model calibration. Current topology is logical and coordinator-relayed; no NCCL or PyTorch backend yet.

- [x] Implement dedicated authenticated server-to-server transfer rendezvous (bit 11/opcodes 82–85), configured fixed endpoint/peer identity, short-lived one-use random token, range ownership, bounded direct payload and positive acknowledgement, cancel/expiry, automatic Collective::copy_between direct/relay choice. Add actual mTLS peer data path regression and control-byte accounting (implementation only).
- [ ] Verify CI backlog; add multi-peer topology/rendezvous and integrate direct edges into ring/tree collectives; adversarial token/identity/partial payload coverage and real multi-host/GPU measurements. Current direct transfer supports one explicitly configured peer and dedicated server, not general multi-tenant cluster, RDMA or NCCL.

- [x] Retain dedicated peer listener across chunks to avoid TIME_WAIT rebind failures; clear active ticket independently on cancel/expiry/consume and offer capability from production proxy (no transparent proxy peer-copy routing yet).

- [x] Add multi-peer authenticated directory/allowlist (bit 12/opcodes 86–88), node-specific rendezvous, operator CLI, reciprocal edge selection in copy_between and tree/ring private scratch transfer. Maintain no replay and legacy protocol (implementation only).
- [ ] Verify multi-peer CI, add distinct-cert three-node direct tree/ring and missing-edge/invalid-identity regression; parallelize disjoint direct edges and integrate CUDA proxy synchronous peer copy. CI backlog remains queued; no real multi-host validation.

- [x] Integrate synchronous CUDA Proxy remote/remote cuMemcpyPeer with direct/relay automatic copy, existing context locks and fences; invalidate both remote namespaces on ambiguity. Extend two-session mTLS regression to multi-entry directory, unlisted source rejection and successful direct transfer. Three-node direct collective validation still pending.

- [x] Add negotiated persistent direct peer channels (bit 13/opcodes 89–91), identity/direction-scoped lifetime cache, fresh single-use token each chunk, no reconnect/replay on failure, observable handshake/reuse counters. Add disjoint matching waves for ring/tree direct edges with bounded reusable workers and parallel mixed relay phases. Extend mTLS regression to verify reuse across chunks and calls (implementation only).
- [ ] Verify CI backlog, four-node disjoint wave overlap and stale socket/mismatched token failures with distinct peer certificates. Add coordinated channel eviction/recovery and actual network cost measurement before further transport optimization. RDMA/GPUDirect and PyTorch/NCCL pending.

- [x] Add directional successful direct-transfer timing and byte history (bit 14/opcode 92), current CUDA UUID/PCI bus identity RPC (bit 15/opcode 93), observed-cost tree placement and ring/tree selection with conservative unknown-edge estimates. Extend peer integration regression (implementation only).
- [ ] Verify CI backlog and real CUDA measurements. Add actual host/NUMA/NVLink/PCIe peer reachability and hardware link information, ring permutation, active calibration and coordinated channel recovery. PCI bus identity and application service observations are not a full physical topology. RDMA/GPUDirect and NCCL/PyTorch pending.

- [x] Add local Linux PCIe current width/speed and NUMA plus directional CUDA UUID-target P2P capability/rank/atomics RPC (bit 16/opcode 94, explicit unknowns). Optimize logical directed ring from observed costs and use predecessor/successor mapping without changing shard ownership; expose chosen order and model costs. Add metadata/permutation regression (implementation only).
- [ ] Actual NVLink topology via optional NVML, same-host identity and NUMA distance, nonidentity multi-node ring test, native peer DMA, coordinated channel recovery, RDMA/GPUDirect and NCCL/PyTorch. CI backlog and hardware validation remain outstanding.

- [x] Add optional NVML NVLink state/type and direct GPU target matching RPC (bit 17/opcode 95), explicit inspected/active/classified/switch/peer masks. Use actual native CUDA cuMemcpyPeer for two local proxy contexts with device capability preflight, paired range guards/fences and no replay, safe staged fallback before submission (implementation only).
- [ ] Verify CI backlog and native two-GPU route/NVML on hardware; add server-side same-process multi-GPU trusted ownership or restricted CUDA IPC export lifetime before remote GPU-native peer DMA. NVSwitch fabric reachability, host/NUMA distance, RDMA/GPUDirect and PyTorch/NCCL pending.

- [x] Dedicated multi-GPU server group (--local-gpu), separate authenticated owner sessions/quotas, process-local one-use peer broker and actual CUDA cross-context cuMemcpyPeer, preflight-only server-host fallback, integrate existing direct collective and proxy routing, GPU-free native hook/fallback regression (implementation only).
- [ ] Verify queued CI, hardware native transfer and multi-node group concurrency; support mixed external/local nodes and report native vs server-host byte counters. Cross-process CUDA IPC, RDMA/GPUDirect, coordinated recovery and NCCL/PyTorch remain pending.

- [x] Hybrid local broker/external TLS peer transport with per-GPU allowlist, globally configured node-ID ranges and single receive reservation. Add locality RPC (bit 18/opcode 96), mutually confirmed group partition, hierarchical Tree local reduction / leader reduction / reverse distribution with automatic selection and bounded scratch. Extend local integration regression (implementation only).
- [ ] Verify CI backlog, mixed multi-host hierarchy with unequal groups and real native/external transfers, leader selection based on actual intergroup reachability, coordinated recovery and RDMA/GPUDirect/PyTorch. Dedicated trust domain only.

- [x] Prefer intergroup-reachable representatives in hierarchical tree and add mixed local/native-hook + real external mTLS three-session execution regression with both transfer directions, tile tail, persistent channel reuse and exact outputs (not yet run).

- [x] Coordinated pre-transfer peer channel recovery (bit 19/opcodes 97–98): memory-free challenge probe, direction-specific reset on both endpoints, once per operation/edge, automatic selection, counters and one-sided stale-cache mTLS regression (not yet run). Preserve no replay after payload starts.
- [ ] CUDA IPC cross-process GPU copy: restricted same-host trust/identity, export only dedicated isolated scratch allocations (CUDA IPC may expose larger underlying allocations), owner lifetime leases, importer close acknowledgment and quarantine on uncertain completion. Do not export raw user allocations or IPC handles to the control client. Actual IPC data path not implemented.

- [x] Implement opt-in same-host Linux CUDA VMM POSIX-FD peer transfer using dedicated quota-accounted initialized 2 MiB allocations, authenticated one-use token and same-UID abstract Unix SCM_RIGHTS, read-only import/fence/cleanup and pre-export fallback. No legacy raw-allocation IPC (implementation only).
- [ ] Validate GPU VMM import/export across processes and devices, partial FD transfer, UID/token rejection, allocation/cleanup faults, quota and old-peer compatibility; add separate IPC route counters and GPU-free FD transport test. CI backlog remains pending. RDMA/GPUDirect and NCCL/PyTorch pending.

- [x] Separate IPC byte counters (bit 20/opcode 99), avoid receiver host payload allocation on IPC path and add Linux fake-backend real FD transfer regression (not run).

- [x] Probe actual Linux CUDA device VMM and POSIX-FD attributes plus compatible minimum allocation granularity before advertising IPC; unavailable/unknown capability selects existing non-IPC transport before export. Close exporter FD before releasing scratch quota after importer ACK. GPU-free capability regression registered (not yet run).
- [ ] Verify CUDA IPC on hardware, mismatched versions/peer negotiation, FD/token/UID fault paths and quota quarantine; RDMA/GPUDirect and NCCL/PyTorch remain pending.

- [x] Negotiate peer IPC source-consent extension (word 0 bit 21), explicitly opt in per directed rendezvous only when both control sessions support the contract; new receivers default to TLS payload for legacy prepare frames, including old coordinators. Integrate copy_between and disjoint collective waves; test mixed capability with IPC configured on both sides (not run). Existing older IPC-enabled receivers must be upgraded or IPC disabled before connecting pre-IPC senders.

- [x] Distinguish definitely unsent, sent and ambiguous Linux SCM_RIGHTS records; retry only EINTR/EAGAIN within the original deadline. Release exporter scratch charge after closing the local FD on pre-handoff failure; retain charge and fail closed on ambiguous handoff/ACK loss. Receiver checks session byte/object headroom before IPC offer and uses TLS when insufficient. Release scratch reservation on pre-allocation fence failure. Add real Unix socket and fake session quota regressions (not run).
- [ ] Verify hardware import/cleanup failure and cross-session/global accounting of quarantined exports after disconnect. No automatic retry after descriptor handoff.

- [x] Add atomic process-wide IPC admission (64 MiB across all GPUs, 2 MiB charged per import/export; same-process references conservatively double-charge), persistent quarantine of unacknowledged exports and uncertain driver work across session teardown, exact charge release and reset guard. Reserve receiver global/local credit before offering IPC; fall back before handoff on pressure. Emit process metrics and add cross-session saturation/quarantine regression (not run).
- [ ] Hardware cleanup/ACK-loss validation, per-GPU adaptive quota, authenticated recovery of quarantined charges (currently only process lifetime accounting; no claim that restart frees peer-held allocation). RDMA/GPUDirect and NCCL/PyTorch pending.

- [x] Implement initial Linux rdma-core RC SEND/RECV peer data route (extension 22, admission 3), automatic detection/build, mutual TLS source consent and setup handshake, bounded private host MR, per-ticket TLS-exporter AES-256-GCM with full authentication before GPU upload, setup-only TLS fallback, no replay after SEND and portable stub. Add cryptographic/invalid endpoint regression and compile rdma-core in Linux CI (not run).
- [ ] Validate actual RDMA/RoCE setup, success and failure paths with Soft-RoCE and real NICs; add dedicated route counters, persistent QP/registered pool, active cost selection and GPUDirect registered device staging. Current route is host-staged, not zero-copy or NCCL/PyTorch.

- [x] Add negotiated persistent RDMA records (extension 23, admission 4/5) tied to authenticated TLS peer/direction lifetime, bounded maximum-capacity MR, variable exact record length, CQ-completion rearm, setup-only fallback, and coordinated cache reset. Preserve legacy one-shot mode and per-ticket AEAD. Add optional hardware roundtrip tool/test separately; actual RDMA execution and speedup unverified.

- [x] Add per-peer directional TLS/new RDMA/reused RDMA acknowledged counters and durations, setup-fallback and policy-TLS counts (extension 24/opcode 100); integrate receiver-side size-band adaptive route selection with bounded observations, hysteresis and ongoing exploration. Exclude IPC and failed setup from clean TLS policy measurements, retain existing fail-closed post-submit semantics. GPU-free policy and TLS/IPC metric regression added (not run).

- [x] Implement initial Linux GPUDirect DMA-BUF registered scratch route (extension 25/admission 6), CUDA device/flush capability checks, dedicated VRAM quota, ticket-bound CM, NIC CQ/deregistration and CUDA visibility fence before destination copy. Integrate named-peer collective route with explicit trusted-fabric authorization on both ends; preserve encrypted RDMA/TLS on ordinary links. Do not claim authenticated direct payload or hardware support validation (not run).
- [ ] GPUDirect GPU-side authenticated encryption, persistent MR/QP reuse and dedicated counters; actual NIC/GPU hardware and fault testing. Quarantined context cleanup may require process/device recovery.

- [x] Correct hybrid-tree loopback credentials: independent named peer certificates with both TLS EKUs, leaving role-only control fixtures and production verification intact. CI history first failed when the bidirectional test was introduced (e1617b7); new CI verification pending.
- [x] Cache one completed, deregistered GPUDirect scratch allocation/DMA-BUF FD per owner session, reuse fresh token with bounded quota, reclaim idle on user allocation pressure/30s maintenance/reset/teardown. Never cache uncertain NIC/driver work. Fake-backend cache/pressure regression added. Persistent registered GPU MR/QP reuse and hardware validation remain pending.

- [x] Implement negotiated persistent GPUDirect MR/QP (extension 26/admission 7–8) with single owner cache, exact-length rearm, CUDA refill/flush on each record, readiness fallback and explicit registration retirement before reset/close/pressure. Fake-backend refill/identity regression added; NIC hardware tests pending.

- [x] Add initial CUDA ChaCha20-Poly1305 AEAD primitives and fixed device kernel owner execution (encrypt/tag and verify-before-decrypt), optional nvcc-generated embedded PTX, CPU OpenSSL differential tests and manual GPU test. No new wire capability yet; GPU execution, independent security review and performance unverified.
- [ ] Secure GPUDirect negotiated wire path: domain-separated per-ticket key, full ciphertext/tag length and bounded status, receive flush before verification, user publication only after positive authentication, no plaintext fallback or replay, hardware negative tests and parallel MAC optimization.

- [x] Integrate authenticated GPUDirect device AEAD with separate extension 27/admission 9–11, domain-separated TLS exporter key, per-context GPU known-answer gate, exact ciphertext/tag size, cache security-mode isolation and verify-before-publication. Legacy trusted mode remains separate; no automatic plaintext downgrade. Add fake-backend tag-failure/legacy-bypass regression (not run).
- [ ] Independently validate encrypted GPUDirect on real GPUs/NICs, including tampering and persistent QP reuse; audit GPU crypto, erase key parameter storage where supported, optimize Poly1305 and add dedicated route metrics. Runtime known-answer check is not a substitute for this validation.

- [x] Parallelize GPU Poly1305 via weighted 64-block segments and 128-thread modular reduction, reuse existing disjoint scratch workspace, wipe global partials, extend per-context KAT to a multi-segment independent tag and CPU differential boundary coverage. No wire changes; real GPU/NIC throughput and independent crypto audit still pending.

- [x] Add GDR route statistics v2 (extension 28/opcode 101; preserve legacy 100), separate encrypted/plaintext and cold/warm costs, integrate receiver-side eligible-route learning across TLS, host RDMA and GDR with bounded exploration and no security downgrade. Preserve warm direct cache during alternate trials. Add policy/metrics regressions; hardware performance not measured.
- [x] Fix missing grid-Z argument in parallel MAC final kernel launch (Core CI compile failure at 0a9d073); move large MemorySession locals in test onto heap to address suspected MSVC Debug stack overflow. CI retest pending.

- [x] Remove Tree round-wide receive/reduce barrier for disjoint direct edges using receiver-local private reduction continuations, and pipeline disjoint host relay pairs. Preserve exclusive sessions, bounded lanes, deterministic tree arithmetic, join/fail-stop before publication, and endpoint failure attribution. Add four-rank dependency-gated overlap and no-publication-on-failure tests. No extra VRAM or protocol flags. Hardware timing not measured.
- [ ] Same-GPU independent-stream transfer/compute overlap (requires range/stream-specific dependencies in place of global context fences), Ring pipelining and mixed direct/relay wave scheduling; GPU/NIC timeline validation.

- [x] Pipeline Ring direct and relay receive/reduce on disjoint matching lanes, accumulate from original local input into the incoming private buffer without extra DtoD copies, preserve outgoing storage until step join and stripe publication rules. Add four-rank gated Ring success/refusal test; correct Tree failure fixture to inspect data over an acknowledged non-fatal refusal. GPU hardware timing not measured.

- [x] Expose explicit-stream tracked FP32 reduction (extension 29/opcode 102), CUDA stream dispatch without context-wide fence, bounded shared completion-event pool, per-allocation leases, receipt/event dependency retirement and legacy fallback. Add GPU-free TLS independent-stream/event regression. Existing synchronous collectives unchanged; GPU hardware overlap and stream-scoped peer transfer still pending.

- [x] Integrate tracked explicit-stream FP32 reduction in Tree/Ring/ReduceScatter receiver continuations; reuse one stream per rank, defer positive stream fences to round boundaries, preserve legacy negotiation and drain private work before scratch cleanup. Count async submissions; extend four-rank overlap success/failure regressions. Peer transport itself still synchronous; hardware overlap unverified.
- [ ] Stream-scoped peer rendezvous and copy/compute overlap on the same GPU, including removal of context-wide fences in authenticated direct/relay paths where dependencies are explicitly proven; asynchronous collective completion API.

- [x] Use owner-private nonblocking CUDA stream for GPUDirect scratch DtoD/AEAD and VMM IPC zero/copy, with scoped completion before NIC submission/publication/unmap. Skip prior global fence only for tracked unleased allocations and no unknown module/ordering; preserve legacy fallback and busy-target fence. Add pending-unrelated-receipt regression. GPU/NIC execution not verified.
- [ ] Native cross-context P2P async lifetime/quarantine, explicit stream-scoped host staging and status readback, peer rendezvous completion API, actual same-GPU overlap validation.

- [x] Use `cuMemcpyPeerAsync` on destination nonblocking stream with source owner blocked until positive completion; retain conservative busy/unknown dependency fences and old native/host fallback. Quarantine both contexts and stop new native admission on uncertain cross-context DMA; test unrelated receipts, retention and broker path. Hardware validation pending.
- [ ] Recover quarantined cross-context DMA only with independent positive device completion proof; scoped host staging, asynchronous peer rendezvous/collective completion APIs and hardware overlap tests.

- [x] Scope host-staged TCP/TLS, encrypted RDMA and local broker fallback DMA to the existing pinned buffer and private nonblocking CUDA stream; preserve authentication/ACK, allocation dependency checks and positive completion, no retry on uncertain DMA. Add host-helper receipt and broker selection regressions. No extra pinned quota, protocol or enable flag. Hardware timing unverified.
- [ ] Pipeline GPU DMA with network transfer across bounded records (double buffering), scoped AEAD status readback and asynchronous peer/collective completion APIs; actual hardware overlap measurements.

- [x] Pipeline TLS sender DtoH and socket writes with two 256 KiB slices of existing pinned staging, no additional budget, owner-only callbacks, exact tail and failure drain; preserve whole-record receive authentication/publication and legacy wire. Add deterministic pipeline and TLS integration tests. Real overlap/throughput not measured.
- [ ] Bounded host RDMA multi-record send/receive pipeline and receiver-side network/DMA overlap with private publication scratch, then asynchronous peer/collective completion APIs. Keep authentication and no replay on uncertain delivery.

- [x] Implement negotiated host RDMA fragmented records (extension 30 / admission 12–14), bounded four-WR RC pipeline, distinct per-fragment TLS exporter keys, exact completion checks, reuse mode isolation and whole-record authenticated publication. DtoH ping-pong feeds per-fragment SEND. Extend layout/crypto regressions. No hardware timing or verbs execution validation yet.
- [ ] Receiver network/DMA overlap using private GPU publication scratch, independently exercise fragmented RDMA hardware including partial CQ failure, stale/duplicate fragments and capability negotiation; asynchronous peer/collective completion APIs.

- [x] Consume fragmented RDMA receive CQEs individually and authenticate/upload each into quota-accounted private GPU scratch while other NIC receives remain posted; publish only after all succeed. Pre-consumption quota/unsupported fallback, no replay and retain uncertain scratch. Add fake-backend late failure and quota regression; hardware execution unverified.
- [ ] TLS receive-side transactional pipeline, reuse private receiver scratch under pressure, real RDMA/CUDA overlap measurements and asynchronous completion APIs.

- [x] Apply transactional private GPU receive staging to TLS, share bounded ledger-charged private scratch cache with fragmented RDMA, hide scratch from wire handles and reclaim at idle/quota/module/reset boundaries. Extend TLS pipeline and reuse/pressure regressions; no wire changes. Physical performance unverified.
- [ ] Asynchronous peer completion and collective execution APIs, independent hardware measurements, remaining scoped status readback and adaptive receive pipeline cost tuning.

- [x] Add bounded owning AsyncCollectiveJob client API for peer copy and synchronous coordinator collectives, with nonblocking query, deadline wait and exclusive session return, no detached workers or ambiguous retry. Extend TLS loopback with gated pending and broadcast. Server RPCs remain completion-synchronous; no wire changes.
- [ ] Server-side asynchronous peer receipts / stream-ordered same-session submissions, NCCL ABI and PyTorch backend, actual GPU/NIC overlap benchmarks and lifecycle failure testing.

- [x] Add negotiated server owner-lane peer start/completion receipts (extension 31, opcodes 103/104), bounded one outstanding operation, nonblocking TLS-owner query, consume-once and fail-closed interleaving/teardown. Exercise native/host broker loopback. No new worker per operation; same-session concurrent GPU submission remains unsupported.
- [ ] Stream/event-ordered peer work and safe independent same-session submission, NCCL/PyTorch integration and hardware verification.

- [x] Add explicit-stream ordered peer start (extension 32/opcode 105), owner-local stream fence and completion event after positive transfer, prevalidate handles and preserve independent tracked receipts where scoped native path permits. Test native/host loopback. No full same-session concurrent command submission yet.
- [ ] Split blocking peer rendezvous into owner-safe progress phases permitting unrelated same-session commands while retaining leases; NCCL/PyTorch, hardware validation.

- [x] Implement negotiated bounded owner-lane side work at local ordered receive rendezvous (extension 33/opcode 106), fixed tracked DtoD/FP32 reduction only, protected allocation/stream rejection, no arbitrary kernel or lifecycle interleaving. Local broker regression proves side DMA submission before sender starts. Hardware timing unverified.
- [x] Extend existing ordered receive side-work safe point to fresh external TCP accept waits; bounded slices preserve the original rendezvous deadline, no wire or configuration changes. Add authenticated loopback regression, CI/hardware validation pending.
- [x] Extend side work to authenticated TLS ticket header idle waits, including cached TLS channels without cached RDMA/GDR state. Restore the default maintenance interval and remove callback before payload or channel reuse. Add cached-channel loopback regression; CI/hardware validation pending.
- [x] Extend cooperative owner-side work to fresh peer TLS handshake read stalls; preserve authentication, original deadline and failure semantics; clear callback before returning TLS stream. Add gated owner-thread/abort/exception regression. CI/hardware validation pending.
- [x] Extend ordered receive progress to host RDMA CM setup and full-record CQ waits (including fragmented full-record fallback), excluding nested GPU receive transactions and GDR registrations. Preserve deadline and fail closed on callback failure rather than setup fallback. Real NIC/CI validation pending.
- [x] Extend ordered receive progress to dedicated private GDR scratch CM/CQ waits and per-fragment host CQ waits between positively completed GPU staging uploads. Preserve protected user handle, scratch/MR lifetime, authenticated publication and fatal abort semantics. Real NIC/GPU and CI verification pending.
- [x] Negotiate ordered sender side-work capability (extension 34, existing opcode 106) and pump during external fresh TLS handshake reads, admission and TLS fallback final ACK waits without cached registered state. Protect source allocation/stream; hybrid forwarding, local borrowed context unchanged. Add fresh/reused sender-first loopback regression. CI/hardware validation pending.
- [x] Extend external ordered sender side work to RDMA/GDR CM address/route/established waits, readiness exchange, single and fragmented SEND CQ waits and final authenticated ACK; callback failure aborts setup rather than fallback. Preserve private MR lifetime and source protection. CI/real NIC verification pending.
- [x] Add single-socket TCP connect and partial-write idle progress, scoped TLS write progress (including handshake flush), external ordered sender header and payload write waits. Preserve original deadline/cursor and fail closed on callback refusal. Add backpressure loopback regression; CI/hardware validation pending.
- [x] Extend ordered receive side work to TLS payload reads, private staging source callbacks, non-IPC control writes and RDMA readiness reads. Local host fallback sender pumps only after positive source download and revocation of borrowed source pointer; never while native context can be borrowed. CI/hardware validation pending.
- [x] Integrate negotiated ordered receiver side work into multi-tile Tree AllReduce: optional per-rank next-tile accumulator, private peer stream/event and copy stream, tracked prefetch before receipt completion, fence before buffer swap, synchronous initialization on definite refusal. Add peer_prefetches result counter. CI/hardware validation pending.
- [x] Share optional next-tile prefetch across Tree, Ring AllReduce and ReduceScatter; calculate next stripe input from reset predecessor token, preserve short tails and exact in-place shard aliases, release partial optional reservations and retain unsafe resources on uncertain peer start. CI/hardware validation pending.
- [x] Route Broadcast and rank-major AllGather through authenticated topology-aware direct distribution waves, preferring local links, seeding disconnected components with one host relay, and retaining the legacy path without direct topology. AllGather seeds its own output via local DtoD. No extra device scratch or redundant side-work copies. CI/hardware validation pending.
- [x] Add synchronous CUDA-proxy collective bridge V1 (remote-only explicit contexts, rank-local virtual pointers, context locks and pre-fences, existing Collective algorithms, fail-stop namespace invalidation). Export on Windows and ELF. Not NCCL ABI; CI/hardware validation pending.
- [x] Implement process-local synchronous rank communicator V1: non-reused bounded registry, fixed rank/context mapping, matching requests, one execution per round, shared result, earliest deadline, poison on mismatch/timeout/backend failure, destroy cancels admission but refuses execution. Core state-machine regression added; CI/hardware validation pending.
- [x] Add atomic complete-rank same-thread communicator submission V1, shared execution/status path, no merging with collecting or executing rank-wise rounds, GPU-free alternating group/rank and busy/failure regressions. CI/hardware validation pending.
- [x] Add asynchronous full-rank communicator job V1 with explicit stream validation, worker-owned context locks and lifecycle gate before admission, full pre-context fences, delayed errors, bounded job registry/query/wait/release and nonblocking stream query on busy context. Conservative context-wide ordering, not independent-stream scheduling. CI/hardware validation pending.
- [x] Fence negotiated explicit collective streams and retire their exact dependency/writeback sets rather than always fencing the context; retain full fences for legacy/uncertain state and untracked legacy writebacks. Parallel pre-fence waves (up to four independent ranks; serial if host writebacks), share public stream sync implementation, avoid blocking stream query on queued host submission. CI/hardware validation pending.
- [x] Add negotiated collective-only scoped DtoD and fixed FP32 add RPCs (extension 35, opcodes 107/108) using private nonblocking CUDA stream and positive completion; reap leases, fall back for busy handles/unknown module footprint/legacy peer, never replay uncertain submission. Route collective initialization/publication/reduction through new methods; preserve ordinary copy semantics and add fake-backend regression. CI/hardware validation pending.
- [x] Add negotiated collective host relay upload/download (extension 36, opcodes 109/110), reuse private pinned staging and nonblocking CUDA stream, validate allocation leases, route all collective relay paths, preserve acknowledged prefixes and fail closed without replay. GPU-free regression added. CI/hardware validation pending.
- [x] Negotiate scoped host windows (extension 37, upload opcode 111, existing grouped/streamed read envelopes carrying opcode 110). Reuse bounded TLS exchange/credit scheduler, protect upload window mode and acknowledged prefix, stop scoped grouped reads after first failure, fix standalone scoped download decoding, add GPU-free TLS roundtrips. CI/hardware validation pending.
- [x] Preserve definite scoped host quota refusal without converting it into an uncertain DMA error; update exact peer/relay fragment accounting and exercise scoped upload failure prefixes in both window transport modes. Parallelize mandatory tree/ring scratch allocation across bounded rank waves with joined admission, track successful siblings and prioritize errors over quota fallback. CI pending.
- [x] Add negotiated collective scratch reuse (extension 38, opcodes 112/113): bounded private charged cache, fresh identities, exact-size reuse, lease exclusion, ordinary allocation/module/idle reclamation, no caching with unknown kernel footprint; integrate GPU/tree/ring/prefetch scratch and fake-backend regression. CI/hardware validation pending.
- [x] Integrate CUDA stream-ordered scratch allocation/free for module-bearing host-relay-only sessions (device pool capability probe, optional driver symbols, positive private stream fences, exact ledger lifetime and uncertain failure exclusion). Preserve direct peer legacy allocations pending pool visibility support. GPU-free lifecycle regression added; CI/hardware pending.
- [x] Use private non-exportable CUDA memory pools per session, explicit allocation from pool, and authenticated local peer device permission set/readback before native pooled-pointer DMA. Enable ordered scratch admission for peer-configured sessions; keep IPC/GDR registration isolated to existing ordinary/VMM staging, deny unchecked legacy native copies and retain host staging fallback. GPU-free gate regression added; hardware/CI pending.
- [x] Track opaque kernel launches as bounded context-wide hazard markers in existing exact stream/event dependency ledger; positive fences retire only covered markers. Permit scoped fixed collective/peer operations and ordered free when modules are loaded but no kernel is outstanding; preserve full fences for live/unknown launches and legacy sessions. Retain module exclusion for private cache and peer side work. GPU-free regressions added; CI/hardware pending.
- [x] Poll bounded rotating opaque-kernel streams on collective/peer admission, free, ledger pressure and idle maintenance; positive queries retire exact dependency snapshots, unavailable/not-ready preserve markers, fatal errors fail closed. Regression covers partial completion, unrelated receipts, capacity pressure and fatal query. CI/hardware pending.
- [x] Introduce first server-proven bounded kernel profile: exact canonical FP32-add PTX module and entry, validated 1D launch/index bounds and complete aligned disjoint buffer intervals, whole-allocation leases, stream/event retirement and bounded polling. Unrecognized modules or unproven launches retain opaque hazards. GPU-free regressions added; CI/hardware pending.
- [x] Extend bounded PTX profiles to FP32 multiply and bit-preserving 32-bit copy; match full restricted ASCII token streams with whitespace tolerance and bounded classifier work, reject changed instructions, declarations and split tokens; reuse validated allocation lease tracking. GPU-free regressions added; CI/hardware pending.
- [x] Verify alpha-equivalent bounded PTX profiles with bijective declared symbol mappings (restricted private identifier spelling), exact register-family indices, immutable special registers, instructions, types and immediates; reject aliasing and inconsistent references. CI/hardware pending.
- [x] Add bounded straight-line PTX abstract interpreter for explicit typed registers, parameter provenance, separate multiply/add or MAD thread index, guarded aligned 32-bit global reads and destination writes, and one verified terminal branch; integrate arbitrary proved entry names with existing launch bounds and leases. GPU-free negative and integration regression added; CI/hardware pending.
- [x] Expand symbolic PTX proof to bounded register families, explicit ISA/target allowlists through PTX 8.8/sm_120, proven global address conversion and 64-bit widening/shift or wide MAD, and guarded early return. Reject aliases, excess declarations and unproved address constructions. GPU-free regression added; CI/hardware pending.
- [x] Prove signed 32-bit index/length domains and signed widening/address lowering with stricter launch constraints; support complementary lt/ge guards, inverted predicates, and in-bounds branches with an immediately terminating fallthrough. Reject unproved alternate edges; GPU-free integration regression added; CI/hardware pending.
- [x] Parse bounded forward-only guarded PTX control-flow graphs, validate labels/targets and both conditional successors, join register abstract values by exact agreement, reject divergent address provenance, dead code and backedges, keep initial out-of-bounds edge terminal. GPU-free regression added; CI/hardware pending.
- [x] Implement bounded loop fixed-point propagation over guarded CFGs, scalar-only conditional backedges and initialized u32 scalar arithmetic/comparison; recheck memory accesses whenever a backedge weakens a provenance invariant. Accept same-element loops, reject unproved pointer/index changes. GPU-free regression added; CI/hardware pending.
- [x] Prove restricted grid-stride induction: track grid width and stride, mark increments unproved, refine only the exact compared register on a positive rechecked backedge; require signed/unsigned no-wrap launch domains including the final increment. GPU-free regression added; CI/hardware pending.
- [x] Prove uniform 2/4/8/16-byte access units, scalar 16-bit (FP16/BF16 storage) and FP64, v2/v4 loads/stores, typed lane definitions, and consistent address scaling; propagate proved width through module/function records to launch range/alignment checks. GPU-free regressions added; CI/hardware pending.
- [x] Prove mixed scalar/vector sub-accesses at naturally aligned constant offsets within a uniform element stride; retain full launch intervals and allocation leases, reject crossing/unaligned/dynamic offsets. GPU-free regressions added; CI/hardware pending.
- [x] Prove restricted two/four-lane partial-vector tails using a scaled scalar thread index, forward lane-bound branches, conservative CFG joins and scalar-count launch intervals with group alignment and no-wrap domains. GPU-free regression added; CI/hardware pending.
- [x] Prove positive in-bounds predicated global tail loads/stores; track conditional loaded data and reject consumers lacking the necessary lane guarantee. GPU-free regressions added; CI/hardware pending.
- [x] Implement predicated data-only u32 add/sub and supported floating add/multiply with conditional initialization tracking. Correct obsolete mixed-width negative test and print memory-session regression exit codes. CI revalidation/hardware pending.
- [x] Accept bounded ASCII compiler PTX comments without token concatenation, reject malformed comments/NUL; prove explicit data-only unary FP32/FP64, rounded subtraction and FMA with conditional data arity/provenance checks. GPU-free regressions added; CI/hardware pending.
- [x] Prove explicitly allowed mixed-precision scalar conversions (FP16/BF16/FP32/FP64 and s32/u32 data), conditional provenance and narrower sub-access stores within a common stride. Reject index/address conversions through data rules. GPU-free regression added; CI/hardware pending.
- [x] Prove independent packed source/destination strides with scale-tagged offsets, base-specific immutable widths and asymmetric launch interval/alignment/overlap validation. GPU-free regressions added; CI/hardware pending.
- [x] Prove complementary lt/ge grid-stride loop conditions and restricted terminal exit plus unconditional backedge layouts, retaining exact comparison adjacency, no alternate incoming edges and existing no-wrap launch checks. GPU-free regression added; CI/hardware pending.
- [x] Track register-materialized intra-group constant sub-addresses through adds, moves and exact CFG merges; combine inline and register offsets at the access, preserving tail/alignment checks. GPU-free regression added; CI/hardware pending.
- [x] Accept explicitly listed load/store cache hints and NVCC-style basic-block labels, with unchanged address/tail checks and rejection of unsupported memory semantics. GPU-free regressions added; CI/hardware pending.
- [x] Defer Tree/Ring private reduction fences from round boundaries to participating direct/relay endpoint dependencies; retain final positive all-rank barrier before output, no replay, existing cleanup. CI and dedicated cross-round overlap/hardware verification pending.
- [x] Admit private Tree/Ring peer edges independently within disjoint matchings using a pair-local readiness/ticket gate; preserve public-output preparation boundary, recovery preflight, joined failure handling and cancellation. Cross-round GPU-free gate regression added; CI/hardware pending.
- [x] Implement single-communicator thread-local synchronous multi-operation GroupStart/End/Abort V1, rank-ordinal staging, bounded descriptor capacity, atomic communicator reservation across operations, positive prefix and fail-stop; core regression and CUDA proxy exports added. CI/proxy integration/hardware pending.
- [ ] Extend verifier to broader compiler-emitted loops and CUBIN, fine-grained nonblocking downstream submission, cross-process rendezvous and native NCCL ABI subset, then PyTorch distributed backend. Validate private-pool peer transfer and actual overlap on physical GPUs.

- [x] Add synchronous multi-communicator group staging (up to four), first-appearance ordinal ordering, shared-context order validation and all-or-none rendezvous reservations; fail-stop and positive prefix across communicators. Core regression and proxy export added; CI/proxy integration/hardware pending.

- [x] Add explicit stream descriptors to synchronous multi-communicator GroupEnd via CommStageStreamV1, reject mixed rank modes and reserved default handles, reuse negotiated scoped stream fencing independently of async admission. Core regression and proxy export added; CI/proxy integration/hardware pending.

- [x] Acquire union context/lifecycle ownership for staged groups, preflight every descriptor and expose asynchronous GroupEnd admission with shared bounded job registry and terminal positive operation prefix. GPU-free refusal API tests added; positive integration/CI/hardware pending.

- [x] Add bounded nested thread-local GroupStart/End scopes, inherited single-communicator restriction, outermost-only sync/async admission, earliest deadline and fail-closed unwind. Core and proxy GPU-free regressions added; CI/positive integration/hardware pending.

- [x] Implement authenticated cross-process rank-group reference transport and coordinator executable, rank-specific single-admission tickets, sequenced matching rounds, bounded actual host payload Broadcast/AllGather/FP32 SUM AllReduce/ReduceScatter, group receipts and fail-stop. TLS integration regressions added; CI, separate-process launch and GPU proxy integration pending.
- [x] Fix CUDA Proxy CI missing public header search path for proxy_context_test on Linux and Windows; rerun CI pending.

- [x] Replace cross-process 8 MiB operation ceiling with automatically tiled V2 protocol, bounded per-peer scratch, whole-operation metadata admission, exact per-tile receipts, rank-major offsets and callback streaming/progress APIs. Large and partial-failure TLS regressions added; CI and GPU integration pending.

- [x] Integrate V2 cross-process reference collective transport with remote CUDA proxy rank-local allocation ownership, bounded download/upload callbacks, full pre-context fence, progress/uncertainty and fail-stop connection lifecycle via exported distributed API. GPU-free refusal tests added; CI, positive separate-process CUDA integration and direct GPU/stream paths pending.

- [x] Add distributed V3 per-tile applied receipts and all-rank global confirmation after local writes and optional completion callback, wire CUDA proxy device fence before acknowledgement, preserve globally confirmed prefix and uncertainty on failures. TLS write/fence failure and success regressions added; CI/hardware pending.

- [x] Add distributed explicit-stream host-asynchronous enqueue and shared bounded job lifecycle, validate stream ownership, use scoped dependency retirement when safe, retain V3 all-rank device completion fences and terminal globally confirmed shard progress. GPU-free refusal tests added; positive async integration/CI/hardware pending.

- [x] Add explicitly linked partial NCCL C ABI library with provisioned bootstrap, remote communicator lifecycle, Broadcast/Bcast/AllGather and FP32 SUM AllReduce/ReduceScatter, explicit-stream asynchronous admission, terminal error status and bounded nested single-communicator staging. No vendor soname/version claim; GPU-free ABI regression added, CI and positive integration pending.
- [ ] Extend NCCL bootstrap to automatic group identity/launch and wire datatype validation; add config ABI, additional reduction types/ops, multi-communicator grouping and P2P send/recv before PyTorch drop-in validation.

- [x] Add typed distributed V4 metadata and SubmitV2/EnqueueV2, integrate NCCL FP16/BF16 SUM AllReduce/ReduceScatter with FP32 accumulation, nearest-even output and typed tile alignment; preserve legacy V1 wrappers and global write confirmation. Three-rank TLS numeric/mismatch regression added; CI/hardware pending.

- [x] Extend typed distributed V5 and NCCL to SUM/PROD/MAX/MIN/AVG on FP16/BF16/FP32/FP64, add SubmitV3/EnqueueV3 preserving V1/V2 SUM wrappers, validate reduction metadata before payload and retain global completion. Numeric/mismatch TLS regressions added; CI/hardware pending. Integer reductions remain pending.

- [x] Extend distributed V6 and NCCL integer SUM/PROD/MAX/MIN/AVG for I8/U8/I32/U32/I64/U64, with defined modular arithmetic and exact portable two-limb AVG, preserving typed V3 ABI and global completion. Three-rank TLS regression added; CI/hardware pending. FP8 remains pending.

- [x] Implement distributed V7 E4M3FN/E5M2 and NCCL FP8 typed copies plus five FP32-accumulated reductions, portable nearest-even non-saturating codec, special values and exhaustive codec/TLS regression. CI, vendor numerical parity, GPU-native arithmetic and scaling pending.

- [x] Implement default automatic NCCL bootstrap via ephemeral listener, 128-byte CSPRNG group ID, HMAC rank/world-size tickets, dynamically authenticated world-size admission and bounded owned coordinator workers; retain explicit manual per-rank ticket path. TLS regression added; positive NCCL/actual GPU integration and CI pending. Group ID is bearer secret for trusted peers; certificates remain externally provisioned.

- [x] Implement distributed V8 rank-pair ncclSend/ncclRecv with independent per-rank sequence, bounded header-reader/dispatcher ownership, reciprocal typed admission, tiled payload and receiver GPU completion before pair confirmation; retain full-rank collective semantics and add three-rank TLS regressions. CI and GPU validation pending.
- [ ] Add batched bidirectional/grouped P2P admission (cannot safely replay cyclic sends serially), concurrent disjoint pair execution and GPU-direct transport.

- [x] Add distributed V9 bounded paired duplex and up to four concurrently active disjoint P2P pairs; fuse same-peer same-shape Send+Recv inside NCCL GroupEnd, preserve device fences and no replay. TLS overlap/fault regression added; CI/hardware pending. General multi-peer/unequal-size/grouped P2P and multi-communicator admission remain pending.

- [x] Add distributed V10 directed-cycle exchange and typed SubmitV4/EnqueueV4; NCCL GroupEnd fuses same-shape different-peer Send+Recv, closed subset validation, bounded tiled all-member completion, exact aliases and regression for a 3-of-4 ring and faults. CI/hardware pending. General arbitrary batches, unequal shapes and open chains remain pending.

- [x] Implement V11 bounded heterogeneous grouped P2P graph batches and proxy/NCCL integration, FIFO reciprocal descriptor matching, open chains and multi-message groups with per-edge tiled device completion and connected-component terminal confirmation. TLS tests added; CI/hardware pending. Generic batch requires nonoverlapping receive ranges; grouped/ungrouped matching, mixed collectives, multiple streams and communicators remain pending.

- [x] Parallelize V11 grouped P2P edges by dynamically reserving disjoint rank connections (up to four), maintain FIFO per directed pair, 2 MiB per worker / 8 MiB total scratch, receiver fence confirmation and terminal component join; TLS forced-overlap and failure regression. CI/hardware pending. Cross-component parallelism and multi-stream/communicator groups remain pending.

- [x] Add multi-stream distributed P2P Group V2 proxy APIs and NCCL integration, per-message tokens, all-handle preflight/deduplication, scoped dependency fences with conservative context fallback, copied async descriptors, existing receiver device completion. Planner and ABI regressions added; CI/hardware pending. Same-context concurrency, mixed collectives and multiple communicator grouping remain pending.

- [x] Implement bounded NCCL multi-communicator Group partition and independent context worker admission, stable communicator locking, per-comm order, prior job drain and sticky fail-stop group status. Up to four distinct contexts / 16 operations, terminal multi-group End; single comm keeps async semantics. GPU-free partition/worker regression added; CI/real GPU pending. Same-context grouping and mixed same-comm operation batches remain pending.

- [x] Support ordered same-communicator mixed NCCL Group with contiguous P2P phases and individual collective phases, positive inter-phase completion, per-communicator FIFO and sticky failure/no replay, existing multi-context group execution. V11 unchanged; planner/TLS mixed dependency and mismatch regressions added. CI/real GPU pending. Arbitrary cross-phase cyclic dependencies, global preflight and concurrent mixed admission remain unsupported.

- [x] Add ncclCommInitRankConfig and versioned NCCL Config ABI subset, strict inspected-layout size/version/magic validation, default/blocking and explicit RinFabric network selection, rejection of unsupported policies and nonblocking mode, existing authenticated init path. ABI regression added; CI/hardware pending. Nonblocking lifecycle, grouped init and additional vendor configuration semantics remain pending.

- [x] Add nonblocking NCCL init and proxy-owned ConnectEnqueueV1/ConnectPollV1 with copied credentials, bounded consume-once jobs, init readiness/sticky failure, polling finalize and deferred abort. Explicit stream baseline only; nonblocking grouped/default stream, async close and forced cancellation remain pending. Registry/config/ABI regressions added; CI and real GPU pending.

- [x] Add blocking init-only NCCL Group admission for up to four distinct captured remote contexts, owned bootstrap settings, duplicate output/rank validation, pre-reserved local handles and gated parallel connect, publish only on all-local success and abort successful idle bridges on group failure. Negative ABI regressions added; positive real-GPU/CI validation pending. ncclCommInitAll, nonblocking init groups and mixed init/data groups remain unsupported.

- [x] Implement bounded ncclCommInitAll (1..4 distinct proxy devices, default or explicit ordinal list), automatic authenticated rank bootstrap, primary-context retain ownership, all-local publication and rollback, deferred local-rank retirement with concurrent final collective close for sequential Destroy callers. Invalid-argument regressions added; actual GPU and CI validation pending. Native/hybrid collectives and manual ticket InitAll remain unsupported.

- [x] Implement uniform nonblocking init-only NCCL groups with shared terminal status, gated parallel joins, deferred handle readiness and abort/destroy ownership. CI and positive GPU validation pending.

- [x] Add nonblocking explicit-stream NCCL data groups with one admission phase per distinct communicator (single collective or contiguous P2P batch), uniform mode validation, gated parallel admission and shared query/release ownership; partial admission poisons all local participants after terminal retirement. Planner regression added; CI and positive GPU validation pending. Multiphase and default-stream nonblocking groups remain pending.

- [x] Add multi-phase nonblocking explicit-stream groups via versioned CUDA proxy group enqueue, full local prevalidation, pinned context/communicator, fused contiguous P2P phases, single deadline and job retirement. Windows export added. GPU integration and CI verification pending.

- [x] Route nonblocking implicit/default, legacy and PTDS NCCL rank/group operations through the context-owned group enqueue worker. All special tokens conservatively fence the entire context, avoiding worker PTDS aliasing; explicit-only old rank ABI and optimized explicit path unchanged. GPU-free ABI negative test added; positive GPU validation pending.

- [x] Add nonblocking communicator close admission through rinfabricDistributedCloseEnqueueV1, terminal job query/release, consume-once bridge ownership and retryable NCCL Destroy; Finalize and Abort honor closing state. Windows export and GPU-free invalid ABI cases added. Forced cancellation and positive integration validation remain pending.

- [x] Add one-shot shared transport cancellation token, bounded cancellable TCP waits, TLS buffered-I/O cancellation and distributed rank cancellation API, including in-progress close lookup. TCP/TLS loopback regression cases added. NCCL Abort wiring, unpublished init-job cancellation and device/RPC cancellation remain pending. CI pending.

- [x] Wire ncclCommAbort and abort polling to established distributed transport cancellation, including admitted asynchronous close and shared data-group jobs. Partial admission/terminal group errors request peer cancellation; preserve job ownership until terminal release. Unpublished initialization, blocking NCCL mutex wait and in-flight GPU/RPC cancellation remain pending. CI/GPU validation pending.

- [x] Cancel unpublished connect jobs by job ID; replace NCCL async group-init supervisor with shared proxy-owned connect jobs, cancel on partial admission/failure, consume terminal results and retire unclaimed bridges. Fix shared_ptr member access causing previous CUDA CI compile failure. CI and positive GPU integration pending.

- [x] Acquire phase-local distributed GPU allocation leases for collective and P2P buffers, quarantine on uncertain device RPC completion, reject new distributed phases until positive full-context sync retires the quarantine; existing free/reset/close lease checks enforce retention. Stop before new tile RPCs when cancellation is observed. Bounded lease regression tests added. GPU integration and disconnected-context recovery remain pending.

- [x] Scope distributed cancellation into the GPU memory TLS/RPC transport (including dependency fences and tile RPCs). A permanently disconnected remote session discards client-only deferred writebacks/leases after local owners drain, permits local Context retirement without claiming a remote fence, and retains explicit OS host allocation free. Server GPU execution is not preempted; remote teardown remains server-owned. CI/GPU verification pending.

- [x] Out-of-band NCCL abort publication channel for established bridges and active GroupEnd batches; request cancellation before try-locking execution mutex, nonblocking async-error polling, cancel peers on blocking group failure. GPU-free cancellation publication regression test added. Blocking initialization without published handle and local InitAll collective close ownership remain separate limitations. CI/GPU verification pending.

- [x] InitAll shared shutdown cancellation published before handles, per-rank consume-once retirement and final-rank retry ownership, cancellation of remaining ranks on Close failure, and primary release outside shared retirement mutex. Final local handle stays reachable until all bridge cleanup succeeds; no forced GPU completion. CI and positive GPU validation pending.

- [x] Blocking ncclCommSplit on automatic-bootstrap ordinary parents: dedicated host-only control op, rank-ordered color/key exchange, independent child bootstrap, NOCOLOR and child connection status consensus. Grouped/nonblocking/InitAll-parent split, positive multi-rank test and CI pending.

- [x] Logical NCCL buffer registration/deregistration with bounded context-owned allocation leases, globally monotonic handles and communicator ownership checks. Release registrations on bridge Close/Abort and before InitAll primary retain release; disconnected sessions drop local registrations. No NIC mapping or registered-buffer fast path. CI/GPU verification pending.

- [x] ncclGetLastError with thread-local last API failure and atomic first observed communicator failure, stage/raw CUDA code where available, non-consuming diagnostics and GPU-free regressions. CI/hardware verification pending.

- [x] Cache validated registered remote allocation views by exact interval and communicator/session. Collective and P2P phase descriptors resolve once, retain independent operation leases, and use bounded resolved upload/download for tiles; unregistered ranges resolve at admission. No changes to RPC counts, fencing or NIC transport. CI and performance measurement pending.

- [x] Distributed AllGather/ReduceScatter packed multi-shard staging through negotiated bounded memory Bulk Window, legacy sequential fallback before submission, unchanged collective wire/receipts and final fence; GPU-free TLS tests for packed wire, window metrics and fallback. Actual GPU bandwidth and cross-tile overlap pending.

- [x] One-tile double-buffered distributed input prefetch over separate GPU memory RPC and collective TLS sessions. Join speculative read before current output/fence, cancel/join on early wire failure, bounded scratch, default proxy selection for multi-tile operations >=64 KiB tiles. Existing receipt order and leases preserved. Output overlap, worker reuse and measured throughput remain pending.

- [x] Reuse one bounded input-staging worker across all tiles in a distributed phase. Explicit single outstanding request state, consume-once result, exception containment and cancellation/join before scratch/lease retirement. TLS test verifies worker identity reuse and lifecycle tests exercise failure/cancellation. Cross-tile output overlap needs a negotiated coordinator protocol, not speculative writes on V11. CI/GPU performance pending.

- [x] Negotiated two-tile output window for full-rank collectives: distributed-only TLS ALPN, unanimous join and per-round opt-in, V11 fallback before admission, stage next tile during previous GPU output/fence and grant next commit only after previous global confirmation. Bounded two scratch buffers, no speculative writes beyond confirmed prefix plus one tile. P2P stays V11; hardware performance and fault matrix pending.

- [x] V13 negotiated two-tile P2P pair windows for Send/Recv and reciprocal Exchange, retaining V12 collective negotiation and V11 pair fallback. Both endpoints must offer; existing disjoint pair scheduler and server scratch bound unchanged. GPU-free TLS regressions cover mixed V12, round disagreement, odd tail, independent pairs and first-fence failure. Cycle/grouped batch windows and hardware measurements pending.

- [x] V14 cycle-window capability and two-tile ring staging, unanimous cycle round offers, V13/V12/V11 compatibility and unchanged coordinator scratch budget. GPU-free tests cover odd tail, reverse ring, mixed V13, offer mismatch and first-fence failure. Grouped P2P batch window and adaptive sizing pending; actual GPU performance not measured.

- [x] V15 grouped P2P two-tile windows with component-wide offer agreement, same-message bounded lookahead, receiver write/fence overlap and ordered confirmations. Existing directed FIFO and disjoint edge scheduling preserved. GPU-free TLS tests cover mixed V14, offer disagreement, repeated edges, concurrent edges and first-fence failure. CI/GPU performance pending.

- [x] Adaptive local depth-1/depth-2 offer policy for V12–V15 tensor/peer/grouped windows: successful observed network and output/fence overlap timings, per-op/extent bounded EWMA, cold-start enabled, bounded cooldown and continuous re-probe after cooldown. No protocol change or failure replay; input prefetch and fixed tile geometry remain unchanged. Actual GPU measurements and adaptive tile geometry pending.

- [x] V16 negotiated adaptive tensor tile geometry for Collective, peer pairs and cycles. Cold-start full tiles, bounded half-tile exploration and elapsed-operation EWMA keyed by exact extent, coordinator chooses smaller offered geometry; old peers retain existing tile size. Grouped batch geometry, larger window depths and GPU measurement pending.

- [x] V17 adaptive grouped peer geometry: receiver-owned bounded per-slot timing history, descriptor hint and explicit tile command bit, same-message geometry validation and original edge FIFO/parallelism. V16 mixed-group fallback, successful-only samples. GPU-free repeated large/small message test added; CI and hardware measurement pending.

- [x] V18 distributed Send/Recv direct server route: authenticated rank control negotiation, reciprocal configured peer directories, bounded per-chunk ticket relay and positive dual endpoint receipts. Reuse existing peer IPC/encrypted RDMA/AEAD GDR/TLS routing, no plaintext GDR offer, no replay after prepare; directory mismatch falls back before tickets. GPU-free protocol callback tests added. Real GPU/NIC, persistent reuse, collective direct algorithm and topology binding validation pending.

- [x] V19 direct Send/Recv persistent peer channel reuse with bilateral probe/reset gate before first ticket, negotiated RDMA reuse capability, secure GDR reuse through existing server transport, V18 fallback, and GPU-free protocol regressions. Real MR/QP cache hits and NIC/GPU tests pending; grouped direct transfer not yet integrated.

- [x] V20 negotiated grouped P2P direct per-edge routing, persistent V19 reuse gate, directory mismatch staged fallback before tickets, FIFO/disjoint edge scheduler, dual receipts and phase allocation leases. GPU-free TLS regression added for repeated edges, V19 fallback, incompatible directory, mixed direct/staged edges and receive fence failure; CI and real GPU/NIC validation pending. Cycle and GPU-native collective algorithms remain pending.

- [x] V21 negotiated direct directed-cycle transport for disjoint buffers, reciprocal neighbor directory validation, all-cycle channel reuse gate, ordered direct edges with exclusive rank RPC ownership, all-member tile receipts and safe staged fallback before tickets. TLS callback regressions added for direct, directory mismatch, V20, in-place refusal and second-tile fence failure. CI/GPU/NIC validation pending; in-place direct cycle, disjoint edge parallelism and GPU-native collective algorithms remain pending.

- [x] V22 coordinator-only parallel direct cycle scheduler over V21 wire: bounded disjoint edge colouring (even/odd rings, up to four workers), join before wave reuse and global tile confirmation, fail-stop and unchanged rank RPC ownership. GPU-free TLS regressions force overlap on 4/5/10 ranks and second-tile failure before the next wave. CI and real GPU/NIC performance pending. In-place direct staging and GPU-native reduction remain pending.

- [x] V23 negotiated exact in-place direct cycle using one quota-accounted private GPU tile per overlapping rank, all-snapshot barrier before parallel edges, positive collective-copy completion, mixed disjoint/in-place support, safe pre-ticket fallback and fail-closed scratch retirement. TLS callback payload regression covers mixed aliases, V21, missing scratch, snapshot and fence failures; CI and actual GPU/NIC validation pending.

- [x] V24 distributed rank-zero GPU-native FP32 SUM AllReduce accumulation, bounded two-tile device scratch, rank order, root input D2D, positive device fences, pre-admission CPU fallback and all-rank commit; callback regression covers rank order, fallback, mixed V23, accumulation and output fence failures. CI/real GPU validation pending. Direct ring/reduce-scatter, additional data types and topology selection remain pending.

- [x] V25 direct GPU FP32 SUM ReduceScatter, full reciprocal directory gate, rank-ordered direct contributions, bounded two-tile accumulator, local GPU add, exact own-shard alias, global output commit and fail-stop. Callback tests cover rank order, incompatible directories, old peers, missing scratch, accumulation and fence failure. CI/hardware validation pending; ring, parallel edges and persistent channel reuse remain pending.

- [x] V26 direct ReduceScatter bounded anti-diagonal parallel scheduling, rank-ordered FP32 accumulation, per-edge bilateral recovery and channel reuse, V25 serial compatibility, mixed reuse capability and fail-stop. TLS callback regressions force concurrent edges and validate healthy/reset/mixed reuse and V25. CI/hardware validation pending; direct AllGather and ring AllReduce remain pending.

- [x] V27 direct GPU AllGather, all existing datatypes, exact own-shard alias and disjoint output, D2D local contribution, parallel disjoint edges with bilateral peer reuse, positive fences and uncertain-tile reporting, pre-ticket staged fallback. TLS payload tests cover real callback byte movement, forced overlap, V26 compatibility, incompatible directories, unavailable callback and mid-tile/fence failures. CI and real GPU/NIC validation pending. Direct ring AllReduce remains pending.

- [x] V28 fused direct GPU FP32 SUM AllReduce: variable contiguous stripes, rank-ordered ReduceScatter, owner commit/fence barrier, direct AllGather, in-place and uneven/empty tail support, bounded private scratch, pre-admission fallback, fail-stop and confirmed common prefix. GPU-free payload callback regressions cover alias, old peers, directory decline, accumulation and distribution failures, one-element input. CI/hardware validation pending; ring and topology-aware optimization remain pending.

- [x] V29 GPU FP32 SUM Ring AllReduce, neighbor-only directory gate, alternating two private accumulator tiles, N-1 reduce-scatter and N-1 gather steps, bounded disjoint waves, per-edge recovery/reuse, positive forwarding fences, uneven/empty tails, in-place and fail-stop. Default negotiated ring; RINFABRIC_ALLREDUCE_ORDER=rank preserves rank-order summation. GPU-free callback regressions cover sparse ring, cyclic rounding, legacy fallback, alias and failure. CI/hardware validation pending; topology-selected ring ordering and tree collective remain pending.

- [x] V30 binomial direct GPU FP32 SUM Tree AllReduce, bounded level waves, private child reduction, root commit/fence, reverse-tree forwarding, reciprocal tree-only consent, small-message selection and large tree-only fallback, rank-order override. GPU-free callback tests cover sparse trees, old peers, multi-tile, aliases and failures; CI and hardware validation pending.

- [x] V31 topology-adaptive Ring/Tree AllReduce: reciprocal link graph, bounded deterministic cycle search, BFS spanning tree, original logical rank/shard identity, fixed topology compatibility, sparse graph regression cases. Per-scenario Windows scatter/gather CI diagnostics. Hardware link metrics and GPU FP16/BF16 reduction remain pending.

- [x] V32 root GPU FP16/BF16 SUM AllReduce with FP32 accumulator and single RNE conversion, capability-gated memory RPC 114/115 and V32 group negotiation, bounded 3 MiB scratch, old-peer fallback, callback regression for rounding and odd element tail. Direct narrow Ring/Tree/ReduceScatter and actual CUDA JIT/hardware validation remain pending.

- [x] V33 direct FP16/BF16 SUM ReduceScatter and AllReduce (rank-ordered full mesh, FP32 private accumulation, single final conversion, width-aware stripe, direct result distribution). V32/CPU fallback before admission; narrow Ring/Tree wire accumulation pending. CI and real GPU validation pending.

- [x] V34 FP16/BF16 direct Ring/Tree AllReduce, FP32 partial wire payloads, logical 512 KiB cap, alternating wide scratch, FP32 tree child add, single final conversion, capability and capacity admission and V33 fallback. MSVC /bigobj fix. GPU-free callback coverage; CI and physical GPU validation pending.

- [x] V35 foundation: GPU FP8 E4M3FN/E5M2 fixed narrow reduction modes (init/add/finish), capability bit 40, byte-width validation, FP32 accumulation and non-saturating RNE PTX conversion, GPU-free session regression. CUDA JIT and distributed FP8 admission/integration remain pending.

- [x] V35 root GPU FP8 SUM AllReduce: group ALPN and join negotiation, capability 40, width-aware scratch and mode selection, bounded 512 KiB logical tile, rank-ordered accumulation, mixed-version and no-offer fallback callback regression. CI and actual CUDA JIT/GPU validation pending; direct FP8 collectives remain pending.

- [x] V36 direct FP8 SUM ReduceScatter and AllReduce: negotiated group feature, rank-ordered full mesh, 1-byte stripe partitioning and 512 KiB per-owner cap, existing FP32 GPU accumulation, direct final FP8 distribution and mixed V35/topology fallback. GPU-free in-place/out-of-place, short tail and failure regression; CI and hardware validation pending. FP8 Ring/Tree remain pending.

- [x] V37 FP8 Ring/Tree SUM AllReduce: negotiated partial group, width-aware FP32 wire transfers, 256 KiB logical cap, bounded alternate GPU scratch, V36/V35/CPU fallback and sparse-topology GPU-free callback regressions including short tails. CI, CUDA JIT and hardware validation pending.

- [x] V38 FP64 bounded GPU SUM foundation: capability 41, RPC 116/117, native FP64 add kernel, range/alignment/overlap validation, context fence and reset handling, fake-backend precision and failure regression. Distributed FP64 routing, CI and real GPU JIT validation pending.

- [x] V39 FP64 native SUM collective integration: negotiated Root/Direct ReduceScatter/Direct AllReduce/Ring/Tree, 8-byte stripes, native scratch and RPC dispatch, mixed-version and GPU-free callback regressions. CI and real GPU validation pending.

- [x] Native FP32/FP64 MAX/MIN fixed GPU kernels and bounded RPC 118/119 (extension 42), rank-ordered NaN/signed-zero behavior and fake-backend regression. Distributed admission, narrow/integer extrema, CI and actual GPU JIT validation pending.

- [x] V40 native FP32/FP64 MAX/MIN Root/Direct ReduceScatter/AllReduce integration, rank-ordered NaN/signed-zero behavior, capability fallback and GPU-free direct regressions. Narrow/integer extrema, Ring/Tree extrema, CI and actual GPU JIT validation remain pending.

- [x] V41 narrow MAX/MIN GPU primitive: extension 43, modes 12–19, width-aware RPC validation, FP32 extrema and existing output codec; group integration and hardware validation pending.

- [x] V41 narrow MAX/MIN Root/Direct integration with capability-gated rank ordering, width-correct stripes, FP8 bounded scratch and mixed V40 regression. Hardware/JIT and CI verification pending.

- [x] V42 native FP32/FP64 PROD and final divide primitives, extension 44, RPC 120/121, bounds and divisor validation, fake-backend regressions. Distributed admission and hardware validation pending.

- [x] V42 FP32/FP64 native PROD/AVG Root and Direct collective integration, final division by rank count, mixed V41 fallback and root callback tests. Direct-specific arithmetic regression, narrow arithmetic, Ring/Tree, CI and hardware validation pending.

- [x] V43 narrow PROD primitive: extension 45, modes 20–23 and width-aware validation, existing FP32 final divide reused for AVG. Distributed integration and hardware validation pending.

- [x] V43 narrow FP16/BF16/FP8 PROD/AVG Root and Direct integration, expanded-accumulator final division, mixed V42 fallback and direct callback tests. Hardware/JIT and CI pending; Ring/Tree and integer operations remain.

- [x] V44 integer GPU primitive for six storage types and SUM/PROD/MAX/MIN: extension 46, RPC 122/123, modular overflow and sign-aware order. Distributed integration, exact integer AVG, CI and hardware validation pending.

- [x] V44 native integer SUM/PROD/MAX/MIN Root and Direct collective integration, width-correct scratch and sign-aware regression across all six types. Exact GPU integer AVG, Ring/Tree, CI and hardware validation pending.

- [x] V45 exact integer AVG GPU primitive, two-limb signed/unsigned accumulator, base-2^32 division toward zero, extension 47, RPC 124/125, fake-backend edge regressions. Distributed integration and real GPU validation pending.

- [x] V45 integer AVG Root and Direct integration, storage-width tile bounds, 128-bit scratch, mixed V44 fallback and signed/unsigned direct regressions. CI and real GPU/JIT validation pending; Ring/Tree remains future work.

- [x] V46 integer AVG wide partial merge primitive, extension 48, carry-preserving two-limb addition and bounded RPC validation. Group transport integration and hardware validation pending.

- [x] V46 integer Ring/Tree SUM/PROD/MAX/MIN/AVG, RFJACK46, wide partial merge/transport and alternate scratch gating. Topology callback regression added for integer modular overflow, signed extrema, wide unsigned/signed AVG and mixed V45 fallback; floating non-SUM topology, CI and hardware validation pending.

- [x] V47 floating MAX/MIN/PROD/AVG Ring/Tree integration: RFJACK47, native and FP32 partial combines, single final AVG division, rank-order override and mixed-peer admission. Native and narrow topology callback regressions added, including mixed V46 fallback. CI and real GPU validation pending.
