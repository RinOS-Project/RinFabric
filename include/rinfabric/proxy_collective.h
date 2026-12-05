// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cuda.h>
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
// RinFabric-specific synchronous bridge, NOT the NCCL ABI.
// Rank order is array order. One distinct remote proxy context per rank.
// All pointers must be live proxy allocations in those contexts.
typedef enum RinFabricCollectiveOpV1 {
  RINFABRIC_BROADCAST_V1=0,
  RINFABRIC_ALLGATHER_V1=1,
  RINFABRIC_ALLREDUCE_SUM_F32_V1=2,
  RINFABRIC_REDUCE_SCATTER_SUM_F32_V1=3,
  // Distributed SubmitV3/EnqueueV3 only; root is peer rank.
  RINFABRIC_SEND_V3=5,RINFABRIC_RECV_V3=6,RINFABRIC_EXCHANGE_V3=7,RINFABRIC_CYCLE_V4=8
} RinFabricCollectiveOpV1;
typedef struct RinFabricCollectiveRankV1 {
  CUcontext context;
  CUdeviceptr send;
  CUdeviceptr recv;
} RinFabricCollectiveRankV1;
// shard_bytes: full bytes for broadcast/allreduce, per-rank shard
// bytes for allgather/reduce-scatter. Broadcast requires root send==recv;
// non-root send ignored. Root must be zero for other ops.
// Return only after completion, with a full pre-operation context fence.
// Failed execution can invalidate participating remote allocations.
CUresult CUDAAPI rinfabricCollectiveV1(RinFabricCollectiveOpV1 op,
  const RinFabricCollectiveRankV1* ranks,size_t rank_count,uint64_t shard_bytes,size_t root);
// Process-local communicator: one remote context per rank. Submit from
// independent host threads, in matching operation order. Borrowed
// contexts/allocations must remain valid and exclusively available.
// Timeout 1..600000 ms; execution uses earliest rank deadline but all
// callers wait until backend return. Mismatch, timeout or backend
// failure poisons the group. Destroy cancels collection, refuses live
// execution. No cross-process rendezvous or stream enqueue yet.
CUresult CUDAAPI rinfabricCommCreateV1(const CUcontext* contexts,size_t rank_count,uint64_t* comm);
CUresult CUDAAPI rinfabricCommSubmitV1(uint64_t comm,size_t rank,RinFabricCollectiveOpV1 op,
  CUdeviceptr send,CUdeviceptr recv,uint64_t shard_bytes,size_t root,uint32_t timeout_ms);
// Full-rank group submission in one host call. Descriptors are in rank
// order and must cover the entire communicator. No partial collection,
// no implicit merge with a pending rank-wise call, no CUDA stream enqueue.
// A busy or expired pre-admission group does not poison the communicator.
typedef struct RinFabricCommBuffersV1 {
  CUdeviceptr send;
  CUdeviceptr recv;
} RinFabricCommBuffersV1;
CUresult CUDAAPI rinfabricCommSubmitGroupV1(uint64_t comm,RinFabricCollectiveOpV1 op,
  const RinFabricCommBuffersV1* buffers,size_t rank_count,uint64_t shard_bytes,size_t root,uint32_t timeout_ms);
// Asynchronous full-rank admission with one explicit proxy stream per rank.
// On success the worker already owns all participating contexts. It
// fences the selected streams when dependency retirement is negotiated
// and ordering is known; otherwise it fences the entire contexts.
// Later proxy calls on those contexts serialize until job completion.
// No default/PTDS stream or independent same-context overlap in V1.
// Query/Wait return CUDA_SUCCESS only when a terminal result is available;
// that result (including backend errors) is stored in completion.
// A wait timeout does not cancel the operation. Release refuses live jobs.
typedef struct RinFabricCommStreamBuffersV1 {
  CUdeviceptr send;
  CUdeviceptr recv;
  CUstream stream;
} RinFabricCommStreamBuffersV1;
CUresult CUDAAPI rinfabricCommEnqueueGroupV1(uint64_t comm,RinFabricCollectiveOpV1 op,
  const RinFabricCommStreamBuffersV1* buffers,size_t rank_count,uint64_t shard_bytes,size_t root,uint32_t timeout_ms,uint64_t* job);
CUresult CUDAAPI rinfabricCollectiveJobQueryV1(uint64_t job,CUresult* completion);
CUresult CUDAAPI rinfabricCollectiveJobWaitV1(uint64_t job,uint32_t timeout_ms,CUresult* completion);
CUresult CUDAAPI rinfabricCollectiveJobReleaseV1(uint64_t job);
// Terminal status and positively completed operation count. Outputs
// remain unchanged on pending/invalid jobs. Single-operation jobs
// report 0 or 1; batch jobs report the completed prefix.
CUresult CUDAAPI rinfabricCollectiveJobResultV1(uint64_t job,CUresult* completion,size_t* completed);
// Thread-local, synchronous multi-operation staging for ONE communicator.
// Inside Start/End, CommSubmitV1 copies rank descriptors without GPU
// execution. Per-rank call order must match across ranks. End validates
// all rounds before admission, reserves the communicator through the
// batch, and returns the positively completed operation prefix.
// Maximum 16 operations per rank. Explicit streams may be registered
// with CommStageStreamV1. Groups nest up to depth eight on one thread.
// Inner End only closes one scope and returns completed=0 (or job=0).
// Only the outermost End validates completeness and starts execution;
// its choice of synchronous/asynchronous mode governs the whole batch.
// A single-communicator scope cannot be widened by nesting; nested
// multi scopes inherit that restriction. Earliest deadline applies.
// A failed nested Start does not add a scope and invalidates staging.
// Abort or End with a null output discards the entire nesting stack.
// Staged contexts and allocations remain caller-owned until outer End.
CUresult CUDAAPI rinfabricGroupStartV1(uint64_t comm,uint32_t timeout_ms);
// Multi-communicator variant: up to four communicators, 16 operations
// per communicator. Execute in first-appearance order of collective
// ordinals; conflicting order on a shared context rejects staging.
// All communicator admissions must succeed before any execution.
// Nested scopes share the same staging; GroupEnd/Abort are shared with V1.
CUresult CUDAAPI rinfabricGroupStartMultiV1(uint32_t timeout_ms);
// Valid only inside an active Start/End on this thread. Every rank of
// a given operation must use explicit streams or every rank must use
// the legacy SubmitV1. Streams are local, live proxy stream handles;
// null, legacy/default and per-thread default streams are unsupported.
// End validates stream ownership and fences the selected stream if
// negotiated/known, otherwise the whole context. This is blocking
// completion, NOT native NCCL asynchronous stream enqueue.
CUresult CUDAAPI rinfabricCommStageStreamV1(uint64_t comm,size_t rank,RinFabricCollectiveOpV1 op,
  CUdeviceptr send,CUdeviceptr recv,uint64_t shard_bytes,size_t root,CUstream stream,uint32_t timeout_ms);
CUresult CUDAAPI rinfabricGroupEndV1(size_t* completed);
// At the outermost level consume nonempty staging and admit a bounded
// asynchronous job. Inner EndAsync returns success with job=0 and does
// not submit; the outermost End determines the execution mode.
// Before success, the worker preflights all descriptors, reserves all
// communicators and holds the union of participating context locks.
// Later CUDA calls serialize behind the job; no same-context overlap.
// Query/Wait/Result/Release use the existing job registry.
CUresult CUDAAPI rinfabricGroupEndAsyncV1(uint64_t* job);
CUresult CUDAAPI rinfabricGroupAbortV1(void);
CUresult CUDAAPI rinfabricCommDestroyV1(uint64_t comm);
// Cross-process synchronous rank bridge, independent of process-local
// communicator IDs and GroupStart/End. The caller supplies one fresh
// rank-specific 32-byte ticket and the coordinator's mTLS identity.
// All strings/ticket are borrowed only during Connect. Connect joins
// the complete rank set; Close is collective, Abort is local teardown.
typedef struct RinFabricDistributedConfigV1 {
  const char* address;
  uint16_t port;
  const char* ca_file;
  const char* certificate_file;
  const char* key_file;
  const char* server_dns_name;
  const uint8_t* ticket; // exactly 32 bytes
} RinFabricDistributedConfigV1;
typedef struct RinFabricDistributedProgressV1 {
  // All ranks positively completed GPU writes through this shard prefix.
  uint64_t completed_shard_bytes;
  // Local output beyond that prefix may have changed without global confirmation.
  uint32_t write_uncertain;
} RinFabricDistributedProgressV1;
CUresult CUDAAPI rinfabricDistributedConnectV1(CUcontext context,size_t rank,size_t rank_count,
  const RinFabricDistributedConfigV1* config,uint32_t timeout_ms,uint64_t* comm);
// Host-asynchronous authenticated connect. Enqueue copies all config
// strings and ticket bytes; no caller-thread context binding is used
// by the worker. Poll consumes terminal result exactly once, returning
// NOT_READY without changing outputs until then. A successful bridge
// is transferred to the caller, who must close/abort it. No forced
// cancellation of an in-flight TLS handshake.
CUresult CUDAAPI rinfabricDistributedConnectEnqueueV1(CUcontext context,size_t rank,size_t rank_count,
  const RinFabricDistributedConfigV1* config,uint32_t timeout_ms,uint64_t* job);
// Request cancellation without consuming the pending connect result.
CUresult CUDAAPI rinfabricDistributedConnectCancelV1(uint64_t job);
CUresult CUDAAPI rinfabricDistributedConnectPollV1(uint64_t job,CUresult* completion,uint64_t* comm);
// Uses the rank's bound remote context, positively fences prior work,
// and streams bounded tiles through the authenticated coordinator.
// Broadcast: only root send is used. Gather/scatter support exact own
// shard alias. Every tile is confirmed only after all ranks positively
// fence GPU output. Any admitted validation/transport failure retires
// this connection; writes are not rolled back, including uncertain tiles.
// No native context, stream enqueue, NCCL ABI or GPU-direct transport.
CUresult CUDAAPI rinfabricDistributedSubmitV1(uint64_t comm,RinFabricCollectiveOpV1 op,
  CUdeviceptr send,CUdeviceptr recv,uint64_t shard_bytes,size_t root,uint32_t timeout_ms,
  RinFabricDistributedProgressV1* progress);
// Host-asynchronous admission with one explicit stream owned by the
// rank's context. On success the worker owns the communicator and
// context until global completion. Later calls on that context may
// block behind the worker. Selected-stream dependency retirement is
// used when safe; synchronous memory RPCs and final device fences
// still serialize device work. No native NCCL stream enqueue.
CUresult CUDAAPI rinfabricDistributedEnqueueV1(uint64_t comm,RinFabricCollectiveOpV1 op,
  CUdeviceptr send,CUdeviceptr recv,uint64_t shard_bytes,size_t root,CUstream stream,
  uint32_t timeout_ms,uint64_t* job);
// Query/Wait/Release use the shared collective job registry. This
// additional terminal query preserves globally confirmed shard bytes
// and uncertainty even on a failed job; non-distributed jobs reject.
CUresult CUDAAPI rinfabricDistributedJobResultV1(uint64_t job,CUresult* completion,
  RinFabricDistributedProgressV1* progress);
// Typed distributed operations preserve the V1 operation numbers;
// reduction op 2/3 selects SUM of the explicit datatype instead of
// implicitly FP32. Type identifiers are independent of NCCL enums.
typedef enum RinFabricDistributedTypeV2 {
  RINFABRIC_DIST_LEGACY_V2=0,RINFABRIC_DIST_I8_V2=1,RINFABRIC_DIST_U8_V2=2,
  RINFABRIC_DIST_I32_V2=3,RINFABRIC_DIST_U32_V2=4,RINFABRIC_DIST_I64_V2=5,
  RINFABRIC_DIST_U64_V2=6,RINFABRIC_DIST_F16_V2=7,RINFABRIC_DIST_F32_V2=8,
  RINFABRIC_DIST_F64_V2=9,RINFABRIC_DIST_BF16_V2=10,
  RINFABRIC_DIST_E4M3_V2=11,RINFABRIC_DIST_E5M2_V2=12
} RinFabricDistributedTypeV2;
CUresult CUDAAPI rinfabricDistributedSubmitV2(uint64_t comm,RinFabricCollectiveOpV1 op,
  RinFabricDistributedTypeV2 type,CUdeviceptr send,CUdeviceptr recv,uint64_t shard_bytes,
  size_t root,uint32_t timeout_ms,RinFabricDistributedProgressV1* progress);
CUresult CUDAAPI rinfabricDistributedEnqueueV2(uint64_t comm,RinFabricCollectiveOpV1 op,
  RinFabricDistributedTypeV2 type,CUdeviceptr send,CUdeviceptr recv,uint64_t shard_bytes,
  size_t root,CUstream stream,uint32_t timeout_ms,uint64_t* job);
// V3 adds reduction selection for explicit numeric types and P2P.
// Send takes only send, Recv takes only recv, Exchange takes both
// equal-sized buffers (disjoint or exact alias); root is peer rank.
// Pair completion requires the receiver's positive device fence.
// Non-reduction
// operations and legacy datatype require SUM (the neutral metadata value).
typedef enum RinFabricDistributedReductionV3 {
  RINFABRIC_DIST_SUM_V3=0,RINFABRIC_DIST_PROD_V3=1,RINFABRIC_DIST_MAX_V3=2,
  RINFABRIC_DIST_MIN_V3=3,RINFABRIC_DIST_AVG_V3=4
} RinFabricDistributedReductionV3;
CUresult CUDAAPI rinfabricDistributedSubmitV3(uint64_t comm,RinFabricCollectiveOpV1 op,
  RinFabricDistributedTypeV2 type,RinFabricDistributedReductionV3 reduction,
  CUdeviceptr send,CUdeviceptr recv,uint64_t shard_bytes,size_t root,uint32_t timeout_ms,
  RinFabricDistributedProgressV1* progress);
CUresult CUDAAPI rinfabricDistributedEnqueueV3(uint64_t comm,RinFabricCollectiveOpV1 op,
  RinFabricDistributedTypeV2 type,RinFabricDistributedReductionV3 reduction,
  CUdeviceptr send,CUdeviceptr recv,uint64_t shard_bytes,size_t root,CUstream stream,
  uint32_t timeout_ms,uint64_t* job);
// V4 adds a distinct source rank for a closed directed cycle exchange.
// Each rank sends/receives the same typed byte count. Other operations
// require source=0. Cycle source and destination must differ.
CUresult CUDAAPI rinfabricDistributedSubmitV4(uint64_t comm,RinFabricCollectiveOpV1 op,
  RinFabricDistributedTypeV2 type,RinFabricDistributedReductionV3 reduction,
  CUdeviceptr send,CUdeviceptr recv,uint64_t shard_bytes,size_t root,size_t source,
  uint32_t timeout_ms,RinFabricDistributedProgressV1* progress);
CUresult CUDAAPI rinfabricDistributedEnqueueV4(uint64_t comm,RinFabricCollectiveOpV1 op,
  RinFabricDistributedTypeV2 type,RinFabricDistributedReductionV3 reduction,
  CUdeviceptr send,CUdeviceptr recv,uint64_t shard_bytes,size_t root,size_t source,
  CUstream stream,uint32_t timeout_ms,uint64_t* job);
// Grouped P2P: one communicator and one stream, up to 16 messages.
// Send/receive ranges must not overlap (send/send overlap is allowed).
// Progress is total confirmed local bytes across all message descriptors.
typedef struct RinFabricDistributedPeerMessageV1 {
  RinFabricCollectiveOpV1 op; // SEND_V3 or RECV_V3
  RinFabricDistributedTypeV2 type;
  CUdeviceptr buffer;
  uint64_t bytes;
  size_t peer;
} RinFabricDistributedPeerMessageV1;
CUresult CUDAAPI rinfabricDistributedPeerBatchV1(uint64_t comm,
  const RinFabricDistributedPeerMessageV1* messages,size_t count,uint32_t timeout_ms,
  RinFabricDistributedProgressV1* progress);
CUresult CUDAAPI rinfabricDistributedPeerBatchEnqueueV1(uint64_t comm,
  const RinFabricDistributedPeerMessageV1* messages,size_t count,CUstream stream,
  uint32_t timeout_ms,uint64_t* job);
// V2 takes one stream token per message (count entries). All explicit
// tokens must belong to the rank context. Repeated tokens are deduped.
// Implicit/legacy/per-thread tokens conservatively fence the full
// context; all involved stream dependencies complete before payload.
// Async V2 copies both descriptor and stream arrays before admission;
// later calls on this context may block until the entire batch ends.
CUresult CUDAAPI rinfabricDistributedPeerBatchV2(uint64_t comm,
  const RinFabricDistributedPeerMessageV1* messages,size_t count,const CUstream* streams,
  uint32_t timeout_ms,RinFabricDistributedProgressV1* progress);
CUresult CUDAAPI rinfabricDistributedPeerBatchEnqueueV2(uint64_t comm,
  const RinFabricDistributedPeerMessageV1* messages,size_t count,const CUstream* streams,
  uint32_t timeout_ms,uint64_t* job);
// Ordered phases; contiguous P2P descriptors are fused. Explicit streams
// are validated; implicit/legacy/PTDS tokens fence the entire context.
// No worker-thread PTDS lookup is performed.
// All descriptors validated and copied before admission. A single job
// owns the context until every phase finishes; timeout covers the group.
typedef struct RinFabricDistributedGroupOpV1 {
  RinFabricCollectiveOpV1 op;
  RinFabricDistributedTypeV2 type;
  RinFabricDistributedReductionV3 reduction;
  CUdeviceptr send,recv;
  uint64_t bytes;
  size_t root,source;
  CUstream stream;
} RinFabricDistributedGroupOpV1;
CUresult CUDAAPI rinfabricDistributedGroupEnqueueV1(uint64_t comm,
  const RinFabricDistributedGroupOpV1* ops,size_t count,uint32_t timeout_ms,uint64_t* job);
// Logical registration pins a validated remote allocation, not a NIC mapping.
CUresult CUDAAPI rinfabricDistributedRegisterV1(uint64_t comm,CUdeviceptr ptr,uint64_t bytes,uintptr_t* handle);
CUresult CUDAAPI rinfabricDistributedDeregisterV1(uint64_t comm,uintptr_t handle);
CUresult CUDAAPI rinfabricDistributedDeregisterAllV1(uint64_t comm);
// Host-only split control, fixed records 8/132/4 bytes.
CUresult CUDAAPI rinfabricDistributedSplitControlV1(uint64_t comm,const void* input,size_t bytes,void* output,size_t output_bytes,uint32_t timeout_ms);
CUresult CUDAAPI rinfabricDistributedCloseV1(uint64_t comm,uint32_t timeout_ms);
// On successful admission the bridge is exclusively owned by the job
// until terminal query/release. Busy rejection leaves the bridge live.
// A terminal job CUDA_ERROR_NOT_READY denotes network timeout.
CUresult CUDAAPI rinfabricDistributedCloseEnqueueV1(uint64_t comm,uint32_t timeout_ms,uint64_t* job);
// Thread-safe one-shot cancellation request; reap jobs before Abort.
CUresult CUDAAPI rinfabricDistributedCancelV1(uint64_t comm);
CUresult CUDAAPI rinfabricDistributedAbortV1(uint64_t comm);
#ifdef __cplusplus
}
#endif
