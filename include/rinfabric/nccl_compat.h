// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cuda_runtime_api.h>
#include <stddef.h>
#include <limits.h>
#if defined(_WIN32)
# if defined(RINFABRIC_NCCL_BUILD)
#  define RF_NCCL_API __declspec(dllexport)
# else
#  define RF_NCCL_API __declspec(dllimport)
# endif
#else
# define RF_NCCL_API __attribute__((visibility("default")))
#endif
#ifdef __cplusplus
extern "C" {
#endif
// Deliberately partial NCCL C ABI, not a full vendor NCCL replacement.
// No vendor version or soname is advertised.
typedef struct ncclComm* ncclComm_t;
#define NCCL_UNIQUE_ID_BYTES 128
#define NCCL_SPLIT_NOCOLOR (-1)
typedef struct {char internal[NCCL_UNIQUE_ID_BYTES];} ncclUniqueId;
typedef enum {ncclSuccess=0,ncclUnhandledCudaError=1,ncclSystemError=2,ncclInternalError=3,
  ncclInvalidArgument=4,ncclInvalidUsage=5,ncclRemoteError=6,ncclInProgress=7,ncclTimeout=8} ncclResult_t;
typedef enum {ncclInt8=0,ncclChar=0,ncclUint8=1,ncclInt32=2,ncclInt=2,ncclUint32=3,
  ncclInt64=4,ncclUint64=5,ncclFloat16=6,ncclHalf=6,ncclFloat32=7,ncclFloat=7,
  ncclFloat64=8,ncclDouble=8,ncclBfloat16=9,ncclFloat8e4m3=10,ncclFloat8e5m2=11} ncclDataType_t;
typedef enum {ncclSum=0,ncclProd=1,ncclMax=2,ncclMin=3,ncclAvg=4,ncclMaxRedOp=0x7fffffff} ncclRedOp_t;
// Config layout matching the published NCCL 2.32.3 header.
// The layout version is not a claim of full NCCL version compatibility.
#define NCCL_CONFIG_UNDEF_INT INT_MIN
#define NCCL_CONFIG_UNDEF_PTR NULL
#define NCCL_API_MAGIC 0xcafebeefu
#define RINFABRIC_NCCL_CONFIG_VERSION 23203u
typedef struct ncclConfig_v23100 {
  size_t size;
  unsigned int magic,version;
  int blocking,cgaClusterSize,minCTAs,maxCTAs;
  const char* netName;
  int splitShare,trafficClass;
  const char* commName;
  int collnetEnable;
  int CTAPolicy;
  int shrinkShare;
  int nvlsCTAs;
  int nChannelsPerNetPeer;
  int nvlinkCentricSched;
  int graphUsageMode;
  int numRmaCtx;
  int maxP2pPeers;
  int graphStreamOrdering;
  int launchOrderImplicit;
  int numRmaSig;
  int rmaEagerInit;
  int hostCftMode;
  int nvlsHostMode;
} ncclConfig_t;
#define NCCL_CONFIG_INITIALIZER { \
  sizeof(ncclConfig_t), \
  NCCL_API_MAGIC, \
  RINFABRIC_NCCL_CONFIG_VERSION, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_PTR, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_PTR, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT, \
  NCCL_CONFIG_UNDEF_INT }
RF_NCCL_API ncclResult_t ncclGetVersion(int*);
RF_NCCL_API const char* ncclGetErrorString(ncclResult_t);
// First observed communicator failure, or latest failed API on this
// thread when comm is NULL. No polling or execution-lock acquisition.
// Returned text is valid until the next call on the same thread.
RF_NCCL_API const char* ncclGetLastError(ncclComm_t);
RF_NCCL_API ncclResult_t ncclGetUniqueId(ncclUniqueId*);
// In an init-only group, capture the current remote context
// at each call. Keep output storage valid through the outer GroupEnd;
// blocking handles publish on success; nonblocking handles publish at
// outer GroupEnd with ncclInProgress (max four, uniform blocking mode).
RF_NCCL_API ncclResult_t ncclCommInitRank(ncclComm_t*,int,ncclUniqueId,int);
// Automatic authenticated bootstrap, one distinct proxy primary
// context per device (1..4). NULL devlist selects ordinals 0..n-1.
// All output slots are published together on success.
RF_NCCL_API ncclResult_t ncclCommInitAll(ncclComm_t*,int,const int*);
// Blocking/default config uses the authenticated bootstrap. With
// blocking=0, a successful launch returns ncclInProgress and a handle;
// poll ncclCommGetAsyncError before using it. Unsupported tuning fails
// before network IO. Nonblocking groups support ordered phases per communicator. Implicit,
// legacy and per-thread default streams use conservative context fences.
// Nonblocking Destroy starts collective close, returns ncclInProgress;
// poll async error then retry Destroy to consume the terminal handle.
RF_NCCL_API ncclResult_t ncclCommInitRankConfig(ncclComm_t*,int,ncclUniqueId,int,ncclConfig_t*);
// Blocking independent child, key order with parent rank tie-break.
// NOCOLOR participates but returns NULL. Automatic bootstrap only;
// grouped/nonblocking/InitAll-parent split is not supported.
RF_NCCL_API ncclResult_t ncclCommSplit(ncclComm_t,int,int,ncclComm_t*,ncclConfig_t*);
// Logical remote allocation registration. No direct NIC registration
// or zero-copy acceleration is claimed. Handles are communicator-owned.
RF_NCCL_API ncclResult_t ncclCommRegister(ncclComm_t,void*,size_t,void**);
RF_NCCL_API ncclResult_t ncclCommDeregister(ncclComm_t,void*);
RF_NCCL_API ncclResult_t ncclCommCount(ncclComm_t,int*);
RF_NCCL_API ncclResult_t ncclCommUserRank(ncclComm_t,int*);
RF_NCCL_API ncclResult_t ncclCommCuDevice(ncclComm_t,int*);
RF_NCCL_API ncclResult_t ncclCommGetAsyncError(ncclComm_t,ncclResult_t*);
RF_NCCL_API ncclResult_t ncclCommFinalize(ncclComm_t);
RF_NCCL_API ncclResult_t ncclCommDestroy(ncclComm_t);
// InitAll abort signals all local ranks, including transferred bridges.
// Requests cancellation of admitted transport I/O, including blocking
// calls and Close, without waiting for the communicator execution lock.
// Retry on ncclInProgress until worker ownership is safely retired.
// Pending initialization jobs can also be cancelled before publication.
// Already executing device RPC may still require its original deadline.
RF_NCCL_API ncclResult_t ncclCommAbort(ncclComm_t);
RF_NCCL_API ncclResult_t ncclBroadcast(const void*,void*,size_t,ncclDataType_t,int,ncclComm_t,cudaStream_t);
RF_NCCL_API ncclResult_t ncclBcast(void*,size_t,ncclDataType_t,int,ncclComm_t,cudaStream_t);
RF_NCCL_API ncclResult_t ncclAllGather(const void*,void*,size_t,ncclDataType_t,ncclComm_t,cudaStream_t);
RF_NCCL_API ncclResult_t ncclAllReduce(const void*,void*,size_t,ncclDataType_t,ncclRedOp_t,ncclComm_t,cudaStream_t);
RF_NCCL_API ncclResult_t ncclReduceScatter(const void*,void*,size_t,ncclDataType_t,ncclRedOp_t,ncclComm_t,cudaStream_t);
RF_NCCL_API ncclResult_t ncclSend(const void*,size_t,ncclDataType_t,int,ncclComm_t,cudaStream_t);
RF_NCCL_API ncclResult_t ncclRecv(void*,size_t,ncclDataType_t,int,ncclComm_t,cudaStream_t);
RF_NCCL_API ncclResult_t ncclGroupStart(void);
RF_NCCL_API ncclResult_t ncclGroupEnd(void);
#ifdef __cplusplus
}
#endif
