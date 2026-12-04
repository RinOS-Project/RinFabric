// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cuda_runtime_api.h>
#include <stddef.h>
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
typedef struct {char internal[NCCL_UNIQUE_ID_BYTES];} ncclUniqueId;
typedef enum {ncclSuccess=0,ncclUnhandledCudaError=1,ncclSystemError=2,ncclInternalError=3,
  ncclInvalidArgument=4,ncclInvalidUsage=5,ncclRemoteError=6,ncclInProgress=7,ncclTimeout=8} ncclResult_t;
typedef enum {ncclInt8=0,ncclChar=0,ncclUint8=1,ncclInt32=2,ncclInt=2,ncclUint32=3,
  ncclInt64=4,ncclUint64=5,ncclFloat16=6,ncclHalf=6,ncclFloat32=7,ncclFloat=7,
  ncclFloat64=8,ncclDouble=8,ncclBfloat16=9,ncclFloat8e4m3=10,ncclFloat8e5m2=11} ncclDataType_t;
typedef enum {ncclSum=0,ncclProd=1,ncclMax=2,ncclMin=3,ncclAvg=4,ncclMaxRedOp=0x7fffffff} ncclRedOp_t;
RF_NCCL_API ncclResult_t ncclGetVersion(int*);
RF_NCCL_API const char* ncclGetErrorString(ncclResult_t);
RF_NCCL_API ncclResult_t ncclGetUniqueId(ncclUniqueId*);
RF_NCCL_API ncclResult_t ncclCommInitRank(ncclComm_t*,int,ncclUniqueId,int);
RF_NCCL_API ncclResult_t ncclCommCount(ncclComm_t,int*);
RF_NCCL_API ncclResult_t ncclCommUserRank(ncclComm_t,int*);
RF_NCCL_API ncclResult_t ncclCommCuDevice(ncclComm_t,int*);
RF_NCCL_API ncclResult_t ncclCommGetAsyncError(ncclComm_t,ncclResult_t*);
RF_NCCL_API ncclResult_t ncclCommFinalize(ncclComm_t);
RF_NCCL_API ncclResult_t ncclCommDestroy(ncclComm_t);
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
