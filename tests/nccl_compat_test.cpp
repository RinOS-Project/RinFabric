// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/nccl_compat.h>
#include <type_traits>
#include <thread>
#include <atomic>
#include <cstring>
static_assert(sizeof(ncclUniqueId)==128&&sizeof(ncclResult_t)==4&&sizeof(ncclDataType_t)==4&&sizeof(ncclRedOp_t)==4);
static_assert(ncclFloat32==7&&ncclSum==0&&ncclInProgress==7);
int main(){
  int version=123;if(ncclGetVersion(&version)!=ncclSuccess||version!=0||ncclGetVersion(nullptr)!=ncclInvalidArgument)return 1;
  if(!ncclGetErrorString(ncclInvalidUsage)||!std::strcmp(ncclGetErrorString(ncclSuccess),ncclGetErrorString(ncclInvalidUsage)))return 2;
  ncclComm_t comm=reinterpret_cast<ncclComm_t>(123);ncclUniqueId id{};
  if(ncclCommInitRank(&comm,0,id,0)!=ncclInvalidArgument||comm)return 3;
  int rank=123;ncclResult_t error=ncclSuccess;
  if(ncclCommUserRank(nullptr,&rank)!=ncclInvalidArgument||rank!=123||
     ncclCommGetAsyncError(nullptr,&error)!=ncclInvalidArgument||error!=ncclSuccess)return 4;
  if(ncclCommFinalize(nullptr)!=ncclInvalidArgument||ncclCommDestroy(nullptr)!=ncclInvalidArgument||
     ncclCommAbort(nullptr)!=ncclInvalidArgument)return 5;
  if(ncclAllReduce(nullptr,nullptr,1,ncclFloat32,ncclSum,nullptr,nullptr)!=ncclInvalidArgument)return 6;
  if(ncclGroupEnd()!=ncclInvalidUsage||ncclGroupStart()!=ncclSuccess||
     ncclGroupStart()!=ncclSuccess||ncclGroupEnd()!=ncclSuccess||ncclGroupEnd()!=ncclSuccess)return 7;
  for(int i=0;i<8;++i)if(ncclGroupStart()!=ncclSuccess)return 8;
  if(ncclGroupStart()!=ncclInvalidUsage)return 9;
  for(int i=0;i<8;++i)if(ncclGroupEnd()!=ncclInvalidUsage)return 10;
  if(ncclGroupStart()!=ncclSuccess||ncclCommInitRank(&comm,1,id,0)!=ncclInvalidUsage||
     ncclGroupEnd()!=ncclInvalidUsage||comm)return 11;
  if(ncclGroupStart()!=ncclSuccess||
     ncclAllGather(nullptr,nullptr,1,ncclFloat32,nullptr,nullptr)!=ncclInvalidArgument||
     ncclGroupEnd()!=ncclInvalidUsage)return 12;
  if(ncclGroupStart()!=ncclSuccess)return 13;
  std::atomic<bool> independent{false};
  std::thread worker([&]{independent=ncclGroupEnd()==ncclInvalidUsage&&
    ncclGroupStart()==ncclSuccess&&ncclGroupEnd()==ncclSuccess;});
  worker.join();if(!independent||ncclGroupEnd()!=ncclSuccess)return 14;
  if(ncclSend(nullptr,1,ncclFloat32,0,nullptr,nullptr)!=ncclInvalidArgument||
     ncclRecv(nullptr,1,ncclFloat32,0,nullptr,nullptr)!=ncclInvalidArgument)return 15;
  return 0;
}
