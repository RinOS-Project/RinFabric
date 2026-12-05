// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/nccl_compat.h>
#include <rinfabric/nccl_config_validation.hpp>
#include <rinfabric/abort_signal.hpp>
#include <rinfabric/nccl_diagnostic.hpp>
#include <array>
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
  using rinfabric::validate_nccl_config;
  using rinfabric::nccl_config_extent;
  using rinfabric::nccl_config_storage;
  ncclConfig_t config=NCCL_CONFIG_INITIALIZER;
  if(config.size!=sizeof(config)||config.magic!=NCCL_API_MAGIC||
     validate_nccl_config(&config)!=ncclSuccess||validate_nccl_config(nullptr)!=ncclSuccess)return 16;
  config.blocking=1;config.netName="RinFabric";config.collnetEnable=0;config.splitShare=0;
  if(validate_nccl_config(&config)!=ncclSuccess)return 17;
  config.blocking=0;comm=reinterpret_cast<ncclComm_t>(123);
  bool nonblocking=false;
  if(validate_nccl_config(&config,&nonblocking)!=ncclSuccess||!nonblocking)return 18;
  config.blocking=2;
  if(validate_nccl_config(&config)!=ncclInvalidArgument)return 19;
  config=NCCL_CONFIG_INITIALIZER;config.magic=0;
  if(validate_nccl_config(&config)!=ncclInvalidArgument)return 20;
  config=NCCL_CONFIG_INITIALIZER;config.size=sizeof(config)-1;
  if(validate_nccl_config(&config)!=ncclInvalidArgument)return 21;
  config=NCCL_CONFIG_INITIALIZER;config.version=99999;
  if(validate_nccl_config(&config)!=ncclInvalidArgument)return 22;
  config=NCCL_CONFIG_INITIALIZER;config.netName="IB";
  if(validate_nccl_config(&config)!=ncclInvalidUsage)return 23;
  config=NCCL_CONFIG_INITIALIZER;config.minCTAs=1;
  if(validate_nccl_config(&config)!=ncclInvalidUsage)return 24;
  config=NCCL_CONFIG_INITIALIZER;config.nvlsHostMode=1;
  if(validate_nccl_config(&config)!=ncclInvalidUsage)return 25;
  // Real shorter ABI prefixes with nonzero tail padding. Version, not
  // aligned storage length, controls the last field copied.
  for(unsigned ver:{21403u,21505u,21605u,21701u,21805u,21903u,22005u,22105u,
      22203u,22304u,22403u,22501u,22602u,22605u,22705u,22707u,22803u,22907u,23004u,23102u,23203u}){
    config=NCCL_CONFIG_INITIALIZER;config.version=ver;
    auto extent=nccl_config_extent(ver);config.size=nccl_config_storage(extent);
    alignas(ncclConfig_t) std::array<unsigned char,sizeof(ncclConfig_t)> old;
    old.fill(0x55);std::memcpy(old.data(),&config,extent);
    if(validate_nccl_config(old.data())!=ncclSuccess)return 26;
    // Deliberately alter the declared size while keeping version valid.
    auto wrong=config.size+alignof(ncclConfig_t);std::memcpy(old.data(),&wrong,sizeof(wrong));
    if(validate_nccl_config(old.data())!=ncclInvalidArgument)return 27;
  }
  struct Legacy {size_t size;unsigned magic,version;int blocking;};
  Legacy old{sizeof(Legacy),NCCL_API_MAGIC,21403u,1};
  if(validate_nccl_config(&old)!=ncclSuccess)return 28;
  old.blocking=0;
  nonblocking=false;
  if(validate_nccl_config(&old,&nonblocking)!=ncclSuccess||!nonblocking)return 29;
  config=NCCL_CONFIG_INITIALIZER;
  if(ncclCommInitRankConfig(&comm,0,id,0,&config)!=ncclInvalidArgument||comm||
     ncclCommInitRankConfig(nullptr,1,id,0,nullptr)!=ncclInvalidArgument)return 30;
  if(ncclGroupStart()!=ncclSuccess||ncclCommInitRankConfig(&comm,1,id,0,&config)!=ncclInvalidUsage||
     comm||ncclGroupEnd()!=ncclInvalidUsage)return 31;
  // Config validation must not change the uninitialized-CUDA path:
  // use the same invalid all-zero bootstrap ID for both entrypoints.
  auto plain=ncclCommInitRank(&comm,1,id,0);
  if(plain==ncclSuccess||comm)return 32;
  if(ncclCommInitRankConfig(&comm,1,id,0,&config)!=plain||comm||
     ncclCommInitRankConfig(&comm,1,id,0,nullptr)!=plain||comm)return 33;
  config.blocking=0;
  if(ncclCommInitRankConfig(&comm,1,id,0,&config)!=plain||comm)return 34;
  config.blocking=1;nonblocking=true;
  if(validate_nccl_config(&config,&nonblocking)!=ncclSuccess||nonblocking)return 35;
  // Invalid init/config poisons the outer group before network work.
  if(ncclGroupStart()!=ncclSuccess||ncclCommInitRank(&comm,0,id,0)!=ncclInvalidArgument||
     comm||ncclGroupEnd()!=ncclInvalidUsage)return 36;
  config=NCCL_CONFIG_INITIALIZER;config.magic=0;
  if(ncclGroupStart()!=ncclSuccess||
     ncclCommInitRankConfig(&comm,1,id,0,&config)!=ncclInvalidArgument||
     comm||ncclGroupEnd()!=ncclInvalidUsage)return 37;
  config=NCCL_CONFIG_INITIALIZER;config.blocking=0;
  if(ncclGroupStart()!=ncclSuccess||ncclGroupStart()!=ncclSuccess||
     ncclCommInitRankConfig(&comm,1,id,0,&config)!=ncclInvalidUsage||
     comm||ncclGroupEnd()!=ncclInvalidUsage||ncclGroupEnd()!=ncclInvalidUsage)return 38;
  if(ncclGroupStart()!=ncclSuccess||ncclGroupEnd()!=ncclSuccess)return 39;
  std::array<ncclComm_t,4> all{};
  if(ncclCommInitAll(nullptr,1,nullptr)!=ncclInvalidArgument||
     ncclCommInitAll(all.data(),0,nullptr)!=ncclInvalidArgument||
     ncclCommInitAll(all.data(),5,nullptr)!=ncclInvalidArgument)return 40;
  const int duplicate[]{0,0},negative[]{-1};
  // No CUDA or network I/O for invalid local ordinals (manual mode
  // is separately rejected; the test environment uses automatic).
  all.fill(reinterpret_cast<ncclComm_t>(123));
  if(ncclCommInitAll(all.data(),2,duplicate)!=ncclInvalidArgument||all[0]||all[1])return 41;
  if(ncclCommInitAll(all.data(),1,negative)!=ncclInvalidArgument||all[0])return 42;
  if(ncclGroupStart()!=ncclSuccess||ncclCommInitAll(all.data(),1,nullptr)!=ncclInvalidUsage||
     all[0]||ncclGroupEnd()!=ncclInvalidUsage)return 43;
  // A separate requester can cancel while the execution owner is
  // blocked. Late publication observes the sticky request as well.
  {
    rinfabric::AbortSignal<4> signal;
    std::atomic<unsigned> mask{0};
    auto cancel=[&](uint64_t id){mask.fetch_or(1u<<id);};
    signal.publish(1,cancel);
    auto batch=std::make_shared<rinfabric::AbortBatch<4>>(std::array<uint64_t,4>{1,2,3,0});
    signal.attach(batch,cancel);
    std::thread requester([&]{signal.request(cancel);});requester.join();
    if(!signal.requested()||!batch->requested()||mask.load()!=14)return 44;
    signal.publish(4,cancel);if(mask.load()!=30)return 45;
    batch->retire();signal.detach();mask.store(0);
    batch->request(cancel);if(mask.load())return 46;
    signal.publish(0,cancel);signal.request(cancel);if(mask.load())return 47;
  }
  comm=reinterpret_cast<ncclComm_t>(123);
  if(ncclCommSplit(nullptr,0,0,&comm,nullptr)!=ncclInvalidArgument||comm)return 48;
  if(ncclCommSplit(nullptr,-2,0,&comm,nullptr)!=ncclInvalidArgument||comm)return 49;
  if(ncclCommSplit(nullptr,0,0,nullptr,nullptr)!=ncclInvalidArgument)return 50;
  if(ncclGroupStart()!=ncclSuccess||ncclCommSplit(nullptr,NCCL_SPLIT_NOCOLOR,0,&comm,nullptr)!=ncclInvalidUsage||
     comm||ncclGroupEnd()!=ncclInvalidUsage)return 51;
  void* registered=reinterpret_cast<void*>(123);
  if(ncclCommRegister(nullptr,reinterpret_cast<void*>(1),1,&registered)!=ncclInvalidArgument||registered)return 52;
  if(ncclCommDeregister(nullptr,reinterpret_cast<void*>(1))!=ncclInvalidArgument||
     ncclCommDeregister(nullptr,nullptr)!=ncclInvalidArgument)return 53;
  if(ncclCommRegister(nullptr,nullptr,1,&registered)!=ncclInvalidArgument||registered)return 54;
  if(!std::strstr(ncclGetLastError(nullptr),"ncclCommRegister")||
     !std::strstr(ncclGetLastError(nullptr),"NCCL=4"))return 55;
  if(ncclGetVersion(&version)!=ncclSuccess||!std::strstr(ncclGetLastError(nullptr),"ncclCommRegister"))return 56;
  std::atomic<bool> isolated{false};
  std::thread diagnostic_reader([&]{
    if(std::strcmp(ncclGetLastError(nullptr),"no recorded thread error"))return;
    ncclCommAbort(nullptr);
    isolated.store(std::strstr(ncclGetLastError(nullptr),"ncclCommAbort")!=nullptr);
  });diagnostic_reader.join();
  if(!isolated.load()||!std::strstr(ncclGetLastError(nullptr),"ncclCommRegister")||
     std::strcmp(ncclGetLastError(reinterpret_cast<ncclComm_t>(123)),"invalid communicator"))return 57;
  {
    rinfabric::NcclDiagnostic diagnostic;
    diagnostic.record(ncclInProgress,rinfabric::NcclStage::close,600);
    if(diagnostic.get().result)return 58;
    diagnostic.record(ncclTimeout,rinfabric::NcclStage::collective,600);
    diagnostic.record(ncclInternalError,rinfabric::NcclStage::close,999);
    const auto failure=diagnostic.get();
    if(failure.result!=ncclTimeout||failure.stage!=rinfabric::NcclStage::collective||failure.cuda!=600)return 59;
  }
  return 0;
}
