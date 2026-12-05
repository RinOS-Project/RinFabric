// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/nccl_compat.h>
#include <rinfabric/nccl_config_validation.hpp>
#include <rinfabric/proxy_collective.h>
#include <rinfabric/distributed_collective.hpp>
#include <rinfabric/group_partition.hpp>
#include <rinfabric/group_phase_plan.hpp>
#include <rinfabric/abort_signal.hpp>
#include <rinfabric/nccl_diagnostic.hpp>
#include <cstdio>
#include <openssl/crypto.h>
#include <openssl/ssl.h>
#include <future>
#include <atomic>
#include <vector>
#include <array>
#include <charconv>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <limits>
#include <memory>
#include <string>
#include <mutex>
#include <unordered_map>
#include <algorithm>
#include <chrono>
#include <bit>
#include <thread>
namespace {
constexpr unsigned default_timeout=60000,rank_limit=64,group_limit=16,depth_limit=8,group_comm_limit=4;
// All ranks of InitAll are local. Retired ranks transfer their idle
// bridges here; the last retirement closes all ranks concurrently.
struct LocalInitAll {
  std::mutex mutex;
  std::array<uint64_t,group_comm_limit> bridges{};
  std::array<unsigned,group_comm_limit> timeouts{};
  std::size_t count=0,retired=0;
  bool failed=false,close_attempted=false;
  ncclResult_t error=ncclSuccess;
  std::atomic<bool> retiring{false};
  // Published before any InitAll handle becomes visible. Independent
  // of the retirement mutex, including during collective Close.
  std::atomic<std::shared_ptr<rinfabric::AbortBatch<group_comm_limit>>> shutdown;
};
struct AsyncInitGroup {
  std::mutex mutex;
  std::array<uint64_t,group_comm_limit> jobs{},bridges{};
  ncclResult_t status=ncclSuccess;
  bool terminal=false;
  // Normally every job is consumed by polling before the last Comm
  // drops its reference. Unclaimed successful bridges remain owned.
  ~AsyncInitGroup(){for(auto bridge:bridges)if(bridge)rinfabricDistributedAbortV1(bridge);}
};
// All admitted job IDs stay owned by this shared batch until terminal
// query and release. No background NCCL thread or Comm reference cycle.
struct AsyncDataGroup {
  std::mutex mutex;
  std::array<uint64_t,group_comm_limit> jobs{},bridges{};
  ncclResult_t error=ncclSuccess;
  bool cancel_requested=false;
};
struct Comm {
  std::mutex mutex;
  uint64_t bridge=0,job=0,init_job=0,close_job=0,close_bridge=0;
  CUcontext context=nullptr;
  int rank=0,ranks=0,device=0;
  bool finalized=false,closed=false,nonblocking=false,finalizing=false;
  rinfabric::AbortSignal<group_comm_limit> abort;
  rinfabric::NcclDiagnostic diagnostic;
  ncclResult_t error=ncclSuccess;
  unsigned timeout=default_timeout;
  std::shared_ptr<LocalInitAll> local;
  bool primary_owned=false,local_handed_off=false;
  bool closing=false;
  std::shared_ptr<AsyncInitGroup> async_init;
  std::size_t async_index=0;
  std::shared_ptr<AsyncDataGroup> async_data;
};
struct Registry {
  std::mutex mutex;
  std::uintptr_t next=1;
  std::unordered_map<std::uintptr_t,std::shared_ptr<Comm>> comms;
};
Registry& registry(){static Registry r;return r;}
std::shared_ptr<Comm> find(ncclComm_t c){
  auto& r=registry();std::lock_guard lock(r.mutex);
  auto i=r.comms.find(reinterpret_cast<std::uintptr_t>(c));
  return i==r.comms.end()?nullptr:i->second;
}
void erase(ncclComm_t c){
  auto& r=registry();std::lock_guard lock(r.mutex);r.comms.erase(reinterpret_cast<std::uintptr_t>(c));
}
ncclResult_t convert(CUresult r){
  switch(r){
    case CUDA_SUCCESS:return ncclSuccess;
    case CUDA_ERROR_INVALID_VALUE:case CUDA_ERROR_INVALID_HANDLE:return ncclInvalidArgument;
    case CUDA_ERROR_NOT_SUPPORTED:return ncclInvalidUsage;
    case CUDA_ERROR_NOT_READY:return ncclInProgress;
    case CUDA_ERROR_OUT_OF_MEMORY:return ncclSystemError;
    default:return ncclUnhandledCudaError;
  }
}
using rinfabric::NcclStage;
void fail_comm(Comm& c,ncclResult_t result,NcclStage stage,int cuda=-1)noexcept{
  if(c.error==ncclSuccess&&result!=ncclSuccess&&result!=ncclInProgress){
    c.error=result;c.diagnostic.record(result,stage,cuda);
  }
}
struct ThreadFailure {const char* api=nullptr;ncclResult_t result=ncclSuccess;};
thread_local ThreadFailure last_api_failure;
thread_local std::array<char,256> diagnostic_text{};
void remember_api(const char* api,ncclResult_t result)noexcept{
  if(result!=ncclSuccess&&result!=ncclInProgress)last_api_failure={api,result};
}
const char* stage_name(NcclStage stage)noexcept{
  switch(stage){
    case NcclStage::initialize:return "initialize";
    case NcclStage::group_initialize:return "group initialize";
    case NcclStage::collective:return "collective";
    case NcclStage::group_collective:return "group collective";
    case NcclStage::close:return "close";
    case NcclStage::split:return "split";
    case NcclStage::abort:return "abort";
    default:return "unknown";
  }
}
template<class F> ncclResult_t protect(F&& f)noexcept{
  try{return f();}catch(const std::bad_alloc&){return ncclSystemError;}catch(...){return ncclInternalError;}
}
template<std::size_t N> bool read_exact_file(const char* path,std::array<unsigned char,N>& bytes){
  if(!path||!*path)return false;
  std::ifstream in(path,std::ios::binary);
  if(!in.read(reinterpret_cast<char*>(bytes.data()),N))return false;
  return in.peek()==std::char_traits<char>::eof()&&!in.bad()&&
    std::any_of(bytes.begin(),bytes.end(),[](auto b){return b!=0;});
}
template<class T> bool env_number(const char* name,T& value){
  const char* p=std::getenv(name);if(!p||!*p)return false;
  auto end=p+std::strlen(p);auto [at,ec]=std::from_chars(p,end,value);
  return ec==std::errc{}&&at==end;
}
bool load_timeout(unsigned& timeout){
  return !std::getenv("RINFABRIC_NCCL_TIMEOUT_MS")||
    (env_number("RINFABRIC_NCCL_TIMEOUT_MS",timeout)&&timeout&&timeout<=600000);
}
bool present(const char* p){return p&&*p;}
using namespace rinfabric;
struct Bootstrap {
  DistributedBootstrapId id{};
  DistributedTicket ticket{};
  DistributedBootstrapEndpoint endpoint{};
  RinFabricDistributedConfigV1 config{};
  // Grouped initialization can outlive the calling thread's environment
  // settings for this rank. Never keep borrowed getenv pointers.
  std::array<std::string,5> strings{};
  unsigned timeout=default_timeout;
  ~Bootstrap(){OPENSSL_cleanse(id.data(),id.size());OPENSSL_cleanse(ticket.data(),ticket.size());}
  bool load(ncclUniqueId supplied,int rank,int ranks){
    unsigned port=0;
    std::memcpy(id.data(),supplied.internal,id.size());
    const char* address=nullptr;
    if(std::getenv("RINFABRIC_NCCL_ID_FILE")){
      DistributedBootstrapId expected{};
      const bool valid=read_exact_file(std::getenv("RINFABRIC_NCCL_ID_FILE"),expected)&&
        CRYPTO_memcmp(expected.data(),id.data(),id.size())==0;
      OPENSSL_cleanse(expected.data(),expected.size());
      if(!valid||!read_exact_file(std::getenv("RINFABRIC_NCCL_TICKET_FILE"),ticket)||
         !env_number("RINFABRIC_NCCL_PORT",port)||!port||port>65535)return false;
      address=std::getenv("RINFABRIC_NCCL_ADDRESS");
    }else{
      if(!decode_distributed_bootstrap(id,rank,ranks,endpoint,ticket))return false;
      port=endpoint.port;address=endpoint.address.c_str();
    }
    if(!load_timeout(timeout))return false;
    config={address,static_cast<uint16_t>(port),
      std::getenv("RINFABRIC_NCCL_CA"),std::getenv("RINFABRIC_NCCL_CERT"),
      std::getenv("RINFABRIC_NCCL_KEY"),std::getenv("RINFABRIC_NCCL_SERVER_DNS"),ticket.data()};
    const std::array<const char*,5> values{config.address,config.ca_file,
      config.certificate_file,config.key_file,config.server_dns_name};
    if(!std::all_of(values.begin(),values.end(),present))return false;
    for(std::size_t i=0;i<values.size();++i)strings[i]=values[i];
    config={strings[0].c_str(),static_cast<uint16_t>(port),strings[1].c_str(),
      strings[2].c_str(),strings[3].c_str(),strings[4].c_str(),ticket.data()};
    return true;
  }
};
// Each generated ID owns an already bound listener and one coordinator.
// Bounded futures are reaped on the next ID creation; no detached worker
// can outlive the library. Shutdown may wait for the configured deadline.
struct BootstrapWorkers {
  std::mutex mutex;
  std::vector<std::future<IoStatus>> workers;
};
BootstrapWorkers& bootstrap_workers(){static BootstrapWorkers workers;return workers;}
struct BootstrapSecret {
  DistributedBootstrapId id{};
  ~BootstrapSecret(){OPENSSL_cleanse(id.data(),id.size());}
};
ncclResult_t create_bootstrap(ncclUniqueId* out){
  auto ca=std::getenv("RINFABRIC_NCCL_CA"),cert=std::getenv("RINFABRIC_NCCL_SERVER_CERT"),
    key=std::getenv("RINFABRIC_NCCL_SERVER_KEY"),peer=std::getenv("RINFABRIC_NCCL_CLIENT_DNS");
  if(!present(ca)||!present(cert)||!present(key)||!present(peer))return ncclInvalidUsage;
  unsigned timeout=default_timeout;if(!load_timeout(timeout))return ncclInvalidUsage;
  const char* address=std::getenv("RINFABRIC_NCCL_ADDRESS");if(!address)address="127.0.0.1";
  TlsConfig tls{TlsRole::server,ca,cert,key,peer};
  // Initialize OpenSSL before the static worker registry so its exit
  // cleanup cannot precede the join of still-owned TLS coordinators.
  if(OPENSSL_init_ssl(0,nullptr)!=1)return ncclSystemError;
  auto& registry=bootstrap_workers();std::lock_guard lock(registry.mutex);
  std::erase_if(registry.workers,[](auto& f){return f.wait_for(std::chrono::milliseconds(0))==std::future_status::ready;});
  if(registry.workers.size()>=8)return ncclSystemError;
  // Reserve vector capacity before starting a worker, so allocation
  // failure cannot leave an unpublished live group.
  registry.workers.reserve(8);
  auto secret=std::make_shared<BootstrapSecret>();
  auto listener=prepare_distributed_bootstrap(address,secret->id);
  if(!listener)return ncclSystemError;
  const auto deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout);
  registry.workers.push_back(std::async(std::launch::async,
    [listener=std::move(listener),tls=std::move(tls),secret,deadline,timeout]{
      return serve_distributed_bootstrap(*listener,tls,secret->id,deadline,std::chrono::milliseconds(timeout));
    }));
  std::memcpy(out->internal,secret->id.data(),secret->id.size());
  return ncclSuccess;
}
struct Operation {
  ncclComm_t comm=nullptr;
  RinFabricCollectiveOpV1 op{};
  RinFabricDistributedTypeV2 type=RINFABRIC_DIST_LEGACY_V2;
  RinFabricDistributedReductionV3 reduction=RINFABRIC_DIST_SUM_V3;
  CUdeviceptr send=0,recv=0;
  uint64_t bytes=0;
  size_t root=0;
  cudaStream_t stream=nullptr;
  size_t source=0;
};
struct InitRequest {
  ncclComm_t* output=nullptr;
  std::shared_ptr<Comm> comm;
  std::shared_ptr<Bootstrap> bootstrap;
};
struct Group {
  std::size_t init_size=0;
  std::array<InitRequest,group_comm_limit> inits{};
  unsigned depth=0;
  bool invalid=false;
  std::size_t size=0;
  std::array<Operation,group_limit> ops{};
  GroupPartition<ncclComm_t,group_comm_limit,group_limit> partition{};
};
thread_local Group group;
ncclResult_t reject(ncclResult_t r){if(group.depth)group.invalid=true;return r;}
// Job registry remains owner of the async worker until positive terminal
// status. A polling timeout never discards it or permits a replay.
// Shared init status is committed only after every local job retires.
void cancel_init_group(AsyncInitGroup& owner){
  if(owner.terminal)return;
  if(owner.status==ncclSuccess)owner.status=ncclRemoteError;
  for(auto job:owner.jobs)if(job)rinfabricDistributedConnectCancelV1(job);
  for(auto bridge:owner.bridges)if(bridge)rinfabricDistributedCancelV1(bridge);
}
// Publish only monotonic proxy bridge IDs, never raw pointers. The
// cancellation channel remains valid across synchronous Close admission.
void cancel_published_bridge(uint64_t id){(void)rinfabricDistributedCancelV1(id);}
void publish_bridge(Comm& c){c.abort.publish(c.bridge,cancel_published_bridge);}
ncclResult_t poll_initialization(Comm& c){
  if(c.async_init){
    auto owner=c.async_init;
    std::lock_guard lock(owner->mutex);
    if(!owner->terminal){
      for(std::size_t i=0;i<owner->jobs.size();++i){
        auto& job=owner->jobs[i];if(!job)continue;
        CUresult completion=CUDA_ERROR_UNKNOWN;uint64_t bridge=0;
        auto rc=rinfabricDistributedConnectPollV1(job,&completion,&bridge);
        if(rc==CUDA_ERROR_NOT_READY)continue;
        if(rc!=CUDA_SUCCESS&&rc!=CUDA_ERROR_INVALID_HANDLE){
          if(owner->status==ncclSuccess)owner->status=convert(rc);
          continue;
        }
        job=0;owner->bridges[i]=bridge;
        auto result=rc!=CUDA_SUCCESS?convert(rc):completion==CUDA_ERROR_NOT_READY?ncclTimeout:convert(completion);
        if(result==ncclSuccess&&!bridge)result=ncclInternalError;
        if(owner->status==ncclSuccess&&result!=ncclSuccess)owner->status=result;
      }
      if(owner->status!=ncclSuccess){c.diagnostic.record(owner->status,NcclStage::group_initialize);cancel_init_group(*owner);}
      if(std::any_of(owner->jobs.begin(),owner->jobs.end(),[](auto id){return id!=0;}))return ncclInProgress;
      if(owner->status!=ncclSuccess)for(auto& bridge:owner->bridges)if(bridge){
        auto rc=rinfabricDistributedAbortV1(bridge);
        if(rc==CUDA_SUCCESS||rc==CUDA_ERROR_INVALID_HANDLE)bridge=0;
        else return ncclInProgress;
      }
      owner->terminal=true;
    }
    fail_comm(c,owner->status,NcclStage::group_initialize);
    if(c.error==ncclSuccess){
      c.bridge=owner->bridges[c.async_index];owner->bridges[c.async_index]=0;publish_bridge(c);
      if(!c.bridge)fail_comm(c,ncclInternalError,NcclStage::initialize);
    }
    c.async_init.reset();
    return c.error;
  }
  if(!c.init_job)return c.error;
  CUresult completion=CUDA_ERROR_UNKNOWN;uint64_t bridge=0;
  const auto rc=rinfabricDistributedConnectPollV1(c.init_job,&completion,&bridge);
  if(rc==CUDA_ERROR_NOT_READY)return ncclInProgress;
  if(rc!=CUDA_SUCCESS){
    // Keep ownership for retry unless the proxy no longer has this job.
    if(rc==CUDA_ERROR_INVALID_HANDLE)c.init_job=0;
    fail_comm(c,convert(rc),NcclStage::initialize,rc);
    return c.error;
  }
  c.init_job=0;c.bridge=bridge;publish_bridge(c);
  fail_comm(c,completion==CUDA_ERROR_NOT_READY?ncclTimeout:convert(completion),NcclStage::initialize,completion);
  if(!c.bridge)fail_comm(c,ncclInternalError,NcclStage::initialize);
  return c.error;
}
// Caller holds the Comm mutex. No code takes a Comm mutex while
// owning the shared group mutex. Cancellation never frees an I/O owner.
ncclResult_t cancel_bridge(uint64_t bridge){
  if(!bridge)return ncclSuccess;
  const auto rc=rinfabricDistributedCancelV1(bridge);
  return rc==CUDA_SUCCESS||rc==CUDA_ERROR_INVALID_HANDLE?ncclSuccess:convert(rc);
}
ncclResult_t cancel_data_group(AsyncDataGroup& owner){
  // Called under the shared batch mutex. Never cancel a bridge after
  // the shared batch has retired: another rank might have reused it.
  if(std::none_of(owner.jobs.begin(),owner.jobs.end(),[](auto id){return id!=0;}))return ncclSuccess;
  owner.cancel_requested=true;
  if(owner.error==ncclSuccess)owner.error=ncclRemoteError;
  ncclResult_t first=ncclSuccess;
  for(std::size_t i=0;i<owner.jobs.size();++i)if(owner.jobs[i]){
    auto rc=cancel_bridge(owner.bridges[i]);
    if(first==ncclSuccess&&rc!=ncclSuccess)first=rc;
  }
  return first;
}
ncclResult_t request_abort(Comm& c){
  ncclResult_t first=ncclSuccess;
  if(c.init_job){
    auto rc=rinfabricDistributedConnectCancelV1(c.init_job);
    if(rc!=CUDA_SUCCESS&&rc!=CUDA_ERROR_INVALID_HANDLE)first=convert(rc);
  }
  if(c.async_init){
    std::lock_guard lock(c.async_init->mutex);
    cancel_init_group(*c.async_init);
  }
  if(c.async_data){
    std::lock_guard lock(c.async_data->mutex);
    first=cancel_data_group(*c.async_data);
  }
  const auto rc=cancel_bridge(c.closing?c.close_bridge:c.bridge);
  return first==ncclSuccess?rc:first;
}
ncclResult_t poll_data_group(Comm& c){
  if(!c.async_data)return c.error;
  auto owner=c.async_data;
  std::lock_guard lock(owner->mutex);
  bool pending=false;
  for(auto& job:owner->jobs){
    if(!job)continue;
    CUresult completion=CUDA_ERROR_UNKNOWN;
    auto rc=rinfabricCollectiveJobQueryV1(job,&completion);
    if(rc==CUDA_ERROR_NOT_READY){pending=true;continue;}
    if(rc!=CUDA_SUCCESS){
      if(owner->error==ncclSuccess)owner->error=convert(rc);
      if(rc==CUDA_ERROR_INVALID_HANDLE)job=0;
      else pending=true;
      continue;
    }
    rc=rinfabricCollectiveJobReleaseV1(job);
    if(rc!=CUDA_SUCCESS&&rc!=CUDA_ERROR_INVALID_HANDLE){
      if(rc!=CUDA_ERROR_NOT_READY&&owner->error==ncclSuccess)owner->error=convert(rc);
      pending=true;continue;
    }
    job=0;
    if(owner->error==ncclSuccess&&completion!=CUDA_SUCCESS)
      owner->error=completion==CUDA_ERROR_NOT_READY?ncclTimeout:convert(completion);
  }
  // A terminal failure in any rank invalidates the rest of this
  // admitted batch. Wake peers instead of waiting for their deadlines.
  if(pending){
    if(owner->error!=ncclSuccess){c.diagnostic.record(owner->error,NcclStage::group_collective);cancel_data_group(*owner);}
    return ncclInProgress;
  }
  owner->bridges={};
  fail_comm(c,owner->error,NcclStage::group_collective);
  c.async_data.reset();
  return c.error;
}
ncclResult_t poll_close(Comm& c){
  if(!c.close_job)return c.error;
  CUresult completion=CUDA_ERROR_UNKNOWN;
  auto rc=rinfabricCollectiveJobQueryV1(c.close_job,&completion);
  if(rc==CUDA_ERROR_NOT_READY)return ncclInProgress;
  if(rc!=CUDA_SUCCESS){
    fail_comm(c,convert(rc),NcclStage::close,rc);
    if(rc!=CUDA_ERROR_INVALID_HANDLE)return ncclInProgress;
    c.close_job=0;c.close_bridge=0;publish_bridge(c);return c.error;
  }
  rc=rinfabricCollectiveJobReleaseV1(c.close_job);
  if(rc!=CUDA_SUCCESS&&rc!=CUDA_ERROR_INVALID_HANDLE){
    if(rc!=CUDA_ERROR_NOT_READY)fail_comm(c,convert(rc),NcclStage::close,rc);
    return ncclInProgress;
  }
  c.close_job=0;c.close_bridge=0;publish_bridge(c);
  fail_comm(c,completion==CUDA_ERROR_NOT_READY?ncclTimeout:convert(completion),NcclStage::close,completion);
  return c.error;
}
ncclResult_t reap(Comm& c,bool wait){
  if(c.closing)return poll_close(c);
  auto initial=poll_initialization(c);
  if(c.init_job||c.async_init)return initial;
  if(c.async_data)return poll_data_group(c);
  if(!c.job)return c.error;
  CUresult completion=CUDA_ERROR_UNKNOWN;
  auto r=wait?rinfabricCollectiveJobWaitV1(c.job,c.timeout,&completion):
    rinfabricCollectiveJobQueryV1(c.job,&completion);
  if(r==CUDA_ERROR_NOT_READY)return ncclInProgress;
  if(r!=CUDA_SUCCESS){fail_comm(c,convert(r),NcclStage::collective,r);if(r==CUDA_ERROR_INVALID_HANDLE)c.job=0;return c.job?ncclInProgress:c.error;}
  auto released=rinfabricCollectiveJobReleaseV1(c.job);
  if(released!=CUDA_SUCCESS&&released!=CUDA_ERROR_INVALID_HANDLE){if(released!=CUDA_ERROR_NOT_READY)fail_comm(c,convert(released),NcclStage::collective,released);return ncclInProgress;}
  c.job=0;
  fail_comm(c,completion==CUDA_ERROR_NOT_READY?ncclTimeout:convert(completion),NcclStage::collective,completion);
  return c.error;
}
// Release only our own primary-context retain, never reset the device.
// NOT_READY/NOT_SUPPORTED from the remote proxy mean no release was
// performed. Other terminal failures may already have consumed it.
ncclResult_t release_primary(Comm& c){
  if(!c.primary_owned)return ncclSuccess;
  auto rc=cuDevicePrimaryCtxRelease(c.device);
  if(rc==CUDA_ERROR_NOT_READY)return ncclInProgress;
  if(rc==CUDA_ERROR_NOT_SUPPORTED)return ncclInvalidUsage;
  c.primary_owned=false;
  return convert(rc);
}
// Called only after the rank's admitted jobs have been reaped. The
// caller owns c.mutex; other ranks never acquire it through local.
// No retirement mutex or Comm execution mutex is needed to wake all
// InitAll ranks, including bridges transferred by earlier Destroy calls.
void cancel_local(LocalInitAll& local){
  local.retiring.store(true);
  if(auto signal=local.shutdown.load())signal->request(cancel_published_bridge);
}
ncclResult_t retire_local(Comm& c,bool abort){
  auto& local=*c.local;
  local.retiring.store(true);
  auto signal=local.shutdown.load();
  if(abort)cancel_local(local);
  // Release our own retain before transferring the bridge. No shared
  // retirement mutex is held across the CUDA lifecycle call.
  ncclResult_t release=ncclSuccess;
  if(!c.local_handed_off){
    if(c.bridge){
      auto rc=rinfabricDistributedDeregisterAllV1(c.bridge);
      if(rc!=CUDA_SUCCESS&&rc!=CUDA_ERROR_INVALID_HANDLE)return convert(rc);
    }
    release=release_primary(c);
    if(c.primary_owned)return release;
    if(release!=ncclSuccess)cancel_local(local);
  }
  std::lock_guard lock(local.mutex);
  auto note=[&](ncclResult_t rc){
    if(rc!=ncclSuccess&&local.error==ncclSuccess)local.error=rc==ncclInProgress?ncclTimeout:rc;
  };
  if(!c.local_handed_off){
    local.failed=local.failed||abort||release!=ncclSuccess;
    note(release);
    local.bridges[c.rank]=c.bridge;
    local.timeouts[c.rank]=c.timeout;
    c.bridge=0;publish_bridge(c);
    c.local_handed_off=true;
    ++local.retired;
  }
  if(signal&&signal->requested())local.failed=true;
  if(local.retired<local.count){
    return release!=ncclSuccess?release:local.failed&&!abort?ncclRemoteError:ncclSuccess;
  }
  // Only the final rank can reach this point: preceding ranks have
  // committed their transfer of ownership and their handles can retire.
  // Keep this final handle on any retryable cleanup rejection.
  if(!local.failed&&!local.close_attempted){
    local.close_attempted=true;
    std::array<ncclResult_t,group_comm_limit> results{};
    bool launched=false;
    try{
      launched=run_group_workers(local.count,[&](std::size_t i)noexcept{
        auto rc=protect([&]{
          if(!local.bridges[i])return ncclInternalError;
          auto status=rinfabricDistributedCloseV1(local.bridges[i],local.timeouts[i]);
          if(status==CUDA_SUCCESS||status==CUDA_ERROR_INVALID_HANDLE)local.bridges[i]=0;
          return status==CUDA_ERROR_NOT_READY?ncclTimeout:convert(status);
        });
        if(rc!=ncclSuccess&&signal)signal->request(cancel_published_bridge);
        return rc;
      },results);
    }catch(...){launched=false;}
    if(!launched){note(ncclSystemError);cancel_local(local);}
    else for(std::size_t i=0;i<local.count;++i)note(results[i]);
  }
  if(signal&&signal->requested())local.failed=true;
  // Retryable or ambiguous Abort failure must never drop ownership.
  // Close may already have consumed a bridge; INVALID_HANDLE is terminal.
  bool pending=false;
  for(auto& bridge:local.bridges)if(bridge){
    auto rc=rinfabricDistributedAbortV1(bridge);
    if(rc==CUDA_SUCCESS||rc==CUDA_ERROR_INVALID_HANDLE)bridge=0;
    else{
      pending=true;
      if(rc!=CUDA_ERROR_NOT_READY)note(convert(rc));
    }
  }
  if(pending)return ncclInProgress;
  if(signal)signal->retire();
  if(local.error!=ncclSuccess)return local.error;
  if(local.failed&&!abort)return ncclRemoteError;
  return ncclSuccess;
}
unsigned width(ncclDataType_t t){
  switch(t){
    case ncclInt8:case ncclUint8:case ncclFloat8e4m3:case ncclFloat8e5m2:return 1;
    case ncclFloat16:case ncclBfloat16:return 2;
    case ncclInt32:case ncclUint32:case ncclFloat32:return 4;
    case ncclInt64:case ncclUint64:case ncclFloat64:return 8;
    default:return 0;
  }
}
RinFabricDistributedTypeV2 wire_type(ncclDataType_t t){
  switch(t){
    case ncclInt8:return RINFABRIC_DIST_I8_V2;
    case ncclUint8:return RINFABRIC_DIST_U8_V2;
    case ncclInt32:return RINFABRIC_DIST_I32_V2;
    case ncclUint32:return RINFABRIC_DIST_U32_V2;
    case ncclInt64:return RINFABRIC_DIST_I64_V2;
    case ncclUint64:return RINFABRIC_DIST_U64_V2;
    case ncclFloat16:return RINFABRIC_DIST_F16_V2;
    case ncclFloat32:return RINFABRIC_DIST_F32_V2;
    case ncclFloat64:return RINFABRIC_DIST_F64_V2;
    case ncclBfloat16:return RINFABRIC_DIST_BF16_V2;
    case ncclFloat8e4m3:return RINFABRIC_DIST_E4M3_V2;
    case ncclFloat8e5m2:return RINFABRIC_DIST_E5M2_V2;
    default:return RINFABRIC_DIST_LEGACY_V2;
  }
}
ncclResult_t submit_locked(Comm& c,const Operation& op){
  if(c.closed||c.finalized||c.finalizing||c.abort.requested()||c.closing||(c.local&&c.local->retiring.load()))return ncclInvalidUsage;
  auto initial=poll_initialization(c);
  if(initial!=ncclSuccess)return initial==ncclInProgress?ncclInvalidUsage:initial;
  auto prior=reap(c,!c.nonblocking);if(prior!=ncclSuccess)return prior==ncclInProgress&&c.nonblocking?ncclInvalidUsage:prior;
  if(!c.bridge||c.abort.requested())return ncclInvalidUsage;
  // Explicit streams retain the existing fast admission path. For
  // nonblocking special streams use the context-wide group worker,
  // which admits before executing its conservative full fence.
  const auto token=reinterpret_cast<std::uintptr_t>(op.stream);
  CUresult rc;
  if(c.nonblocking&&token<=2){
    const RinFabricDistributedGroupOpV1 descriptor{op.op,op.type,op.reduction,
      op.send,op.recv,op.bytes,op.root,op.source,reinterpret_cast<CUstream>(op.stream)};
    rc=rinfabricDistributedGroupEnqueueV1(c.bridge,&descriptor,1,c.timeout,&c.job);
  }else if(token>2){
    rc=rinfabricDistributedEnqueueV4(c.bridge,op.op,op.type,op.reduction,op.send,op.recv,op.bytes,op.root,op.source,
      reinterpret_cast<CUstream>(op.stream),c.timeout,&c.job);
  }else{
    RinFabricDistributedProgressV1 progress{};
    rc=rinfabricDistributedSubmitV4(c.bridge,op.op,op.type,op.reduction,op.send,op.recv,op.bytes,op.root,op.source,c.timeout,&progress);
  }
  if(rc!=CUDA_SUCCESS)fail_comm(c,rc==CUDA_ERROR_NOT_READY?ncclTimeout:convert(rc),NcclStage::collective,rc);
  if(c.abort.requested())fail_comm(c,ncclRemoteError,NcclStage::abort);
  return c.error;
}
ncclResult_t dispatch(RinFabricCollectiveOpV1 op,const void* send,void* recv,size_t count,
    ncclDataType_t type,ncclRedOp_t red,int root,ncclComm_t handle,cudaStream_t stream){
  return protect([&]{
    if(group.depth&&(group.invalid||group.init_size))return reject(ncclInvalidUsage);
    auto c=find(handle);if(!c)return reject(ncclInvalidArgument);
    const auto w=width(type);
    const bool sending=op==RINFABRIC_SEND_V3,receiving=op==RINFABRIC_RECV_V3,peer=sending||receiving;
    // GroupEnd validates a complete supported P2P batch before any
    // submission; it must never replay a cyclic pair as serial sends.
    if(!w||!count||count>(std::numeric_limits<uint64_t>::max)()/w||root<0||root>=c->ranks||
       (peer?root==c->rank:(op!=RINFABRIC_BROADCAST_V1&&root))||
       (!sending&&!recv)||(!receiving&&(op!=RINFABRIC_BROADCAST_V1||c->rank==root)&&!send))
      return reject(ncclInvalidArgument);
    if(op>=RINFABRIC_ALLREDUCE_SUM_F32_V1&&
       static_cast<unsigned>(red)>static_cast<unsigned>(ncclAvg))
      return reject(ncclInvalidUsage);
    // Explicit mapping: no assumption about future vendor enum additions.
    RinFabricDistributedReductionV3 reduction=RINFABRIC_DIST_SUM_V3;
    switch(red){
      case ncclSum:break;
      case ncclProd:reduction=RINFABRIC_DIST_PROD_V3;break;
      case ncclMax:reduction=RINFABRIC_DIST_MAX_V3;break;
      case ncclMin:reduction=RINFABRIC_DIST_MIN_V3;break;
      case ncclAvg:reduction=RINFABRIC_DIST_AVG_V3;break;
      default:return reject(ncclInvalidUsage);
    }
    Operation value{handle,op,wire_type(type),reduction,static_cast<CUdeviceptr>(reinterpret_cast<std::uintptr_t>(send)),
      static_cast<CUdeviceptr>(reinterpret_cast<std::uintptr_t>(recv)),count*uint64_t(w),static_cast<size_t>(root),stream};
    if(group.depth){
      if(group.size==group.ops.size())return reject(ncclInvalidUsage);
      std::lock_guard lock(c->mutex);
      // The complete group shape and uniform mode are checked before
      // admission; special streams use a context-wide fence.
      if(c->closed||c->finalized||c->finalizing||c->abort.requested()||c->closing||c->error!=ncclSuccess||
         (c->local&&c->local->retiring.load()))
        return reject(ncclInvalidUsage);
      if(!group.partition.add(handle,group.size))return reject(ncclInvalidUsage);
      group.ops[group.size++]=value;return ncclSuccess;
    }
    std::lock_guard lock(c->mutex);return submit_locked(*c,value);
  });
}
}
extern "C" {
static ncclResult_t impl_ncclGetVersion(int* version){
  if(!version)return ncclInvalidArgument;
  *version=0;return ncclSuccess; // subset does not claim a vendor release
}
const char* ncclGetErrorString(ncclResult_t r){
  switch(r){
    case ncclSuccess:return "success";
    case ncclUnhandledCudaError:return "CUDA proxy operation failed";
    case ncclSystemError:return "system or resource failure";
    case ncclInternalError:return "internal error";
    case ncclInvalidArgument:return "invalid argument";
    case ncclInvalidUsage:return "unsupported or invalid usage";
    case ncclRemoteError:return "remote failure";
    case ncclInProgress:return "in progress";
    case ncclTimeout:return "deadline exceeded";
    default:return "unknown result";
  }
}
static ncclResult_t impl_ncclGetUniqueId(ncclUniqueId* out){
  if(!out)return ncclInvalidArgument;
  return protect([&]{
    if(!std::getenv("RINFABRIC_NCCL_ID_FILE"))return create_bootstrap(out);
    BootstrapSecret secret;
    if(!read_exact_file(std::getenv("RINFABRIC_NCCL_ID_FILE"),secret.id))return ncclInvalidUsage;
    std::memcpy(out->internal,secret.id.data(),secret.id.size());return ncclSuccess;
  });
}
static ncclResult_t init_rank(ncclComm_t* out,int ranks,ncclUniqueId id,int rank,bool nonblocking){
  if(!out)return reject(ncclInvalidArgument);
  *out=nullptr;
  if(group.depth&&(group.invalid||group.size||group.init_size==group.inits.size()))
    return reject(ncclInvalidUsage);
  if(ranks<1||ranks>static_cast<int>(rank_limit)||rank<0||rank>=ranks)return reject(ncclInvalidArgument);
  auto result=protect([&]{
    auto boot=std::make_shared<Bootstrap>();
    if(!boot->load(id,rank,ranks))return ncclInvalidUsage;
    CUcontext ctx=nullptr;CUdevice device=0;
    auto rc=cuCtxGetCurrent(&ctx);if(rc!=CUDA_SUCCESS)return convert(rc);
    if(!ctx)return ncclInvalidUsage;
    rc=cuCtxGetDevice(&device);if(rc!=CUDA_SUCCESS)return convert(rc);
    auto c=std::make_shared<Comm>();c->rank=rank;c->ranks=ranks;c->device=device;c->context=ctx;c->timeout=boot->timeout;
    c->nonblocking=nonblocking;
    if(group.depth){
      for(std::size_t i=0;i<group.init_size;++i){
        const auto& prev=group.inits[i];
        if(prev.output==out||prev.comm->context==ctx||prev.comm->nonblocking!=nonblocking)return ncclInvalidUsage;
        if(CRYPTO_memcmp(prev.bootstrap->id.data(),boot->id.data(),boot->id.size())==0&&
           (prev.comm->ranks!=ranks||prev.comm->rank==rank))return ncclInvalidUsage;
      }
      group.inits[group.init_size++]={out,std::move(c),std::move(boot)};
      return ncclSuccess;
    }
    auto& r=registry();ncclComm_t handle=nullptr;
    {
      std::lock_guard lock(r.mutex);
      if(r.comms.size()>=rank_limit||r.next==(std::numeric_limits<std::uintptr_t>::max)())return ncclSystemError;
      const auto token=r.next++;handle=reinterpret_cast<ncclComm_t>(token);
      r.comms.emplace(token,c);
    }
    // Reserve registry capacity before joining; failed init cannot leak
    // a live remote rank or publish a partially initialized handle.
    struct Rollback {ncclComm_t handle;Comm& c;bool committed=false;
      ~Rollback(){if(!committed){if(c.bridge)rinfabricDistributedAbortV1(c.bridge);erase(handle);}}} rollback{handle,*c};
    std::lock_guard lock(c->mutex);
    if(nonblocking){
      rc=rinfabricDistributedConnectEnqueueV1(ctx,rank,ranks,&boot->config,c->timeout,&c->init_job);
      if(rc!=CUDA_SUCCESS)return convert(rc);
      rollback.committed=true;*out=handle;return ncclInProgress;
    }
    rc=rinfabricDistributedConnectV1(ctx,rank,ranks,&boot->config,c->timeout,&c->bridge);
    if(rc!=CUDA_SUCCESS)return rc==CUDA_ERROR_NOT_READY?ncclTimeout:convert(rc);
    publish_bridge(*c);
    rollback.committed=true;*out=handle;return ncclSuccess;
  });
  return result==ncclSuccess||result==ncclInProgress?result:reject(result);
}
static ncclResult_t impl_ncclCommInitRank(ncclComm_t* out,int ranks,ncclUniqueId id,int rank){
  return init_rank(out,ranks,id,rank,false);
}
static ncclResult_t impl_ncclCommInitRankConfig(ncclComm_t* out,int ranks,ncclUniqueId id,int rank,ncclConfig_t* config){
  if(!out)return reject(ncclInvalidArgument);
  *out=nullptr;
  if(group.depth&&group.invalid)return ncclInvalidUsage;
  if(ranks<1||ranks>static_cast<int>(rank_limit)||rank<0||rank>=ranks)return reject(ncclInvalidArgument);
  bool nonblocking=false;
  const auto valid=validate_nccl_config(config,&nonblocking);
  if(valid!=ncclSuccess)return reject(valid);
  return init_rank(out,ranks,id,rank,nonblocking);
}
static ncclResult_t impl_ncclCommSplit(ncclComm_t h,int color,int key,ncclComm_t* out,ncclConfig_t* config){
  if(!out)return reject(ncclInvalidArgument);
  *out=nullptr;
  if(group.depth)return reject(ncclInvalidUsage);
  if(color<NCCL_SPLIT_NOCOLOR)return ncclInvalidArgument;
  bool nonblocking=false;auto valid=validate_nccl_config(config,&nonblocking);
  if(valid!=ncclSuccess)return valid;
  if(nonblocking||std::getenv("RINFABRIC_NCCL_ID_FILE"))return ncclInvalidUsage;
  return protect([&]{
    auto parent=find(h);if(!parent)return ncclInvalidArgument;
    std::lock_guard lock(parent->mutex);
    auto& p=*parent;
    if(p.closed||p.finalized||p.finalizing||p.closing||p.abort.requested()||p.nonblocking||p.local)return ncclInvalidUsage;
    auto rc=reap(p,true);if(rc!=ncclSuccess)return rc;
    if(!p.bridge)return ncclInvalidUsage;
    const auto end=std::chrono::steady_clock::now()+std::chrono::milliseconds(p.timeout);
    auto remaining=[&]()->unsigned{
      auto ms=std::chrono::duration_cast<std::chrono::milliseconds>(end-std::chrono::steady_clock::now()).count();
      return ms>0?static_cast<unsigned>(ms):0;
    };
    auto exchange=[&](const void* send,std::size_t bytes,void* recv)->ncclResult_t{
      auto timeout=remaining();if(!timeout){fail_comm(p,ncclTimeout,NcclStage::split);cancel_published_bridge(p.bridge);return p.error;}
      auto code=rinfabricDistributedSplitControlV1(p.bridge,send,bytes,recv,bytes*p.ranks,timeout);
      if(code!=CUDA_SUCCESS)fail_comm(p,code==CUDA_ERROR_NOT_READY?ncclTimeout:convert(code),NcclStage::split,code);
      return p.error;
    };
    auto put32=[](unsigned char* b,std::uint32_t value){
      for(unsigned i=0;i<4;++i)b[i]=static_cast<unsigned char>(value>>(8*i));
    };
    auto get32=[](const unsigned char* b){
      std::uint32_t value=0;for(unsigned i=0;i<4;++i)value|=std::uint32_t(b[i])<<(8*i);return value;
    };
    std::array<unsigned char,8> request{};
    std::array<unsigned char,8*rank_limit> requests{};
    put32(request.data(),static_cast<std::uint32_t>(color));put32(request.data()+4,static_cast<std::uint32_t>(key));
    rc=exchange(request.data(),request.size(),requests.data());if(rc!=ncclSuccess)return rc;
    std::array<int,rank_limit> members{};std::size_t count=0;
    if(color!=NCCL_SPLIT_NOCOLOR){
      for(int i=0;i<p.ranks;++i)if(std::bit_cast<std::int32_t>(get32(requests.data()+8*i))==color)members[count++]=i;
      std::sort(members.begin(),members.begin()+count,[&](int a,int b){
        auto x=std::bit_cast<std::int32_t>(get32(requests.data()+8*a+4));
        auto y=std::bit_cast<std::int32_t>(get32(requests.data()+8*b+4));
        return x==y?a<b:x<y;
      });
      if(!count)return ncclInternalError;
    }
    const auto child_rank=static_cast<int>(std::find(members.begin(),members.begin()+count,p.rank)-members.begin());
    ncclResult_t local=ncclSuccess;ncclComm_t handle=nullptr;
    std::shared_ptr<Comm> child;
    struct Rollback {ncclComm_t& handle;std::shared_ptr<Comm>& child;bool committed=false;
      ~Rollback(){if(!committed){if(child&&child->bridge)rinfabricDistributedAbortV1(child->bridge);if(handle)erase(handle);}}
    } rollback{handle,child};
    std::array<unsigned char,132> offer{};
    std::array<unsigned char,132*rank_limit> offers{};
    struct Clean {decltype(offer)& a;decltype(offers)& b;~Clean(){OPENSSL_cleanse(a.data(),a.size());OPENSSL_cleanse(b.data(),b.size());}} clean{offer,offers};
    local=protect([&]{
      if(color==NCCL_SPLIT_NOCOLOR)return ncclSuccess;
      child=std::make_shared<Comm>();child->rank=child_rank;child->ranks=static_cast<int>(count);
      child->device=p.device;child->context=p.context;child->timeout=p.timeout;
      auto& reg=registry();
      {
        std::lock_guard guard(reg.mutex);
        if(reg.comms.size()>=rank_limit||reg.next==(std::numeric_limits<std::uintptr_t>::max)())return ncclSystemError;
        auto token=reg.next++;reg.comms.emplace(token,child);handle=reinterpret_cast<ncclComm_t>(token);
      }
      if(child_rank==0){
        ncclUniqueId id{};auto status=create_bootstrap(&id);
        if(status==ncclSuccess)std::memcpy(offer.data()+4,id.internal,sizeof(id.internal));
        OPENSSL_cleanse(id.internal,sizeof(id.internal));return status;
      }
      return ncclSuccess;
    });
    put32(offer.data(),static_cast<std::uint32_t>(local));
    rc=exchange(offer.data(),offer.size(),offers.data());if(rc!=ncclSuccess)return rc;
    for(int i=0;i<p.ranks;++i){
      auto status=get32(offers.data()+132*i);
      if(status)return status<=ncclTimeout?static_cast<ncclResult_t>(status):ncclInternalError;
    }
    if(child){
      local=protect([&]{
        ncclUniqueId id{};std::memcpy(id.internal,offers.data()+132*members[0]+4,sizeof(id.internal));
        Bootstrap boot;const bool loaded=boot.load(id,child_rank,static_cast<int>(count));
        OPENSSL_cleanse(id.internal,sizeof(id.internal));
        if(!loaded)return ncclInvalidUsage;
        auto timeout=remaining();if(!timeout)return ncclTimeout;
        uint64_t job=0;
        auto status=rinfabricDistributedConnectEnqueueV1(p.context,child_rank,count,&boot.config,timeout,&job);
        if(status!=CUDA_SUCCESS)return convert(status);
        for(;;){
          if(p.abort.requested()||!remaining())rinfabricDistributedConnectCancelV1(job);
          CUresult completion=CUDA_ERROR_UNKNOWN;uint64_t bridge=0;
          status=rinfabricDistributedConnectPollV1(job,&completion,&bridge);
          if(status==CUDA_ERROR_NOT_READY){std::this_thread::sleep_for(std::chrono::milliseconds(1));continue;}
          if(status!=CUDA_SUCCESS){
            if(status==CUDA_ERROR_INVALID_HANDLE)return ncclInternalError;
            rinfabricDistributedConnectCancelV1(job);std::this_thread::sleep_for(std::chrono::milliseconds(1));continue;
          }
          child->bridge=bridge;
          if(p.abort.requested())return ncclRemoteError;
          if(completion!=CUDA_SUCCESS)return completion==CUDA_ERROR_NOT_READY?ncclTimeout:convert(completion);
          return bridge?ncclSuccess:ncclInternalError;
        }
      });
    }
    std::array<unsigned char,4> report{};std::array<unsigned char,4*rank_limit> reports{};
    put32(report.data(),static_cast<std::uint32_t>(local));
    rc=exchange(report.data(),report.size(),reports.data());if(rc!=ncclSuccess)return rc;
    for(int i=0;i<p.ranks;++i){
      auto status=get32(reports.data()+4*i);
      if(status)return status<=ncclTimeout?static_cast<ncclResult_t>(status):ncclInternalError;
    }
    if(p.abort.requested())return ncclRemoteError;
    if(child){publish_bridge(*child);rollback.committed=true;*out=handle;}
    return ncclSuccess;
  });
}
static ncclResult_t impl_ncclCommRegister(ncclComm_t h,void* buffer,size_t bytes,void** out){
  if(!out)return reject(ncclInvalidArgument);
  *out=nullptr;
  if(group.depth)return reject(ncclInvalidUsage);
  if(!buffer||!bytes)return ncclInvalidArgument;
  return protect([&]{
    auto c=find(h);if(!c)return ncclInvalidArgument;
    std::unique_lock lock(c->mutex,std::try_to_lock);
    if(!lock.owns_lock())return ncclInProgress;
    if(c->closed||c->finalized||c->finalizing||c->closing||c->abort.requested()||
       (c->local&&c->local->retiring.load()))return ncclInvalidUsage;
    auto rc=reap(*c,false);if(rc!=ncclSuccess)return rc;
    if(!c->bridge)return ncclInvalidUsage;
    std::uintptr_t token=0;
    auto status=rinfabricDistributedRegisterV1(c->bridge,static_cast<CUdeviceptr>(reinterpret_cast<std::uintptr_t>(buffer)),bytes,&token);
    if(status!=CUDA_SUCCESS)return convert(status);
    if(!token)return ncclInternalError;
    *out=reinterpret_cast<void*>(token);return ncclSuccess;
  });
}
static ncclResult_t impl_ncclCommDeregister(ncclComm_t h,void* handle){
  if(group.depth)return reject(ncclInvalidUsage);
  if(!handle)return ncclInvalidArgument;
  return protect([&]{
    auto c=find(h);if(!c)return ncclInvalidArgument;
    std::unique_lock lock(c->mutex,std::try_to_lock);
    if(!lock.owns_lock())return ncclInProgress;
    if(c->closed||c->closing||c->local_handed_off)return ncclInvalidUsage;
    auto rc=reap(*c,false);
    if(rc==ncclInProgress||c->init_job||c->async_init||c->async_data||c->job)return ncclInProgress;
    if(!c->bridge)return ncclInvalidUsage;
    // Terminal collective errors do not prevent releasing registrations.
    return convert(rinfabricDistributedDeregisterV1(c->bridge,reinterpret_cast<std::uintptr_t>(handle)));
  });
}
static ncclResult_t impl_ncclCommCount(ncclComm_t h,int* out){
  if(!out)return ncclInvalidArgument;
  return protect([&]{auto c=find(h);if(!c)return ncclInvalidArgument;std::lock_guard l(c->mutex);
    if(c->closed)return ncclInvalidArgument;
    if(c->abort.requested())return ncclInvalidUsage;
    auto rc=poll_initialization(*c);if(rc!=ncclSuccess)return rc;
    *out=c->ranks;return ncclSuccess;});
}
static ncclResult_t impl_ncclCommUserRank(ncclComm_t h,int* out){
  if(!out)return ncclInvalidArgument;
  return protect([&]{auto c=find(h);if(!c)return ncclInvalidArgument;std::lock_guard l(c->mutex);
    if(c->closed)return ncclInvalidArgument;
    if(c->abort.requested())return ncclInvalidUsage;
    auto rc=poll_initialization(*c);if(rc!=ncclSuccess)return rc;
    *out=c->rank;return ncclSuccess;});
}
static ncclResult_t impl_ncclCommCuDevice(ncclComm_t h,int* out){
  if(!out)return ncclInvalidArgument;
  return protect([&]{auto c=find(h);if(!c)return ncclInvalidArgument;std::lock_guard l(c->mutex);
    if(c->closed)return ncclInvalidArgument;
    if(c->abort.requested())return ncclInvalidUsage;
    auto rc=poll_initialization(*c);if(rc!=ncclSuccess)return rc;
    *out=c->device;return ncclSuccess;});
}
static ncclResult_t impl_ncclCommGetAsyncError(ncclComm_t h,ncclResult_t* out){
  if(!out)return ncclInvalidArgument;
  return protect([&]{auto c=find(h);if(!c)return ncclInvalidArgument;
    std::unique_lock l(c->mutex,std::try_to_lock);
    if(!l.owns_lock()){*out=ncclInProgress;return ncclSuccess;}
    if(c->closed)return ncclInvalidArgument;
    if(c->abort.requested()){
      auto requested=request_abort(*c);
      if(requested!=ncclSuccess){*out=requested;return ncclSuccess;}
    }
    if(c->local&&c->local_handed_off){
      // A handed-off handle remains published only for final retirement
      // retries. Do not claim completion or consume ownership via polling.
      *out=ncclInProgress;return ncclSuccess;
    }
    auto result=reap(*c,false);
    if(c->abort.requested()&&(c->init_job||c->async_init||c->async_data||c->job||c->close_job)){
      *out=ncclInProgress;return ncclSuccess;
    }
    if(c->abort.requested()&&!c->init_job&&!c->async_init&&!c->async_data&&!c->job&&!c->close_job){
      if(c->bridge){
        auto rc=rinfabricDistributedAbortV1(c->bridge);
        if(rc==CUDA_ERROR_NOT_READY){*out=ncclInProgress;return ncclSuccess;}
        if(rc!=CUDA_SUCCESS&&rc!=CUDA_ERROR_INVALID_HANDLE){*out=convert(rc);return ncclSuccess;}
        c->bridge=0;publish_bridge(*c);
      }
      fail_comm(*c,ncclInvalidUsage,NcclStage::abort);
      result=c->error;
    }
    if(c->finalizing&&result==ncclSuccess&&!c->abort.requested()){c->finalizing=false;c->finalized=true;}
    *out=result;return ncclSuccess;});
}
static ncclResult_t impl_ncclCommFinalize(ncclComm_t h){
  if(group.depth)return reject(ncclInvalidUsage);
  return protect([&]{auto c=find(h);if(!c)return ncclInvalidArgument;std::lock_guard l(c->mutex);
    if(c->closed)return ncclInvalidArgument;
    if(c->abort.requested()||c->closing)return ncclInvalidUsage;
    auto initial=poll_initialization(*c);if(initial!=ncclSuccess)return initial;
    if(c->nonblocking)c->finalizing=true;
    auto result=reap(*c,!c->nonblocking);
    if(result==ncclSuccess){c->finalizing=false;c->finalized=true;}
    return result;});
}
static ncclResult_t impl_ncclCommDestroy(ncclComm_t h){
  if(group.depth)return reject(ncclInvalidUsage);
  return protect([&]{auto c=find(h);if(!c)return ncclInvalidArgument;std::lock_guard l(c->mutex);
    if(c->closed)return ncclInvalidArgument;
    if(c->abort.requested())return ncclInvalidUsage;
    if(c->closing){
      auto result=poll_close(*c);
      if(c->close_job)return ncclInProgress;
      c->closed=true;erase(h);return result;
    }
    auto result=reap(*c,!c->nonblocking);
    if(c->init_job||c->async_init||c->async_data||c->job)return result;
    if(c->nonblocking&&result==ncclSuccess&&!c->finalized){
      if(!c->finalizing)return ncclInvalidUsage;
      c->finalizing=false;c->finalized=true;
    }
    if(c->local){
      c->finalized=true;
      auto rc=retire_local(*c,result!=ncclSuccess);
      if(c->primary_owned||rc==ncclInProgress||!c->local_handed_off)return rc;
      c->closed=true;erase(h);
      return result==ncclSuccess?rc:result;
    }
    if(c->nonblocking&&result==ncclSuccess&&c->bridge){
      auto rc=rinfabricDistributedCloseEnqueueV1(c->bridge,c->timeout,&c->close_job);
      if(rc==CUDA_ERROR_NOT_READY)return ncclInProgress;
      if(rc==CUDA_ERROR_INVALID_HANDLE){c->bridge=0;publish_bridge(*c);c->closed=true;erase(h);return convert(rc);}
      if(rc!=CUDA_SUCCESS)return convert(rc);
      c->close_bridge=c->bridge;c->bridge=0;c->closing=true;return ncclInProgress;
    }
    auto rc=!c->bridge?CUDA_SUCCESS:result==ncclSuccess?rinfabricDistributedCloseV1(c->bridge,c->timeout):rinfabricDistributedAbortV1(c->bridge);
    if(rc==CUDA_ERROR_NOT_READY)return ncclInProgress;
    c->closed=true;erase(h);return result==ncclSuccess?convert(rc):result;});
}
static ncclResult_t impl_ncclCommAbort(ncclComm_t h){
  if(group.depth)return reject(ncclInvalidUsage);
  return protect([&]{auto c=find(h);if(!c)return ncclInvalidArgument;
    // Deliver cancellation before trying the execution mutex. Blocking
    // submit/GroupEnd/Close may own it while waiting on the network.
    c->abort.request(cancel_published_bridge);
    if(c->local)cancel_local(*c->local);
    std::unique_lock l(c->mutex,std::try_to_lock);
    if(!l.owns_lock())return ncclInProgress;
    if(c->closed)return ncclInvalidArgument;
    auto requested=request_abort(*c);if(requested!=ncclSuccess)return requested;
    reap(*c,false);if(c->init_job||c->async_init||c->async_data||c->job||c->close_job)return ncclInProgress;
    if(c->local){
      auto rc=retire_local(*c,true);
      if(c->primary_owned||rc==ncclInProgress||!c->local_handed_off)return rc;
      c->closed=true;erase(h);return rc;
    }
    auto rc=c->bridge?rinfabricDistributedAbortV1(c->bridge):CUDA_SUCCESS;
    if(rc==CUDA_ERROR_NOT_READY)return ncclInProgress;
    if(rc!=CUDA_SUCCESS&&rc!=CUDA_ERROR_INVALID_HANDLE)return convert(rc);
    c->bridge=0;publish_bridge(*c);c->closed=true;erase(h);return ncclSuccess;});
}
static ncclResult_t impl_ncclBroadcast(const void* s,void* r,size_t n,ncclDataType_t t,int root,ncclComm_t c,cudaStream_t st){
  return dispatch(RINFABRIC_BROADCAST_V1,s,r,n,t,ncclSum,root,c,st);
}
static ncclResult_t impl_ncclBcast(void* b,size_t n,ncclDataType_t t,int root,ncclComm_t c,cudaStream_t st){
  return ncclBroadcast(b,b,n,t,root,c,st);
}
static ncclResult_t impl_ncclAllGather(const void* s,void* r,size_t n,ncclDataType_t t,ncclComm_t c,cudaStream_t st){
  return dispatch(RINFABRIC_ALLGATHER_V1,s,r,n,t,ncclSum,0,c,st);
}
static ncclResult_t impl_ncclAllReduce(const void* s,void* r,size_t n,ncclDataType_t t,ncclRedOp_t op,ncclComm_t c,cudaStream_t st){
  return dispatch(RINFABRIC_ALLREDUCE_SUM_F32_V1,s,r,n,t,op,0,c,st);
}
static ncclResult_t impl_ncclReduceScatter(const void* s,void* r,size_t n,ncclDataType_t t,ncclRedOp_t op,ncclComm_t c,cudaStream_t st){
  return dispatch(RINFABRIC_REDUCE_SCATTER_SUM_F32_V1,s,r,n,t,op,0,c,st);
}
static ncclResult_t impl_ncclSend(const void* s,size_t n,ncclDataType_t t,int peer,ncclComm_t c,cudaStream_t st){
  return dispatch(RINFABRIC_SEND_V3,s,nullptr,n,t,ncclSum,peer,c,st);
}
static ncclResult_t impl_ncclRecv(void* r,size_t n,ncclDataType_t t,int peer,ncclComm_t c,cudaStream_t st){
  return dispatch(RINFABRIC_RECV_V3,nullptr,r,n,t,ncclSum,peer,c,st);
}
static ncclResult_t impl_ncclGroupStart(){
  if(group.invalid||group.depth==depth_limit)return reject(ncclInvalidUsage);
  ++group.depth;return ncclSuccess;
}
// All local handles are reserved before releasing the worker start gate.
// A failed group publishes no handles; established idle bridges are
// aborted, never replayed. Remote peers may already have joined.
static ncclResult_t execute_init_group(Group& batch){
  const auto count=batch.init_size;
  std::array<ncclComm_t,group_comm_limit> handles{};
  std::array<std::unique_lock<std::mutex>,group_comm_limit> locks{};
  for(std::size_t i=0;i<count;++i)locks[i]=std::unique_lock(batch.inits[i].comm->mutex);
  struct Rollback {
    Group& batch;
    std::array<ncclComm_t,group_comm_limit>& handles;
    bool committed=false;
    ~Rollback(){
      if(committed)return;
      for(std::size_t i=0;i<batch.init_size;++i){
        auto& c=*batch.inits[i].comm;
        if(c.bridge)rinfabricDistributedAbortV1(c.bridge);
        if(handles[i])erase(handles[i]);
      }
    }
  } rollback{batch,handles};
  {
    auto& r=registry();std::lock_guard lock(r.mutex);
    if(count>rank_limit-r.comms.size()||
       count>(std::numeric_limits<std::uintptr_t>::max)()-r.next)return ncclSystemError;
    for(std::size_t i=0;i<count;++i){
      const auto token=r.next++;
      r.comms.emplace(token,batch.inits[i].comm);
      handles[i]=reinterpret_cast<ncclComm_t>(token);
    }
  }
  if(batch.inits[0].comm->nonblocking){
    auto owner=std::make_shared<AsyncInitGroup>();
    // The proxy owns copied credentials and independent connect jobs.
    // All launches are nonblocking; partial launch is kept reachable
    // through every published handle until cancellation/reap completes.
    for(std::size_t i=0;i<count;++i){
      auto& item=batch.inits[i];auto& c=*item.comm;
      auto rc=rinfabricDistributedConnectEnqueueV1(c.context,c.rank,c.ranks,
        &item.bootstrap->config,c.timeout,&owner->jobs[i]);
      if(rc!=CUDA_SUCCESS||!owner->jobs[i]){
        owner->status=rc==CUDA_SUCCESS?ncclInternalError:rc==CUDA_ERROR_NOT_READY?ncclTimeout:convert(rc);
        break;
      }
    }
    if(owner->status!=ncclSuccess){
      if(std::none_of(owner->jobs.begin(),owner->jobs.end(),[](auto id){return id!=0;}))return owner->status;
      cancel_init_group(*owner);
    }
    for(std::size_t i=0;i<count;++i){
      auto& c=*batch.inits[i].comm;c.async_init=owner;c.async_index=i;
      *batch.inits[i].output=handles[i];
    }
    rollback.committed=true;
    return ncclInProgress;
  }
  std::array<ncclResult_t,group_comm_limit> results{};
  if(!run_group_workers(count,[&](std::size_t i)noexcept{
    return protect([&]{
      auto& item=batch.inits[i];auto& c=*item.comm;
      const auto rc=rinfabricDistributedConnectV1(c.context,c.rank,c.ranks,
        &item.bootstrap->config,c.timeout,&c.bridge);
      if(rc!=CUDA_SUCCESS)return rc==CUDA_ERROR_NOT_READY?ncclTimeout:convert(rc);
      publish_bridge(c);
      return c.bridge?ncclSuccess:ncclInternalError;
    });
  },results))return ncclSystemError;
  for(std::size_t i=0;i<count;++i)if(results[i]!=ncclSuccess)return results[i];
  if(auto local=batch.inits[0].comm->local){
    std::array<uint64_t,group_comm_limit> targets{};
    for(std::size_t i=0;i<count;++i)targets[i]=batch.inits[i].comm->bridge;
    local->shutdown.store(std::make_shared<AbortBatch<group_comm_limit>>(targets));
  }
  for(std::size_t i=0;i<count;++i)*batch.inits[i].output=handles[i];
  rollback.committed=true;
  return ncclSuccess;
}
static ncclResult_t impl_ncclCommInitAll(ncclComm_t* out,int count,const int* devices){
  if(!out||count<1||count>static_cast<int>(group_comm_limit))return reject(ncclInvalidArgument);
  // Copy the ordinal list before initializing the output array.
  std::array<int,group_comm_limit> ordinals{};
  for(int i=0;i<count;++i)ordinals[i]=devices?devices[i]:i;
  for(int i=0;i<count;++i)out[i]=nullptr;
  if(group.depth)return reject(ncclInvalidUsage);
  // Manual mode provisions one ticket per process and cannot derive
  // independent rank credentials. Use the authenticated automatic ID.
  if(std::getenv("RINFABRIC_NCCL_ID_FILE"))return ncclInvalidUsage;
  return protect([&]{
    for(int i=0;i<count;++i){
      if(ordinals[i]<0)return ncclInvalidArgument;
      for(int j=0;j<i;++j)if(ordinals[j]==ordinals[i])return ncclInvalidArgument;
    }
    auto rc=cuInit(0);if(rc!=CUDA_SUCCESS)return convert(rc);
    std::array<CUdevice,group_comm_limit> devs{};
    for(int i=0;i<count;++i){
      rc=cuDeviceGet(&devs[i],ordinals[i]);if(rc!=CUDA_SUCCESS)return convert(rc);
    }
    auto local=std::make_shared<LocalInitAll>();local->count=count;
    Group batch{};
    // This RAII owner covers allocation/preparation/connect failures.
    // execute_init_group already rolls back connected bridges.
    struct Retains {
      Group& batch;bool committed=false;
      ~Retains(){if(!committed)for(std::size_t i=0;i<batch.init_size;++i)
        release_primary(*batch.inits[i].comm);}
    } retains{batch};
    // Retain the primary contexts used by the application; do not
    // replace or push the caller's current context on its stack.
    for(int i=0;i<count;++i){
      auto c=std::make_shared<Comm>();c->rank=i;c->ranks=count;c->device=devs[i];c->local=local;
      rc=cuDevicePrimaryCtxRetain(&c->context,devs[i]);if(rc!=CUDA_SUCCESS)return convert(rc);
      c->primary_owned=true;
      batch.inits[batch.init_size++]={out+i,std::move(c),{}};
    }
    ncclUniqueId id{};
    struct CleanId {ncclUniqueId& id;~CleanId(){OPENSSL_cleanse(id.internal,sizeof(id.internal));}} clean{id};
    auto result=create_bootstrap(&id);if(result!=ncclSuccess)return result;
    for(int i=0;i<count;++i){
      auto boot=std::make_shared<Bootstrap>();
      if(!boot->load(id,i,count))return ncclInvalidUsage;
      batch.inits[i].comm->timeout=boot->timeout;
      batch.inits[i].bootstrap=std::move(boot);
    }
    result=execute_init_group(batch);
    if(result==ncclSuccess)retains.committed=true;
    return result;
  });
}
static ncclResult_t impl_ncclGroupEnd(){
  if(!group.depth)return ncclInvalidUsage;
  if(--group.depth)return group.invalid?ncclInvalidUsage:ncclSuccess;
  auto batch=group;group={};
  if(batch.invalid)return ncclInvalidUsage;
  if(batch.init_size)return protect([&]{return execute_init_group(batch);});
  if(!batch.size)return ncclSuccess;
  return protect([&]{
    const auto count=batch.partition.count;
    if(!count||count>group_comm_limit)return ncclInternalError;
    auto is_peer=[](RinFabricCollectiveOpV1 op){return op==RINFABRIC_SEND_V3||op==RINFABRIC_RECV_V3;};
    struct Prepared {
      std::shared_ptr<Comm> comm;
      GroupPhasePlan<group_limit> phases{};
      std::array<RinFabricDistributedPeerMessageV1,group_limit> messages{};
      std::array<CUstream,group_limit> streams{};
    };
    std::array<Prepared,group_comm_limit> prepared{};
    std::array<CUcontext,group_comm_limit> contexts{};
    std::array<std::size_t,group_comm_limit> order{};
    // Validate partition shape and acquire all live communicator
    // references before taking locks or issuing network work.
    for(std::size_t i=0;i<count;++i){
      const auto& part=batch.partition.parts[i];
      auto& out=prepared[i];
      out.comm=find(part.key);if(!out.comm)return ncclInvalidArgument;
      contexts[i]=out.comm->context;order[i]=i;
      out.phases=plan_group_phases<group_limit>(part.count,[&](std::size_t j){
        return is_peer(batch.ops[part.indices[j]].op);
      });
      if(!out.phases.valid)return ncclInvalidUsage;
      for(std::size_t j=0;j<part.count;++j){
        const auto& op=batch.ops[part.indices[j]];
        if(is_peer(op.op))out.messages[j]={op.op,op.type,op.op==RINFABRIC_SEND_V3?op.send:op.recv,op.bytes,op.root};
        out.streams[j]=reinterpret_cast<CUstream>(op.stream);
      }
    }
    // Each proxy worker owns its context mutex for the entire remote
    // round. Sharing a context across communicator workers could
    // deadlock against a peer that entered the other communicator.
    if(!distinct_group_contexts<CUcontext>(std::span(contexts).first(count)))return ncclInvalidUsage;
    std::sort(order.begin(),order.begin()+count,[&](auto x,auto y){
      return std::less<std::mutex*>{}(&prepared[x].comm->mutex,&prepared[y].comm->mutex);
    });
    std::array<std::unique_lock<std::mutex>,group_comm_limit> locks{};
    for(std::size_t i=0;i<count;++i)locks[i]=std::unique_lock(prepared[order[i]].comm->mutex);
    const bool nonblocking=prepared[0].comm->nonblocking;
    for(std::size_t i=0;i<count;++i){
      auto& c=*prepared[i].comm;
      if(c.closed||c.finalized||c.finalizing||c.abort.requested()||c.closing||c.nonblocking!=nonblocking||
         (c.local&&c.local->retiring.load()))return ncclInvalidUsage;
      if(c.error!=ncclSuccess)return c.error;
    }
    std::array<uint64_t,group_comm_limit> targets{};
    for(std::size_t i=0;i<count;++i)targets[i]=prepared[i].comm->bridge;
    auto abort_batch=std::make_shared<AbortBatch<group_comm_limit>>(targets);
    struct BatchScope {
      decltype(prepared)& ranks;std::size_t count;std::shared_ptr<AbortBatch<group_comm_limit>> batch;
      ~BatchScope(){batch->retire();for(std::size_t i=0;i<count;++i)ranks[i].comm->abort.detach();}
    } scope{prepared,count,abort_batch};
    for(std::size_t i=0;i<count;++i)prepared[i].comm->abort.attach(abort_batch,cancel_published_bridge);
    if(abort_batch->requested())return ncclRemoteError;
    // No new operation before all prior jobs have terminal success.
    // Each existing job already has its own absolute proxy deadline.
    for(std::size_t i=0;i<count;++i){
      auto& c=*prepared[i].comm;
      auto prior=reap(c,!nonblocking);
      if(prior!=ncclSuccess)return nonblocking&&prior==ncclInProgress?ncclInvalidUsage:prior;
      if(!c.bridge)return ncclInvalidUsage;
    }
    if(abort_batch->requested())return ncclRemoteError;
    if(nonblocking){
      auto owner=std::make_shared<AsyncDataGroup>();
      for(std::size_t i=0;i<count;++i)owner->bridges[i]=prepared[i].comm->bridge;
      std::array<ncclResult_t,group_comm_limit> statuses{};
      // Wait for local admission (stream validation and dependency
      // setup), never for successful device/network completion. No
      // deferred submission can race later caller CUDA operations.
      if(!run_group_workers(count,[&](std::size_t i)noexcept{
        return protect([&]{
          const auto& part=batch.partition.parts[i];auto& item=prepared[i];auto& c=*item.comm;
          const auto& op=batch.ops[part.indices[0]];
          CUresult rc;
          const bool special=std::any_of(item.streams.begin(),item.streams.begin()+part.count,
            [](CUstream stream){return reinterpret_cast<std::uintptr_t>(stream)<=2;});
          if(item.phases.count>1||special){
            std::array<RinFabricDistributedGroupOpV1,group_limit> descriptors{};
            for(std::size_t j=0;j<part.count;++j){
              const auto& x=batch.ops[part.indices[j]];
              descriptors[j]={x.op,x.type,x.reduction,x.send,x.recv,x.bytes,x.root,x.source,item.streams[j]};
            }
            rc=rinfabricDistributedGroupEnqueueV1(c.bridge,descriptors.data(),part.count,c.timeout,&owner->jobs[i]);
          }else if(item.phases.phases[0].peer)
            rc=rinfabricDistributedPeerBatchEnqueueV2(c.bridge,item.messages.data(),part.count,
              item.streams.data(),c.timeout,&owner->jobs[i]);
          else
            rc=rinfabricDistributedEnqueueV4(c.bridge,op.op,op.type,op.reduction,op.send,op.recv,
              op.bytes,op.root,op.source,item.streams[0],c.timeout,&owner->jobs[i]);
          if(rc!=CUDA_SUCCESS)return rc==CUDA_ERROR_NOT_READY?ncclTimeout:convert(rc);
          return owner->jobs[i]?ncclSuccess:ncclInternalError;
        });
      },statuses))return ncclSystemError;
      for(std::size_t i=0;i<count;++i)
        if(statuses[i]!=ncclSuccess&&owner->error==ncclSuccess)owner->error=statuses[i];
      if(abort_batch->requested()&&owner->error==ncclSuccess)owner->error=ncclRemoteError;
      const bool pending=std::any_of(owner->jobs.begin(),owner->jobs.end(),[](auto id){return id!=0;});
      if(!pending){
        for(std::size_t i=0;i<count;++i)fail_comm(*prepared[i].comm,owner->error,NcclStage::group_collective);
        return owner->error;
      }
      // Partial admission is not replayable. Even failed local ranks
      // observe the same pending batch until every admitted job retires.
      if(owner->error!=ncclSuccess)cancel_data_group(*owner);
      for(std::size_t i=0;i<count;++i)prepared[i].comm->async_data=owner;
      return ncclInProgress;
    }
    auto execute=[&](std::size_t i)->ncclResult_t{
      const auto& part=batch.partition.parts[i];
      auto& item=prepared[i];auto& c=*item.comm;
      return run_group_phases(item.phases,ncclSuccess,[&](const auto& phase)->ncclResult_t{
        // A prior phase may have returned only host admission. Its
        // terminal success (including device fences) is mandatory
        // before using its output or submitting the next descriptor.
        if(abort_batch->requested())return ncclRemoteError;
        auto prior=reap(c,true);if(prior!=ncclSuccess)return prior;
        if(abort_batch->requested())return ncclRemoteError;
        if(!phase.peer)return submit_locked(c,batch.ops[part.indices[phase.begin]]);
        const auto streams=std::span(item.streams).subspan(phase.begin,phase.count);
        const auto messages=std::span(item.messages).subspan(phase.begin,phase.count);
        const bool explicit_stream=std::any_of(streams.begin(),streams.end(),
          [](CUstream stream){return reinterpret_cast<std::uintptr_t>(stream)>2;});
        CUresult rc;
        if(explicit_stream){
          rc=rinfabricDistributedPeerBatchEnqueueV2(c.bridge,messages.data(),phase.count,
            streams.data(),c.timeout,&c.job);
        }else{
          RinFabricDistributedProgressV1 progress{};
          rc=rinfabricDistributedPeerBatchV2(c.bridge,messages.data(),phase.count,streams.data(),c.timeout,&progress);
        }
        if(rc!=CUDA_SUCCESS)fail_comm(c,rc==CUDA_ERROR_NOT_READY?ncclTimeout:convert(rc),NcclStage::group_collective,rc);
        return c.error;
      });
    };
    auto poison=[&](Comm& c,ncclResult_t error){
      fail_comm(c,error==ncclInProgress?ncclTimeout:error,NcclStage::group_collective);
      if(!c.job&&c.bridge&&rinfabricDistributedAbortV1(c.bridge)==CUDA_SUCCESS){c.bridge=0;publish_bridge(c);}
    };
    if(count==1){
      // As before, the final explicit-stream phase can return after
      // admission. Earlier phases must have terminal success.
      auto rc=execute(0);
      if(abort_batch->requested()&&rc==ncclSuccess)rc=ncclRemoteError;
      if(rc!=ncclSuccess&&prepared[0].phases.mixed){
        poison(*prepared[0].comm,rc);
        return prepared[0].comm->error;
      }
      return rc;
    }
    // All workers are constructed before opening the start gate. Each
    // worker uses an independent context and runs its own ordered
    // communicator sub-batch. Outer GroupEnd joins terminal results.
    // The calling thread owns the NCCL mutexes until every worker exits.
    std::array<ncclResult_t,group_comm_limit> results{};
    if(!run_group_workers(count,[&](std::size_t i)noexcept{
      return protect([&]{
        auto rc=execute(i);
        if(rc==ncclSuccess)rc=reap(*prepared[i].comm,true);
        if(rc!=ncclSuccess)abort_batch->request(cancel_published_bridge);
        return rc;
      });
    },results))return ncclSystemError;
    ncclResult_t first=ncclSuccess;
    for(std::size_t i=0;i<count;++i)
      if(results[i]!=ncclSuccess&&first==ncclSuccess)first=results[i]==ncclInProgress?ncclTimeout:results[i];
    if(abort_batch->requested()&&first==ncclSuccess)first=ncclRemoteError;
    if(first!=ncclSuccess){
      // No transactional rollback: some peers may already have written.
      // Poison all involved local communicators and retire idle bridges.
      // A pending job retains its registry ownership until explicitly
      // reaped; its later success must not clear this group error.
      for(std::size_t i=0;i<count;++i){
        auto& c=*prepared[i].comm;
        poison(c,first);
      }
    }
    return first;
  });
}
// Public ABI wrappers retain failures without clearing them on success.
ncclResult_t ncclGetVersion(int* version){auto result=impl_ncclGetVersion(version);remember_api("ncclGetVersion",result);return result;}
ncclResult_t ncclGetUniqueId(ncclUniqueId* out){auto result=impl_ncclGetUniqueId(out);remember_api("ncclGetUniqueId",result);return result;}
ncclResult_t ncclCommInitRank(ncclComm_t* out,int ranks,ncclUniqueId id,int rank){auto result=impl_ncclCommInitRank(out,ranks,id,rank);remember_api("ncclCommInitRank",result);return result;}
ncclResult_t ncclCommInitRankConfig(ncclComm_t* out,int ranks,ncclUniqueId id,int rank,ncclConfig_t* config){auto result=impl_ncclCommInitRankConfig(out,ranks,id,rank,config);remember_api("ncclCommInitRankConfig",result);return result;}
ncclResult_t ncclCommSplit(ncclComm_t h,int color,int key,ncclComm_t* out,ncclConfig_t* config){auto result=impl_ncclCommSplit(h,color,key,out,config);remember_api("ncclCommSplit",result);return result;}
ncclResult_t ncclCommRegister(ncclComm_t h,void* buffer,size_t bytes,void** out){auto result=impl_ncclCommRegister(h,buffer,bytes,out);remember_api("ncclCommRegister",result);return result;}
ncclResult_t ncclCommDeregister(ncclComm_t h,void* handle){auto result=impl_ncclCommDeregister(h,handle);remember_api("ncclCommDeregister",result);return result;}
ncclResult_t ncclCommCount(ncclComm_t h,int* out){auto result=impl_ncclCommCount(h,out);remember_api("ncclCommCount",result);return result;}
ncclResult_t ncclCommUserRank(ncclComm_t h,int* out){auto result=impl_ncclCommUserRank(h,out);remember_api("ncclCommUserRank",result);return result;}
ncclResult_t ncclCommCuDevice(ncclComm_t h,int* out){auto result=impl_ncclCommCuDevice(h,out);remember_api("ncclCommCuDevice",result);return result;}
ncclResult_t ncclCommGetAsyncError(ncclComm_t h,ncclResult_t* out){auto result=impl_ncclCommGetAsyncError(h,out);remember_api("ncclCommGetAsyncError",result);if(result==ncclSuccess&&out)remember_api("ncclCommGetAsyncError",*out);return result;}
ncclResult_t ncclCommFinalize(ncclComm_t h){auto result=impl_ncclCommFinalize(h);remember_api("ncclCommFinalize",result);return result;}
ncclResult_t ncclCommDestroy(ncclComm_t h){auto result=impl_ncclCommDestroy(h);remember_api("ncclCommDestroy",result);return result;}
ncclResult_t ncclCommAbort(ncclComm_t h){auto result=impl_ncclCommAbort(h);remember_api("ncclCommAbort",result);return result;}
ncclResult_t ncclBroadcast(const void* s,void* r,size_t n,ncclDataType_t t,int root,ncclComm_t c,cudaStream_t st){auto result=impl_ncclBroadcast(s,r,n,t,root,c,st);remember_api("ncclBroadcast",result);return result;}
ncclResult_t ncclBcast(void* b,size_t n,ncclDataType_t t,int root,ncclComm_t c,cudaStream_t st){auto result=impl_ncclBcast(b,n,t,root,c,st);remember_api("ncclBcast",result);return result;}
ncclResult_t ncclAllGather(const void* s,void* r,size_t n,ncclDataType_t t,ncclComm_t c,cudaStream_t st){auto result=impl_ncclAllGather(s,r,n,t,c,st);remember_api("ncclAllGather",result);return result;}
ncclResult_t ncclAllReduce(const void* s,void* r,size_t n,ncclDataType_t t,ncclRedOp_t op,ncclComm_t c,cudaStream_t st){auto result=impl_ncclAllReduce(s,r,n,t,op,c,st);remember_api("ncclAllReduce",result);return result;}
ncclResult_t ncclReduceScatter(const void* s,void* r,size_t n,ncclDataType_t t,ncclRedOp_t op,ncclComm_t c,cudaStream_t st){auto result=impl_ncclReduceScatter(s,r,n,t,op,c,st);remember_api("ncclReduceScatter",result);return result;}
ncclResult_t ncclSend(const void* s,size_t n,ncclDataType_t t,int peer,ncclComm_t c,cudaStream_t st){auto result=impl_ncclSend(s,n,t,peer,c,st);remember_api("ncclSend",result);return result;}
ncclResult_t ncclRecv(void* r,size_t n,ncclDataType_t t,int peer,ncclComm_t c,cudaStream_t st){auto result=impl_ncclRecv(r,n,t,peer,c,st);remember_api("ncclRecv",result);return result;}
ncclResult_t ncclGroupStart(){auto result=impl_ncclGroupStart();remember_api("ncclGroupStart",result);return result;}
ncclResult_t ncclCommInitAll(ncclComm_t* out,int count,const int* devices){auto result=impl_ncclCommInitAll(out,count,devices);remember_api("ncclCommInitAll",result);return result;}
ncclResult_t ncclGroupEnd(){auto result=impl_ncclGroupEnd();remember_api("ncclGroupEnd",result);return result;}
const char* ncclGetLastError(ncclComm_t h){
  try{
    if(h){
      auto c=find(h);if(!c)return "invalid communicator";
      const auto failure=c->diagnostic.get();
      if(failure.result){
        if(failure.cuda>=0)std::snprintf(diagnostic_text.data(),diagnostic_text.size(),
          "%s: %s (NCCL=%u, CUDA=%d)",stage_name(failure.stage),ncclGetErrorString(static_cast<ncclResult_t>(failure.result)),failure.result,failure.cuda);
        else std::snprintf(diagnostic_text.data(),diagnostic_text.size(),
          "%s: %s (NCCL=%u)",stage_name(failure.stage),ncclGetErrorString(static_cast<ncclResult_t>(failure.result)),failure.result);
        return diagnostic_text.data();
      }
      return c->abort.requested()?"abort requested":"no recorded communicator error";
    }
    if(!last_api_failure.api)return "no recorded thread error";
    std::snprintf(diagnostic_text.data(),diagnostic_text.size(),"%s: %s (NCCL=%d)",
      last_api_failure.api,ncclGetErrorString(last_api_failure.result),static_cast<int>(last_api_failure.result));
    return diagnostic_text.data();
  }catch(...){return "diagnostic unavailable";}
}

}
