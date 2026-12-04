#include <cstdlib>
#include <cstring>
// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include <rinfabric/optimization_policy.hpp>
#include <rinfabric/rdma.hpp>
#include "cli_parse.hpp"
#include <iostream>
#include <rinfabric/admission.hpp>
#include <thread>
#include <atomic>
#include <csignal>
#include <algorithm>
#include <syncstream>
using namespace rinfabric;
using namespace std::chrono_literals;
namespace {
class AllowedDevice final:public DeviceBackend {
  std::uint32_t ordinal_;
public:
  explicit AllowedDevice(std::uint32_t ordinal):ordinal_(ordinal){}
  DeviceList enumerate() override {
    auto list=enumerate_cuda();if(list.status!=DeviceStatus::ok)return list;
    for(auto& d:list.devices)if(d.ordinal==ordinal_)return {DeviceStatus::ok,{d}};
    return {DeviceStatus::ok,{}};
  }
};
}
namespace {
volatile std::sig_atomic_t stopping=0;
void stop(int){stopping=1;}
struct Config {
 TlsConfig tls;
 std::uint32_t ordinal;
 std::uint64_t budget;
 bool kernels;
 bool pinned_staging;
 std::optional<PeerConfig> peer;
};
IoStatus serve(std::unique_ptr<TcpStream> tcp,const Config& cfg,std::unique_ptr<PeerTransfer> local={}){
 auto deadline=std::chrono::steady_clock::now()+10s;
 IoStatus status;
 auto tls=TlsStream::authenticate(std::move(tcp),cfg.tls,deadline,status);
 if(!tls)return status;
 const auto features=feature_device_list|feature_device_uuid|feature_uuid_open|feature_memory|feature_memory_info|feature_context_reset|feature_sync|feature_legacy_stream|feature_thread_streams|feature_sync_query|feature_async_d2d|feature_dependency_retire|feature_transfer_receipts|feature_transfer_query_batch|feature_query_pipeline|feature_read_pipeline|feature_write_pipeline|feature_capability_extensions|feature_submission_batch|feature_submission_batch_v2|(cfg.pinned_staging?(feature_async_h2d|feature_async_d2h|feature_transfer_credits|feature_staging_reserve|feature_staging_control|feature_submission_batch_staging|feature_download_collect_batch|feature_staging_wave):0u)|(cfg.kernels?(feature_kernel|feature_binary_module|feature_small_scalar|feature_param_info):0u);
 const bool local_group=bool(local);
 auto peer=local_group?std::move(local):(cfg.peer?make_peer_transfer(*cfg.peer):nullptr);
 const bool reuse=!local_group||bool(cfg.peer);
 auto extensions=memory_extensions(optimization_enabled("RINFABRIC_RPC_READ_STREAM_WORKER"),bool(peer),local_group||(cfg.peer&&cfg.peer->local_id),reuse);
 if(!optimization_enabled("RINFABRIC_PEER_RDMA")||!rdma_runtime_available())
   extensions.words[0]&=~((std::uint32_t{1}<<extension_peer_rdma)|(std::uint32_t{1}<<extension_peer_rdma_reuse)|(std::uint32_t{1}<<extension_peer_rdma_fragments));
 if(!cfg.peer||!std::any_of(cfg.peer->peers.begin(),cfg.peer->peers.end(),[](const auto& p){return p.trusted_gdr;})||!gdr_runtime_available()||!extensions.has(extension_peer_rdma))
   extensions.words[0]&=~((std::uint32_t{1}<<extension_peer_gdr)|(std::uint32_t{1}<<extension_peer_gdr_reuse));
 if(!cfg.peer||!cfg.peer->local_id||!cuda_gdr_aead_compiled()||!gdr_runtime_available()||!extensions.has(extension_peer_rdma))
   extensions.words[0]&=~(std::uint32_t{1}<<extension_peer_gdr_aead);
 auto n=negotiate_server(*tls,{1,features,1024*1024,extensions},feature_memory,deadline);
 if(n.status!=IoStatus::ok)return n.status;
 if(n.agreed.frame_limit<memory_min_frame)return IoStatus::invalid_frame;
 auto factory=[ordinal=cfg.ordinal,pinned=cfg.pinned_staging](std::uint32_t requested,MemoryStatus& s)->std::unique_ptr<MemoryBackend>{
   if(requested!=ordinal){s=MemoryStatus::invalid;return {};}
   return open_cuda_memory(ordinal,s,pinned);
 };
 AllowedDevice devices(cfg.ordinal);
 auto result=serve_memory_session(std::move(tls),n.agreed,factory,cfg.budget,1024,30s,&devices,std::move(peer));
 auto ipc=ipc_scratch_usage();
 const auto* metrics=std::getenv("RINFABRIC_RPC_METRICS");
 if(ipc.quarantined_bytes||(metrics&&std::strcmp(metrics,"1")==0))
   std::osyncstream(std::cerr)<<"RINFABRIC_IPC_METRICS {\"schema\":1,\"process_charged_bytes\":"<<ipc.charged_bytes
     <<",\"process_quarantined_bytes\":"<<ipc.quarantined_bytes<<",\"process_limit_bytes\":"<<ipc_process_limit_bytes<<"}\n";
 return result;
}
struct Worker {
 std::shared_ptr<std::atomic<bool>> done;
 std::jthread thread;
};
}
int main(int argc,char** argv){
 bool kernels=false,multi=false;
 // Automatic staging requires driver symbols. Explicit CLI enable keeps
 // the old fail-closed behavior if the driver lacks the requested support.
 bool pinned=optimization_enabled("RINFABRIC_PINNED_STAGING")&&cuda_pinned_staging_supported();
 bool pinned_option=false;
 std::optional<PeerConfig> peer;
 std::vector<std::pair<std::uint16_t,std::uint32_t>> local_gpus;
 std::uint64_t first_id=1;
 std::array<std::optional<PeerConfig>,65> group_peers{};
 std::uint32_t max_clients=1;std::uint64_t global=0;
 if(argc<9){std::cerr<<"Usage: rinfabric-memory-server BIND_IP PORT CA CERT KEY CLIENT_DNS GPU_ORDINAL MAX_BYTES [--trusted-kernel] [--pinned-staging|--no-pinned-staging] [--multi MAX_CLIENTS GLOBAL_BYTES | --local-gpu PORT GPU_ORDINAL ... --local-id-base ID --group-peer-node ID BIND_IP BIND_PORT CA CERT KEY --group-peer-link LOCAL_ID REMOTE_ID IP PORT DNS ...] [--peer BIND_IP BIND_PORT PEER_IP PEER_PORT PEER_DNS CA CERT KEY | --peer-node ID BIND_IP BIND_PORT CA CERT KEY --peer-link ID IP PORT DNS ...]\n";return 2;}
 std::uint16_t port=0;std::uint32_t ordinal=0;std::uint64_t budget=0;
 if(!parse_number(argv[2],port)||!port||!parse_number(argv[7],ordinal)||!parse_number(argv[8],budget)||!budget)return 2;
 for(int i=9;i<argc;++i){
   std::string_view flag=argv[i];
   if(flag=="--trusted-kernel"&&!kernels)kernels=true;
   else if(flag=="--pinned-staging"&&!pinned_option){pinned=true;pinned_option=true;}
   else if(flag=="--no-pinned-staging"&&!pinned_option){pinned=false;pinned_option=true;}
   else if(flag=="--local-id-base"&&i+1<argc){
     if(!parse_number(argv[++i],first_id)||!peer_bit(first_id))return 2;
   }else if(flag=="--group-peer-node"&&i+6<argc){
     PeerConfig p;if(!parse_number(argv[++i],p.local_id)||!peer_bit(p.local_id)||group_peers[p.local_id])return 2;
     p.bind_ip=argv[++i];if(!parse_number(argv[++i],p.bind_port)||!p.bind_port)return 2;
     p.tls.role=TlsRole::server;p.tls.ca_file=argv[++i];p.tls.certificate_file=argv[++i];p.tls.key_file=argv[++i];
     auto id=p.local_id;group_peers[id]=std::move(p);
   }else if(flag=="--group-peer-link"&&i+5<argc){
     std::uint64_t id=0;PeerEndpoint p;
     if(!parse_number(argv[++i],id)||!peer_bit(id)||!group_peers[id]||!parse_number(argv[++i],p.id)||!peer_bit(p.id))return 2;
     p.ip=argv[++i];if(!parse_number(argv[++i],p.port)||!p.port)return 2;
     p.dns=argv[++i];group_peers[id]->peers.push_back(std::move(p));
   }else if(flag=="--local-gpu"&&i+2<argc){
     std::uint16_t p=0;std::uint32_t gpu=0;
     if(!parse_number(argv[++i],p)||!p||!parse_number(argv[++i],gpu)||local_gpus.size()>=63||p==port||gpu==ordinal)return 2;
     for(auto [old_port,old_gpu]:local_gpus)if(p==old_port||gpu==old_gpu)return 2;
     local_gpus.emplace_back(p,gpu);
   }else if(flag=="--peer-node"&&!peer&&i+6<argc){
     PeerConfig p;if(!parse_number(argv[++i],p.local_id)||!peer_bit(p.local_id))return 2;
     p.bind_ip=argv[++i];if(!parse_number(argv[++i],p.bind_port)||!p.bind_port)return 2;
     p.tls.role=TlsRole::server;p.tls.ca_file=argv[++i];p.tls.certificate_file=argv[++i];p.tls.key_file=argv[++i];peer=std::move(p);
   }else if(flag=="--peer-link"&&peer&&peer->local_id&&i+4<argc){
     PeerEndpoint p;if(!parse_number(argv[++i],p.id)||!peer_bit(p.id))return 2;
     p.ip=argv[++i];if(!parse_number(argv[++i],p.port)||!p.port)return 2;
     p.dns=argv[++i];peer->peers.push_back(std::move(p));
   }else if(flag=="--peer-trusted-gdr-link"&&peer&&peer->local_id&&i+1<argc){
#ifdef __linux__
     std::uint64_t id=0;if(!parse_number(argv[++i],id))return 2;
     auto it=std::find_if(peer->peers.begin(),peer->peers.end(),[&](const auto& p){return p.id==id;});
     if(it==peer->peers.end()||it->trusted_gdr)return 2;it->trusted_gdr=true;
#else
     return 2;
#endif
   }else if(flag=="--group-peer-trusted-gdr-link"&&i+2<argc){
#ifdef __linux__
     std::uint64_t id=0,remote=0;
     if(!parse_number(argv[++i],id)||!peer_bit(id)||!group_peers[id]||!parse_number(argv[++i],remote))return 2;
     auto& peers=group_peers[id]->peers;auto it=std::find_if(peers.begin(),peers.end(),[&](const auto& p){return p.id==remote;});
     if(it==peers.end()||it->trusted_gdr)return 2;it->trusted_gdr=true;
#else
     return 2;
#endif
   }else if(flag=="--peer-ipc-link"&&peer&&peer->local_id&&i+1<argc){
#ifdef __linux__
     std::uint64_t id=0;if(!parse_number(argv[++i],id))return 2;
     auto it=std::find_if(peer->peers.begin(),peer->peers.end(),[&](const auto& p){return p.id==id;});
     if(it==peer->peers.end()||it->ipc)return 2;it->ipc=true;
#else
     return 2;
#endif
   }else if(flag=="--group-peer-ipc-link"&&i+2<argc){
#ifdef __linux__
     std::uint64_t id=0,remote=0;
     if(!parse_number(argv[++i],id)||!peer_bit(id)||!group_peers[id]||!parse_number(argv[++i],remote))return 2;
     auto& peers=group_peers[id]->peers;auto it=std::find_if(peers.begin(),peers.end(),[&](const auto& p){return p.id==remote;});
     if(it==peers.end()||it->ipc)return 2;it->ipc=true;
#else
     return 2;
#endif
   }else if(flag=="--peer"&&!peer&&i+8<argc){
     PeerConfig p; p.bind_ip=argv[++i];
     if(!parse_number(argv[++i],p.bind_port)||!p.bind_port)return 2;
     p.peer_ip=argv[++i];if(!parse_number(argv[++i],p.peer_port)||!p.peer_port)return 2;
     p.tls.role=TlsRole::server;p.tls.peer_dns_name=argv[++i];p.tls.ca_file=argv[++i];
     p.tls.certificate_file=argv[++i];p.tls.key_file=argv[++i];peer=std::move(p);
   }else if(flag=="--multi"&&!multi&&i+2<argc){
     multi=true;
     if(!parse_number(argv[++i],max_clients)||!max_clients||max_clients>64||!parse_number(argv[++i],global)||global<budget)return 2;
   }else return 2;
 }
 // Do not enable arbitrary GPU execution on the multi-tenant server.
 const bool group_configured=std::any_of(group_peers.begin(),group_peers.end(),[](const auto& p){return bool(p);});
 if((group_configured||first_id!=1)&&local_gpus.empty())return 2;
 if(!local_gpus.empty()&&(multi||peer)){std::cerr<<"Local GPU group requires dedicated control listeners; cannot combine with multi or external peers\n";return 2;}
 if(peer&&!make_peer_transfer(*peer)){std::cerr<<"Invalid peer configuration\n";return 2;}
 if(multi&&peer){std::cerr<<"Peer transfer requires a dedicated single-client server\n";return 2;}
 if(multi&&kernels){std::cerr<<"Multi-client mode does not support trusted kernel execution\n";return 2;}
 if(!multi)global=budget;
 Config cfg{{TlsRole::server,argv[3],argv[4],argv[5],argv[6]},ordinal,budget,kernels,pinned,std::move(peer)};
 if(!local_gpus.empty()){
   // Each listener has exactly one authenticated session, one GPU and
   // its own byte/object quota. All members share the configured trust
   // domain; never enable this mode for unrelated clients.
   local_gpus.insert(local_gpus.begin(),{port,ordinal});
   std::vector<std::uint16_t> ports;std::vector<std::unique_ptr<TcpListener>> listeners;
   for(auto [p,gpu]:local_gpus){
     auto listener=TcpListener::bind_ipv4(argv[1],p);
     if(!listener){std::cerr<<"Local GPU group bind failed\n";return 1;}
     ports.push_back(p);listeners.push_back(std::move(listener));
   }
   auto group=make_local_peer_group(ports,first_id);if(!group)return 2;
   std::vector<std::unique_ptr<PeerTransfer>> members;members.reserve(ports.size());
   std::uint64_t mask=0;for(std::size_t i=0;i<ports.size();++i)mask|=peer_bit(first_id+i);
   for(std::size_t id=1;id<group_peers.size();++id)if(group_peers[id]){
     const auto& p=*group_peers[id];
     if(!(mask&peer_bit(id))||std::find(ports.begin(),ports.end(),p.bind_port)!=ports.end())return 2;
     for(std::size_t j=1;j<id;++j)if(group_peers[j]&&group_peers[j]->bind_port==p.bind_port)return 2;
     for(auto& e:p.peers)if(mask&peer_bit(e.id))return 2;
   }
   for(std::size_t i=0;i<ports.size();++i){
     auto id=first_id+i;auto member=make_local_peer(group,id);if(!member)return 2;
     if(group_peers[id])member=make_hybrid_peer(std::move(member),make_peer_transfer(*group_peers[id]));
     if(!member){std::cerr<<"Invalid hybrid peer configuration\n";return 2;}
     members.push_back(std::move(member));
   }
   std::atomic<bool> failed=false;
   std::vector<std::jthread> threads;threads.reserve(ports.size());
   for(std::size_t i=0;i<ports.size();++i){
     auto member=std::move(members[i]);
     std::cout<<"GPU "<<local_gpus[i].second<<" listening on port "<<ports[i]<<", node "<<first_id+i<<std::endl;
     auto member_cfg=cfg;member_cfg.ordinal=local_gpus[i].second;member_cfg.peer=group_peers[first_id+i];
     threads.emplace_back([&,listener=std::move(listeners[i]),member=std::move(member),member_cfg=std::move(member_cfg)]()mutable{
       try{
         auto tcp=listener->accept_until(std::chrono::steady_clock::now()+60s);listener.reset();
         if(tcp.status!=IoStatus::ok||serve(std::move(tcp.stream),member_cfg,std::move(member))!=IoStatus::ok)failed=true;
       }catch(...){failed=true;}
     });
   }
   threads.clear();return failed?1:0;
 }
 auto listener=TcpListener::bind_ipv4(argv[1],port);
 if(!listener){std::cerr<<"Bind failed\n";return 1;}
 std::cout<<"Listening on port "<<listener->port()<<std::endl;
 if(!multi){
   if(kernels)std::cerr<<"WARNING: arbitrary trusted GPU code; dedicated test host only.\n";
   auto tcp=listener->accept_until(std::chrono::steady_clock::now()+60s);listener.reset();
   if(tcp.status!=IoStatus::ok)return 1;
   return serve(std::move(tcp.stream),cfg)==IoStatus::ok?0:1;
 }
 // Whole-session reservation also covers unauthenticated handshakes.
 Admission admission(max_clients,global,static_cast<std::size_t>(max_clients)*1024);
 std::vector<Worker> workers;workers.reserve(max_clients);
 std::signal(SIGINT,stop);std::signal(SIGTERM,stop);
 int result=0;
 while(!stopping){
   std::erase_if(workers,[](const Worker& w){return w.done->load(std::memory_order_acquire);});
   if(workers.size()>=max_clients){std::this_thread::sleep_for(50ms);continue;}
   auto tcp=listener->accept_until(std::chrono::steady_clock::now()+250ms);
   if(tcp.status==IoStatus::timeout)continue;
   if(tcp.status!=IoStatus::ok){result=1;break;}
   auto lease=admission.acquire(budget,1024);
   if(!lease)continue; // socket closes without allocating CUDA resources
   auto done=std::make_shared<std::atomic<bool>>(false);
   try{
     workers.push_back({done,std::jthread([&,done,lease=std::move(*lease),stream=std::move(tcp.stream)]()mutable{
       {
         auto reservation=std::move(lease);
         try{auto status=serve(std::move(stream),cfg);std::osyncstream(std::cerr)<<"Session ended: "<<static_cast<int>(status)<<'\n';}
         catch(...){std::osyncstream(std::cerr)<<"Session failed\n";}
       }
       done->store(true,std::memory_order_release);
     })});
   }catch(...){result=1;break;}
 }
 listener.reset();
 // Joining waits for active sessions; GPU calls do not have cancellation.
 workers.clear();
 return result;
}
