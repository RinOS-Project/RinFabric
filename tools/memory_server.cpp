// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "cli_parse.hpp"
#include <iostream>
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
int main(int argc,char** argv){
  const bool kernels=argc==10 && std::string_view(argv[9])=="--trusted-kernel";
  if(argc!=9 && !kernels){
    std::cerr<<"Usage: rinfabric-memory-server BIND_IP PORT CA CERT KEY CLIENT_DNS GPU_ORDINAL MAX_BYTES [--trusted-kernel]\n";return 2;
  }
  std::uint16_t port=0;std::uint32_t ordinal=0;std::uint64_t budget=0;
  if(!parse_number(argv[2],port)||!port||!parse_number(argv[7],ordinal)||!parse_number(argv[8],budget)||!budget)return 2;
  auto listener=TcpListener::bind_ipv4(argv[1],port);
  if(!listener){std::cerr<<"Bind failed\n";return 1;}
  std::cout<<"Waiting for one authenticated connection on port "<<listener->port()<<std::endl;
  auto tcp=listener->accept_until(std::chrono::steady_clock::now()+60s);
  listener.reset(); // one connection only; no additional queued sessions
  if(tcp.status!=IoStatus::ok)return 1;
  auto deadline=std::chrono::steady_clock::now()+10s;
  IoStatus status;
  auto tls=TlsStream::authenticate(std::move(tcp.stream),{TlsRole::server,argv[3],argv[4],argv[5],argv[6]},deadline,status);
  if(!tls){std::cerr<<"Authentication failed\n";return 1;}
  if(kernels)std::cerr<<"WARNING: trusted peer may execute arbitrary GPU code; use only on a dedicated test host.\n";
  const auto features=feature_device_list|feature_memory|feature_memory_info|feature_sync|(kernels?(feature_kernel|feature_binary_module|feature_small_scalar|feature_param_info):0u);
  auto n=negotiate_server(*tls,{1,features,1024*1024},feature_memory,deadline);
  if(n.status!=IoStatus::ok||n.agreed.frame_limit<memory_min_frame)return 1;
  auto factory=[ordinal](std::uint32_t requested,MemoryStatus& s)->std::unique_ptr<MemoryBackend>{
    if(requested!=ordinal){s=MemoryStatus::invalid;return {};}
    return open_cuda_memory(ordinal,s);
  };
  AllowedDevice devices(ordinal);
  status=serve_memory_session(std::move(tls),n.agreed,factory,budget,1024,30s,&devices);
  if(status!=IoStatus::ok){std::cerr<<"Session ended with I/O status "<<static_cast<int>(status)<<'\n';return 1;}
  return 0;
}
