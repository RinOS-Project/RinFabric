// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory_rpc.hpp>
#include "cli_parse.hpp"
#include "vector_add.hpp"
#include <iostream>
using namespace rinfabric;
using namespace std::chrono_literals;
int main(int argc,char** argv){
  const bool kernels=argc==9 && std::string_view(argv[8])=="--vector-add";
  if(argc!=8 && !kernels){std::cerr<<"Usage: rinfabric-memory-client SERVER_IP PORT CA CERT KEY SERVER_DNS GPU_ORDINAL [--vector-add]\n";return 2;}
  std::uint16_t port=0;std::uint32_t ordinal=0;
  if(!parse_number(argv[2],port)||!port||!parse_number(argv[7],ordinal))return 2;
  auto deadline=std::chrono::steady_clock::now()+10s;
  auto tcp=connect_tcp(argv[1],port,deadline);if(tcp.status!=IoStatus::ok)return 1;
  IoStatus status;
  auto tls=TlsStream::authenticate(std::move(tcp.stream),{TlsRole::client,argv[3],argv[4],argv[5],argv[6]},deadline,status);
  if(!tls)return 1;
  const auto features=feature_memory|(kernels?(feature_sync|feature_kernel):0u);
  auto n=negotiate_client(*tls,{1,features,1024*1024},features,deadline);
  if(n.status!=IoStatus::ok||n.agreed.frame_limit<memory_min_frame)return 1;
  RemoteMemory remote(std::move(tls),n.agreed);
  auto ok=[](const auto& result){return result.io==IoStatus::ok&&result.status==MemoryStatus::ok;};
  deadline=std::chrono::steady_clock::now()+60s;
  if(!ok(remote.open(ordinal,deadline)))return 1;
  if(kernels){
    if(!smoke::vector_add(remote,deadline)||!ok(remote.close(deadline)))return 1;
    std::cout<<"Remote GPU vector addition verified: 65539 elements\n";return 0;
  }
  std::vector<std::uint8_t> input(3*1024*1024+17),output(input.size());
  for(std::size_t i=0;i<input.size();++i)input[i]=static_cast<std::uint8_t>((i*131u+i/256u)&255u);
  auto a=remote.allocate(input.size(),deadline);if(!ok(a))return 1;
  auto b=remote.allocate(input.size(),deadline);if(!ok(b))return 1;
  if(!ok(remote.upload_all(a.handle,0,input,deadline))||!ok(remote.copy(b.handle,0,a.handle,0,input.size(),deadline))||
     !ok(remote.download_all(b.handle,0,output,deadline))||input!=output)return 1;
  if(!ok(remote.free(a.handle,deadline))||!ok(remote.free(b.handle,deadline))||!ok(remote.close(deadline)))return 1;
  std::cout<<"Remote GPU memory round trip verified: "<<input.size()<<" bytes\n";return 0;
}
