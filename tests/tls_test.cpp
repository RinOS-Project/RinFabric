// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/tls.hpp>
#include <rinfabric/session.hpp>
#include <future>
#include <thread>
#include <utility>
using namespace rinfabric;
using namespace std::chrono_literals;
int main(int argc,char** argv){
  if(argc!=7) return 1;
  TlsConfig client{TlsRole::client,argv[1],argv[2],argv[3],"server.rinfabric.test"};
  TlsConfig server{TlsRole::server,argv[1],argv[4],argv[5],"client.rinfabric.test"};
  auto attempt=[&](TlsConfig c,TlsConfig s,bool success){
    auto pair=make_loopback_pair(); if(!pair.client || !pair.server) return false;
    auto deadline=std::chrono::steady_clock::now()+5s;
    auto future=std::async(std::launch::async,[&]{
      IoStatus status; auto stream=TlsStream::authenticate(std::move(pair.server),s,deadline,status);
      if(!stream) return !success;
      if(!success) return false;
      auto negotiated=negotiate_server(*stream,{1,3,1024},1,deadline);
      if(negotiated.status!=IoStatus::ok || negotiated.agreed.features!=3 || negotiated.agreed.frame_limit!=1024) return false;
      Frame frame{}; return read_frame(*stream,frame)==IoStatus::ok && frame.payload==std::vector<std::uint8_t>{1,2,3} && write_frame(*stream,frame)==IoStatus::ok;
    });
    IoStatus status; auto stream=TlsStream::authenticate(std::move(pair.client),c,deadline,status);
    bool ok=false;
    if(success && stream){
      auto negotiated=negotiate_client(*stream,{1,7,4096},1,deadline);
      if(negotiated.status!=IoStatus::ok || negotiated.agreed.features!=3 || negotiated.agreed.frame_limit!=1024){stream.reset();future.get();return false;}
      Frame f{{3,42,3},{1,2,3}}, reply{};
      ok=write_frame(*stream,f)==IoStatus::ok && read_frame(*stream,reply)==IoStatus::ok && reply.header.request_id==42 && reply.payload==f.payload;
    }else if(!success){ok=true;}
    stream.reset();
    return future.get() && ok;
  };
  if(!attempt(client,server,true)) return 2;
  auto wrong=server; wrong.peer_dns_name="other.rinfabric.test";
  if(!attempt(client,wrong,false)) return 3;
  wrong=server; wrong.ca_file=argv[6];
  if(!attempt(client,wrong,false)) return 4;
  // Wait for maintenance rather than relying on a fixed client sleep.
  auto pair=make_loopback_pair();
  if(!pair.client||!pair.server)return 5;
  auto deadline=std::chrono::steady_clock::now()+5s;
  std::promise<void> maintained;
  auto ready=maintained.get_future();
  auto worker=std::async(std::launch::async,[&]{
    IoStatus status;
    auto stream=TlsStream::authenticate(std::move(pair.server),server,deadline,status);
    if(!stream)return false;
    const auto owner=std::this_thread::get_id();
    unsigned calls=0;
    stream->set_read_maintenance([&]{
      if(std::this_thread::get_id()!=owner)return false;
      if(++calls==1)maintained.set_value();
      return true;
    });
    Frame frame{};
    return read_frame(*stream,frame)==IoStatus::ok && calls>0 &&
           frame.header.request_id==99 && frame.payload==std::vector<std::uint8_t>{7};
  });
  IoStatus status;
  auto stream=TlsStream::authenticate(std::move(pair.client),client,deadline,status);
  bool ok=stream && ready.wait_until(deadline)==std::future_status::ready;
  if(ok)ok=write_frame(*stream,Frame{{1,99,3},{7}})==IoStatus::ok;
  stream.reset();
  if(!worker.get()||!ok)return 6;
  return 0;
}
