// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/tcp.hpp>
using namespace rinfabric;
using namespace std::chrono_literals;
int main(){
  auto now=std::chrono::steady_clock::now();
  if(TcpListener::bind_ipv4("0.0.0.0",0)) return 7;
  if(connect_tcp("not-an-ip",1,now+1s).status!=IoStatus::error) return 8;
  if(connect_tcp("127.0.0.1",0,now+1s).status!=IoStatus::error) return 9;
  if(connect_tcp("127.0.0.1",1,now).status!=IoStatus::timeout) return 10;
  auto listener=TcpListener::bind_ipv4("127.0.0.1",0);
  if(!listener || !listener->port()) return 11;
  if(listener->accept_until(std::chrono::steady_clock::now()+20ms).status!=IoStatus::timeout) return 12;
  auto p=make_loopback_pair(); if(!p.client || !p.server) return 1;
  auto deadline=std::chrono::steady_clock::now()+5s;
  p.client->set_deadline(deadline); p.server->set_deadline(deadline);
  Frame in{{1,42,3},{1,2,3}}, out{};
  if(write_frame(*p.client,in)!=IoStatus::ok || read_frame(*p.server,out)!=IoStatus::ok) return 2;
  if(out.header.request_id!=42 || out.payload!=in.payload) return 3;
  if(write_frame(*p.client,in,2)!=IoStatus::invalid_frame) return 4;
  p.server->set_deadline(std::chrono::steady_clock::now()+20ms);
  if(read_frame(*p.server,out)!=IoStatus::timeout) return 5;
  p.server->set_deadline(std::chrono::steady_clock::now()+5s);
  p.client.reset();
  if(read_frame(*p.server,out)!=IoStatus::closed) return 6;
  return 0;
}
