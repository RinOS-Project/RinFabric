// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/distributed_collective.hpp>
#include "cli_parse.hpp"
#include <fstream>
#include <iostream>
using namespace rinfabric;
int main(int argc,char** argv){
  if(argc!=10){
    std::cerr<<"Usage: rinfabric-collective-server BIND_IP PORT CA CERT KEY CLIENT_DNS TICKET_FILE JOIN_MS ROUND_MS\n";
    return 2;
  }
  std::uint16_t port=0;std::uint32_t join=0,round=0;
  if(!parse_number(argv[2],port)||!port||!parse_number(argv[8],join)||!join||join>600000||
     !parse_number(argv[9],round)||!round||round>600000)return 2;
  // One 64-character hexadecimal random ticket per rank, in rank
  // order. Keep the file private; never pass secrets on the CLI.
  std::ifstream file(argv[7]);if(!file)return 2;
  std::vector<DistributedTicket> tickets;
  std::string line;
  auto nibble=[](char c){return c>='0'&&c<='9'?c-'0':c>='a'&&c<='f'?c-'a'+10:c>='A'&&c<='F'?c-'A'+10:-1;};
  while(std::getline(file,line)){
    if(!line.empty()&&line.back()=='\r')line.pop_back();
    if(line.size()!=64||tickets.size()==collective_rank_limit)return 2;
    DistributedTicket ticket{};
    for(std::size_t i=0;i<ticket.size();++i){
      auto a=nibble(line[2*i]),b=nibble(line[2*i+1]);if(a<0||b<0)return 2;
      ticket[i]=static_cast<std::uint8_t>(16*a+b);
    }
    tickets.push_back(ticket);
  }
  if(!file.eof()||tickets.empty())return 2;
  auto listener=TcpListener::bind_ipv4(argv[1],port);if(!listener)return 2;
  TlsConfig tls{TlsRole::server,argv[3],argv[4],argv[5],argv[6]};
  const auto status=serve_distributed_group(*listener,tls,tickets,
    std::chrono::steady_clock::now()+std::chrono::milliseconds(join),std::chrono::milliseconds(round));
  if(status!=IoStatus::ok){std::cerr<<"collective group failed: "<<static_cast<int>(status)<<'\n';return 1;}
  return 0;
}
