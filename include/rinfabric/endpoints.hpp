// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string>
#include <string_view>
#include <vector>
#include <optional>
#include <charconv>
#include <cstdint>
namespace rinfabric {
struct Endpoint {std::string host;std::uint16_t port;std::string peer;};
// Syntax: IPv4:port@certificate-DNS;... . No DNS lookup or implicit trust.
inline std::optional<std::vector<Endpoint>> parse_endpoints(std::string_view input){
 if(input.empty()||input.size()>8192)return {};
 std::vector<Endpoint> result;
 while(!input.empty()){
  auto sep=input.find(';');auto item=input.substr(0,sep);
  auto colon=item.find(':'),at=item.find('@');
  if(colon==item.npos||at==item.npos||colon==0||at<=colon+1||at+1==item.size()||result.size()>=16)return {};
  auto host=item.substr(0,colon),port=item.substr(colon+1,at-colon-1),peer=item.substr(at+1);
  unsigned octets=0;
  auto rest=host;
  for(;;){
   auto dot=rest.find('.');auto part=rest.substr(0,dot);
   unsigned n=0;auto [end,ec]=std::from_chars(part.data(),part.data()+part.size(),n);
   if(part.empty()||part.size()>3||(part.size()>1&&part.front()=='0')||ec!=std::errc{}||end!=part.data()+part.size()||n>255)return {};
   ++octets;if(dot==rest.npos)break;rest.remove_prefix(dot+1);
  }
  if(octets!=4||host=="0.0.0.0"||peer.size()>253)return {};
  for(char c:peer)if(!((c>='a'&&c<='z')||(c>='A'&&c<='Z')||(c>='0'&&c<='9')||c=='.'||c=='-'))return {};
  std::uint16_t number=0;auto [end,ec]=std::from_chars(port.data(),port.data()+port.size(),number);
  if(ec!=std::errc{}||end!=port.data()+port.size()||!number)return {};
  for(const auto& e:result)if(e.host==host&&e.port==number)return {};
  result.push_back({std::string(host),number,std::string(peer)});
  if(sep==input.npos)break;
  input.remove_prefix(sep+1);if(input.empty())return {};
 }
 return result;
}
}
