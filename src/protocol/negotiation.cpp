// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/session.hpp>
namespace rinfabric {
Negotiation negotiate_client(TlsStream& stream,Capabilities local,std::uint32_t required,TcpDeadline deadline){
  if(!intersect_capabilities(local,local,required)) return {IoStatus::invalid_frame,{}};
  stream.set_deadline(deadline);
  auto status=write_frame(stream,encode_capabilities(hello_opcode,local),12);
  if(status!=IoStatus::ok) return {status,{}};
  Frame f{};status=read_frame(stream,f,12);
  if(status!=IoStatus::ok) return {status,{}};
  auto peer=decode_capabilities(f,welcome_opcode);
  if(!peer || !intersect_capabilities(local,*peer,required) ||
     (peer->features & ~local.features)!=0 || peer->frame_limit>local.frame_limit) return {IoStatus::invalid_frame,{}};
  return {IoStatus::ok,*peer};
}
Negotiation negotiate_server(TlsStream& stream,Capabilities local,std::uint32_t required,TcpDeadline deadline){
  if(!intersect_capabilities(local,local,required)) return {IoStatus::invalid_frame,{}};
  stream.set_deadline(deadline);
  Frame f{};auto status=read_frame(stream,f,12);
  if(status!=IoStatus::ok) return {status,{}};
  auto peer=decode_capabilities(f,hello_opcode);
  if(!peer) return {IoStatus::invalid_frame,{}};
  auto agreed=intersect_capabilities(local,*peer,required);
  if(!agreed) return {IoStatus::invalid_frame,{}};
  status=write_frame(stream,encode_capabilities(welcome_opcode,*agreed),12);
  if(status!=IoStatus::ok) return {status,{}};
  return {IoStatus::ok,*agreed};
}
}
