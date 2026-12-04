// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/session.hpp>
namespace rinfabric {
namespace {
bool local_valid(Capabilities local,std::uint32_t required,const CapabilityExtensions& extensions){
  return intersect_capabilities(local,local,required).has_value()&&local.extensions.contains(extensions)&&
    ((local.features&feature_capability_extensions)||local.extensions==CapabilityExtensions{});
}
}
Negotiation negotiate_client(TlsStream& stream,Capabilities local,std::uint32_t required,TcpDeadline deadline,CapabilityExtensions required_extensions){
  if(!local_valid(local,required,required_extensions))return {IoStatus::invalid_frame,{}};
  stream.set_deadline(deadline);
  auto status=write_frame(stream,encode_capabilities(hello_opcode,local),12);
  if(status!=IoStatus::ok)return {status,{}};
  Frame f{};status=read_frame(stream,f,12);
  if(status!=IoStatus::ok)return {status,{}};
  auto peer=decode_capabilities(f,welcome_opcode);
  if(!peer||!intersect_capabilities(local,*peer,required)||
     (peer->features&~local.features)!=0||peer->frame_limit>local.frame_limit)return {IoStatus::invalid_frame,{}};
  // The original handshake is unchanged. Only an agreed marker permits
  // the second bounded handshake; application request IDs still start at 2.
  if(peer->features&feature_capability_extensions){
    status=write_frame(stream,encode_extensions(extension_hello_opcode,local.extensions),extension_payload_limit);
    if(status!=IoStatus::ok)return {status,{}};
    status=read_frame(stream,f,extension_payload_limit);
    if(status!=IoStatus::ok)return {status,{}};
    auto extended=decode_extensions(f,extension_welcome_opcode);
    if(!extended||!local.extensions.contains(*extended))return {IoStatus::invalid_frame,{}};
    peer->extensions=*extended;
  }
  if(!peer->extensions.contains(required_extensions))return {IoStatus::invalid_frame,{}};
  return {IoStatus::ok,*peer};
}
Negotiation negotiate_server(TlsStream& stream,Capabilities local,std::uint32_t required,TcpDeadline deadline,CapabilityExtensions required_extensions){
  if(!local_valid(local,required,required_extensions))return {IoStatus::invalid_frame,{}};
  stream.set_deadline(deadline);
  Frame f{};auto status=read_frame(stream,f,12);
  if(status!=IoStatus::ok)return {status,{}};
  auto peer=decode_capabilities(f,hello_opcode);
  if(!peer)return {IoStatus::invalid_frame,{}};
  auto agreed=intersect_capabilities(local,*peer,required);
  if(!agreed)return {IoStatus::invalid_frame,{}};
  if(!(agreed->features&feature_capability_extensions)&&!agreed->extensions.contains(required_extensions))
    return {IoStatus::invalid_frame,{}};
  status=write_frame(stream,encode_capabilities(welcome_opcode,*agreed),12);
  if(status!=IoStatus::ok)return {status,{}};
  if(agreed->features&feature_capability_extensions){
    status=read_frame(stream,f,extension_payload_limit);
    if(status!=IoStatus::ok)return {status,{}};
    auto extended=decode_extensions(f,extension_hello_opcode);
    if(!extended)return {IoStatus::invalid_frame,{}};
    agreed->extensions=intersect_extensions(local.extensions,*extended);
    if(!agreed->extensions.contains(required_extensions))return {IoStatus::invalid_frame,{}};
    status=write_frame(stream,encode_extensions(extension_welcome_opcode,agreed->extensions),extension_payload_limit);
    if(status!=IoStatus::ok)return {status,{}};
  }
  return {IoStatus::ok,*agreed};
}
}
