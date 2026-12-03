// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/device_rpc.hpp>
namespace rinfabric {
IoStatus serve_device_request(TlsStream& stream,Capabilities c,DeviceBackend& backend,TcpDeadline deadline){
  stream.set_deadline(deadline);
  Frame request{};auto status=read_frame(stream,request,0);
  if(status!=IoStatus::ok)return status;
  auto response=dispatch_device_request(request,c,backend);
  if(!response)return IoStatus::invalid_frame;
  return write_frame(stream,*response,c.frame_limit);
}
}
