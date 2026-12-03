// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/device.hpp>
#include <rinfabric/session.hpp>
namespace rinfabric {
inline constexpr std::uint32_t feature_device_list=1u, feature_device_uuid=512u, list_devices_opcode=16, device_list_opcode=17;
std::optional<Frame> encode_device_list(std::uint32_t request_id,const DeviceList&,std::uint32_t limit,bool with_uuid=false);
std::optional<DeviceList> decode_device_list(const Frame&,std::uint32_t request_id,bool with_uuid=false);
std::optional<Frame> dispatch_device_request(const Frame&,Capabilities,DeviceBackend&);
// One authenticated, negotiated connection. No public listener or GPU execution.
IoStatus serve_device_request(TlsStream&,Capabilities,DeviceBackend&,TcpDeadline);
struct DeviceReply {IoStatus io; DeviceList list;};
DeviceReply query_devices(TlsStream&,Capabilities,std::uint32_t request_id,TcpDeadline);
}
