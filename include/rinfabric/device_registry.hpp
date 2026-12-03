// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/device.hpp>
#include <optional>
#include <span>
namespace rinfabric {
enum class DeviceRoute { native, remote };
struct RoutedDevice {
 std::uint32_t logical;
 DeviceRoute route;
 std::uint32_t endpoint; // remote configuration index; zero for native
 DeviceInfo info; // retains actual backend ordinal
};
enum class RegistryError { ok, invalid_device, duplicate_uuid, duplicate_route, limit };
class DeviceRegistry {
public:
 // Build once; ordering is native ordinal followed by configured remote endpoint.
 // Any duplicate UUID is an error; never silently change numbering or alias GPUs.
 RegistryError build(std::span<const DeviceInfo> native,std::span<const DeviceInfo> remote);
 const RoutedDevice* get(std::uint32_t logical) const noexcept;
 const RoutedDevice* find_uuid(const DeviceUuid&) const noexcept;
 std::span<const RoutedDevice> devices() const noexcept{return devices_;}
 bool initialized() const noexcept{return initialized_;}
private:
 std::vector<RoutedDevice> devices_;
 bool initialized_=false;
};
}
