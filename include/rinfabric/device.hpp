// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <string>
#include <vector>
namespace rinfabric {
struct DeviceInfo {
  std::uint32_t ordinal, major, minor;
  std::uint64_t total_bytes;
  std::string name;
};
enum class DeviceStatus : std::uint32_t { ok=0, unavailable=1, driver_error=2, limit=3 };
struct DeviceList { DeviceStatus status; std::vector<DeviceInfo> devices; };
inline constexpr std::size_t max_devices=256, max_device_name=255;
class DeviceBackend {
public:
  virtual ~DeviceBackend()=default;
  virtual DeviceList enumerate()=0;
};
// Loads the system NVIDIA driver at runtime; no CUDA toolkit required.
DeviceList enumerate_cuda();
class CudaBackend final : public DeviceBackend {
public:
  DeviceList enumerate() override {return enumerate_cuda();}
};
}
