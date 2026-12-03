// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstddef>
namespace rinfabric {
// OS-locked CPU pages only, not CUDA registration or RDMA registration.
std::size_t locked_host_extent(std::size_t bytes) noexcept;
void* allocate_locked_host(std::size_t extent) noexcept;
bool free_locked_host(void* pointer,std::size_t extent) noexcept;
}
