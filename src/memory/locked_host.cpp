// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/locked_host.hpp>
#include <limits>
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <windows.h>
#else
#include <sys/mman.h>
#include <unistd.h>
#endif
namespace rinfabric {
std::size_t locked_host_extent(std::size_t bytes) noexcept{
#ifdef _WIN32
 SYSTEM_INFO info{};GetSystemInfo(&info);auto page=static_cast<std::size_t>(info.dwPageSize);
#else
 auto n=sysconf(_SC_PAGESIZE);if(n<=0)return 0;auto page=static_cast<std::size_t>(n);
#endif
 if(!bytes||!page||bytes>std::numeric_limits<std::size_t>::max()-(page-1))return 0;
 return ((bytes+page-1)/page)*page;
}
void* allocate_locked_host(std::size_t extent) noexcept{
 if(!extent||locked_host_extent(extent)!=extent)return nullptr;
#ifdef _WIN32
 auto p=VirtualAlloc(nullptr,extent,MEM_RESERVE|MEM_COMMIT,PAGE_READWRITE);
 if(!p)return nullptr;
 if(!VirtualLock(p,extent)){VirtualFree(p,0,MEM_RELEASE);return nullptr;}
#else
 auto p=mmap(nullptr,extent,PROT_READ|PROT_WRITE,MAP_PRIVATE|MAP_ANONYMOUS,-1,0);
 if(p==MAP_FAILED)return nullptr;
 if(mlock(p,extent)!=0){munmap(p,extent);return nullptr;}
#endif
 return p;
}
bool free_locked_host(void* pointer,std::size_t extent) noexcept{
 if(!pointer||!extent||locked_host_extent(extent)!=extent)return false;
 // Releasing the mapping also releases the page lock. Do not unlock first:
 // a failed unmap must not turn a still-accounted buffer into pageable memory.
#ifdef _WIN32
 return VirtualFree(pointer,0,MEM_RELEASE)!=0;
#else
 return munmap(pointer,extent)==0;
#endif
}
}
