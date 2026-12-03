// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/device.hpp>
#include <array>
#include <algorithm>
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <windows.h>
#define RF_CUDA_CALL __stdcall
#else
#include <dlfcn.h>
#define RF_CUDA_CALL
#endif
namespace rinfabric {
namespace {
class Library {
#ifdef _WIN32
  HMODULE handle_=LoadLibraryExW(L"nvcuda.dll",nullptr,LOAD_LIBRARY_SEARCH_SYSTEM32);
#else
  void* handle_=dlopen("libcuda.so.1",RTLD_NOW|RTLD_LOCAL);
#endif
public:
  Library()=default;
  Library(const Library&)=delete;
  ~Library(){
    if(handle_){
#ifdef _WIN32
      FreeLibrary(handle_);
#else
      dlclose(handle_);
#endif
    }
  }
  explicit operator bool() const{return handle_!=nullptr;}
  template<class T> T symbol(const char* name) const{
#ifdef _WIN32
    return reinterpret_cast<T>(GetProcAddress(handle_,name));
#else
    return reinterpret_cast<T>(dlsym(handle_,name));
#endif
  }
};
using Init=int(RF_CUDA_CALL*)(unsigned);
using Count=int(RF_CUDA_CALL*)(int*);
using Get=int(RF_CUDA_CALL*)(int*,int);
using Name=int(RF_CUDA_CALL*)(char*,int,int);
using Memory=int(RF_CUDA_CALL*)(std::size_t*,int);
using Attribute=int(RF_CUDA_CALL*)(int*,int,int);
constexpr int cuda_success=0, cuda_no_device=100;
constexpr int compute_major=75,compute_minor=76;
}
DeviceList enumerate_cuda(){
  Library lib;
  if(!lib) return {DeviceStatus::unavailable,{}};
  auto init=lib.symbol<Init>("cuInit");
  auto count=lib.symbol<Count>("cuDeviceGetCount");
  auto get=lib.symbol<Get>("cuDeviceGet");
  auto name=lib.symbol<Name>("cuDeviceGetName");
  auto memory=lib.symbol<Memory>("cuDeviceTotalMem_v2");
  auto attribute=lib.symbol<Attribute>("cuDeviceGetAttribute");
  if(!init||!count||!get||!name||!memory||!attribute) return {DeviceStatus::unavailable,{}};
  auto rc=init(0);
  if(rc==cuda_no_device) return {DeviceStatus::ok,{}};
  if(rc!=cuda_success) return {DeviceStatus::driver_error,{}};
  int n=0;
  if(count(&n)!=cuda_success || n<0) return {DeviceStatus::driver_error,{}};
  if(static_cast<std::size_t>(n)>max_devices) return {DeviceStatus::limit,{}};
  DeviceList list{DeviceStatus::ok,{}};
  for(int i=0;i<n;++i){
    int dev=0,major=0,minor=0;std::size_t bytes=0;
    std::array<char,max_device_name+1> label{};
    if(get(&dev,i)!=cuda_success || name(label.data(),static_cast<int>(label.size()),dev)!=cuda_success ||
       memory(&bytes,dev)!=cuda_success || attribute(&major,compute_major,dev)!=cuda_success ||
       attribute(&minor,compute_minor,dev)!=cuda_success || major<0 || minor<0) return {DeviceStatus::driver_error,{}};
    auto end=std::find(label.begin(),label.end(),'\0');
    if(end==label.end() || end==label.begin()) return {DeviceStatus::driver_error,{}};
    list.devices.push_back({static_cast<std::uint32_t>(i),static_cast<std::uint32_t>(major),static_cast<std::uint32_t>(minor),static_cast<std::uint64_t>(bytes),std::string(label.begin(),end)});
  }
  return list;
}
}
