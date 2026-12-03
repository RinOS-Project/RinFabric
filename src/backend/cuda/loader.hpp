// SPDX-License-Identifier: Apache-2.0
#pragma once
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <windows.h>
#define RF_CUDA_CALL __stdcall
#else
#include <dlfcn.h>
#define RF_CUDA_CALL
#endif
namespace rinfabric::cuda_detail {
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

}
