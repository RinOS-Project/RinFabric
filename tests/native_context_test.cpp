// SPDX-License-Identifier: Apache-2.0
#include "../src/proxy/cuda/native_context.hpp"
#include <array>
using namespace rinfabric;
int main(){
 auto driver=NativeDriver::load();if(!driver)return 77;
 int count=0;if(driver->count(&count)!=CUDA_SUCCESS)return 1;if(count<=0)return 77;
 CUdevice dev=0;if(driver->get(&dev,0)!=CUDA_SUCCESS)return 2;
 CUcontext original=nullptr;if(driver->current(&original)!=CUDA_SUCCESS)return 3;
 NativeContext a(*driver),b(*driver);
 if(a.open(dev)!=CUDA_SUCCESS||b.open(dev)!=CUDA_SUCCESS)return 4;
 CUdeviceptr p=0;
 std::array<unsigned char,128> src{},dst{};src[7]=42;
 if(a.invoke([&](NativeDriver& d){auto rc=d.alloc(&p,src.size());return rc==CUDA_SUCCESS?d.upload(p,src.data(),src.size()):rc;})!=CUDA_SUCCESS)return 5;
 if(b.invoke([&](NativeDriver& d){CUdevice actual=-1;return d.device(&actual)==CUDA_SUCCESS&&actual==dev?CUDA_SUCCESS:CUDA_ERROR_UNKNOWN;})!=CUDA_SUCCESS)return 6;
 if(a.invoke([&](NativeDriver& d){auto rc=d.download(dst.data(),p,dst.size());return rc==CUDA_SUCCESS?d.release(p):rc;})!=CUDA_SUCCESS||src!=dst)return 7;
 CUcontext after=nullptr;
 if(driver->current(&after)!=CUDA_SUCCESS||after!=original)return 8;
 if(a.close()!=CUDA_SUCCESS||a.active()||!b.active())return 9;
 if(a.invoke([](NativeDriver&){return CUDA_SUCCESS;})!=CUDA_ERROR_INVALID_CONTEXT)return 10;
 if(b.close()!=CUDA_SUCCESS)return 11;
 return 0;
}
