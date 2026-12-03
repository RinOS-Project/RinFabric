// SPDX-License-Identifier: Apache-2.0
#include "../src/proxy/cuda/native_driver.hpp"
#include <array>
#include <iostream>
int main(){
 auto d=rinfabric::NativeDriver::load();
 if(!d)return 77;
 int count=0;if(d->count(&count)!=CUDA_SUCCESS)return 1;
 if(count<=0)return 77;
 CUdevice dev=0;if(d->get(&dev,0)!=CUDA_SUCCESS)return 2;
 CUcontext before=nullptr,ctx=nullptr;
 if(d->current(&before)!=CUDA_SUCCESS||d->create(&ctx,0,dev)!=CUDA_SUCCESS)return 3;
 CUdeviceptr a=0,b=0;
 auto run=[&](){
  CUcontext current=nullptr;CUdevice actual=-1;
  if(d->current(&current)!=CUDA_SUCCESS||current!=ctx||d->device(&actual)!=CUDA_SUCCESS||actual!=dev)return 4;
  std::array<unsigned char,4096> input{},output{};
  for(std::size_t i=0;i<input.size();++i)input[i]=static_cast<unsigned char>(i*31);
  if(d->alloc(&a,input.size())!=CUDA_SUCCESS||d->alloc(&b,input.size())!=CUDA_SUCCESS)return 5;
  if(d->upload(a,input.data(),input.size())!=CUDA_SUCCESS||d->copy(b,a,input.size())!=CUDA_SUCCESS||d->sync()!=CUDA_SUCCESS||d->download(output.data(),b,output.size())!=CUDA_SUCCESS||input!=output)return 6;
  return 0;
 };
 int result=run();
 if(a&&d->release(a)!=CUDA_SUCCESS&&!result)result=7;
 if(b&&d->release(b)!=CUDA_SUCCESS&&!result)result=7;
 CUcontext popped=nullptr;
 if(d->pop(&popped)!=CUDA_SUCCESS||popped!=ctx){d->destroy(ctx);return 8;}
 if(d->destroy(ctx)!=CUDA_SUCCESS)return 9;
 CUcontext after=nullptr;if(d->current(&after)!=CUDA_SUCCESS||before!=after)return 10;
 return result;
}
