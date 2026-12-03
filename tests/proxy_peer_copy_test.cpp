// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <vector>
#include <cstdint>
int main(){
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 int count=0;if(cuDeviceGetCount(&count)!=CUDA_SUCCESS||count<2)return 77;
 CUcontext a=nullptr,b=nullptr,after=nullptr;
 CUdeviceptr x=0,y=0;
 std::vector<std::uint8_t> input(2*1024*1024+17),output(input.size());
 for(std::size_t i=0;i<input.size();++i)input[i]=static_cast<std::uint8_t>(i*17);
 if(cuCtxCreate_v2(&a,0,0)!=CUDA_SUCCESS||cuMemAlloc(&x,input.size())!=CUDA_SUCCESS||cuMemcpyHtoD(x,input.data(),input.size())!=CUDA_SUCCESS)return 2;
 if(cuCtxCreate_v2(&b,0,count-1)!=CUDA_SUCCESS||cuMemAlloc(&y,input.size())!=CUDA_SUCCESS)return 3;
 if(cuMemcpyPeer(y,b,x,a,input.size()+1)!=CUDA_ERROR_INVALID_VALUE||cuMemcpyPeer(y,a,x,a,input.size())!=CUDA_ERROR_INVALID_VALUE)return 4;
 if(cuMemcpyPeer(y,b,x,a,input.size())!=CUDA_SUCCESS||cuCtxGetCurrent(&after)!=CUDA_SUCCESS||after!=b||cuMemcpyDtoH(output.data(),y,output.size())!=CUDA_SUCCESS||output!=input)return 5;
 if(cuMemcpyPeer(x,a,y,b,input.size())!=CUDA_SUCCESS||cuMemFree(y)!=CUDA_SUCCESS||cuCtxDestroy(b)!=CUDA_SUCCESS)return 6;
 if(cuCtxSetCurrent(a)!=CUDA_SUCCESS||cuMemcpyDtoH(output.data(),x,output.size())!=CUDA_SUCCESS||output!=input||cuMemFree(x)!=CUDA_SUCCESS||cuCtxDestroy(a)!=CUDA_SUCCESS)return 7;
 return 0;
}
