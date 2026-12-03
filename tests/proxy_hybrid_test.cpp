// SPDX-License-Identifier: Apache-2.0
#include <cuda.h>
#include <cstdlib>
#include <array>
int main(){
 if(!std::getenv("RINFABRIC_EXPERIMENTAL_HYBRID")||!std::getenv("RINFABRIC_NATIVE_VA_BYTES"))return 77;
 if(cuInit(0)!=CUDA_SUCCESS)return 1;
 int n=0;if(cuDeviceGetCount(&n)!=CUDA_SUCCESS||n<2)return 2;
 CUcontext local=nullptr,remote=nullptr;CUdeviceptr a=0,b=0;
 std::array<unsigned char,64> input{},output{};input[0]=42;
 if(cuCtxCreate_v2(&local,0,0)!=CUDA_SUCCESS||cuMemAlloc(&a,input.size())!=CUDA_SUCCESS||cuMemcpyHtoD(a,input.data(),input.size())!=CUDA_SUCCESS)return 3;
 if(cuCtxCreate_v2(&remote,0,n-1)!=CUDA_SUCCESS||cuMemAlloc(&b,input.size())!=CUDA_SUCCESS)return 4;
 if(a==b||cuMemFree(a)==CUDA_SUCCESS||cuMemcpyHtoD(b,input.data(),input.size())!=CUDA_SUCCESS)return 5;
 if(cuCtxSetCurrent(local)!=CUDA_SUCCESS||cuMemFree(b)==CUDA_SUCCESS||cuMemcpyDtoH(output.data(),a,output.size())!=CUDA_SUCCESS||output!=input)return 6;
 CUstream stream=nullptr;if(cuStreamCreate(&stream,CU_STREAM_DEFAULT)!=CUDA_SUCCESS||cuStreamSynchronize(stream)!=CUDA_SUCCESS||cuStreamDestroy(stream)!=CUDA_SUCCESS)return 7;
 if(cuMemFree(a)!=CUDA_SUCCESS||cuCtxDestroy(local)!=CUDA_SUCCESS||cuCtxSetCurrent(remote)!=CUDA_SUCCESS)return 8;
 if(cuMemcpyDtoH(output.data(),b,output.size())!=CUDA_SUCCESS||output!=input||cuMemFree(b)!=CUDA_SUCCESS||cuCtxDestroy(remote)!=CUDA_SUCCESS)return 9;
 return 0;
}
