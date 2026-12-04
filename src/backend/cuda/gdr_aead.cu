// SPDX-License-Identifier: Apache-2.0
#include "gdr_aead_core.hpp"
using namespace rinfabric::gdr_aead_detail;
extern "C" __global__ void rf_gdr_xor(Byte* data,U32 n,Input input){
  xor_block(data,n,blockIdx.x*blockDim.x+threadIdx.x,input);
}
// The workspace is beyond every possible posted NIC receive span.
// Each thread owns 64 logical Poly1305 blocks (AAD/ciphertext/lengths).
extern "C" __global__ void rf_gdr_partial(Byte* data,U32 n,Input input){
  U32 i=blockIdx.x*blockDim.x+threadIdx.x;
  if(i<segments(n)){
    auto* workspace=reinterpret_cast<Field*>(data+workspace_offset);
    workspace[i]=weighted_segment(data,n,input,i);
  }
}
// Weighted segments already include their public powers of r. The final
// block adds them modulo p, wipes the workspace and emits only a tag/status.
__device__ Field reduce_segments(Byte* data,U32 n,Field* shared){
  auto* workspace=reinterpret_cast<Field*>(data+workspace_offset);
  U32 lane=threadIdx.x;Field sum{};
  for(U32 i=lane;i<segments(n);i+=reduce_threads){
    sum=field_add(sum,workspace[i]);
    volatile U32* wipe=workspace[i].v;
    for(unsigned j=0;j<5;++j)wipe[j]=0;
  }
  shared[lane]=sum;__syncthreads();
  for(U32 stride=reduce_threads/2;stride;stride/=2){
    if(lane<stride)shared[lane]=field_add(shared[lane],shared[lane+stride]);
    __syncthreads();
  }
  return shared[0];
}
extern "C" __global__ void rf_gdr_tag(Byte* data,U32 n,Input input){
  __shared__ Field shared[reduce_threads];
  auto h=reduce_segments(data,n,shared);
  if(threadIdx.x==0)finish_segments(h,input,data+n);
}
extern "C" __global__ void rf_gdr_verify(Byte* data,U32 n,Input input,U32* result){
  __shared__ Field shared[reduce_threads];
  auto h=reduce_segments(data,n,shared);
  if(threadIdx.x==0){
    Byte expected[16];finish_segments(h,input,expected);U32 diff=0;
    for(unsigned i=0;i<16;++i)diff|=U32(expected[i]^data[n+i]);
    *result=diff==0?1u:0u;
  }
}
