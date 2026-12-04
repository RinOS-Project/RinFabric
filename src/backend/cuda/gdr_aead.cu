// SPDX-License-Identifier: Apache-2.0
#include "gdr_aead_core.hpp"
using namespace rinfabric::gdr_aead_detail;
// A record is encrypted in parallel, followed by a separate ordered MAC
// kernel. Verification writes only a one-word local status; decrypt is
// dispatched by the owner only after successful authentication.
extern "C" __global__ void rf_gdr_xor(Byte* data,U32 n,Input input){
  xor_block(data,n,blockIdx.x*blockDim.x+threadIdx.x,input);
}
extern "C" __global__ void rf_gdr_tag(Byte* data,U32 n,Input input){
  if(blockIdx.x==0&&threadIdx.x==0)tag(data,n,input,data+n);
}
extern "C" __global__ void rf_gdr_verify(const Byte* data,U32 n,Input input,U32* result){
  if(blockIdx.x==0&&threadIdx.x==0)*result=check(data,n,input)?1u:0u;
}
