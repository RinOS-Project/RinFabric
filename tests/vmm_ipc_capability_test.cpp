// SPDX-License-Identifier: Apache-2.0
#include "../src/backend/cuda/vmm_ipc.hpp"
#include <cstdio>
using namespace rinfabric;
using namespace rinfabric::cuda_detail;
namespace {
int vmm=1,posix=1,error_attribute=0,gran_error=0,queries=0,gran_queries=0;
std::size_t gran=64*1024;
int attribute(int* out,int attr,int dev){
  ++queries;
  if(dev!=7||attr==error_attribute)return 1;
  if(attr==102)*out=vmm;
  else if(attr==103)*out=posix;
  else return 1;
  return 0;
}
int granularity(std::size_t* out,const VmmProp* prop,int mode){
  ++gran_queries;
  if(mode!=0||prop->type!=1||prop->handles!=1||prop->location.type!=1||prop->location.id!=7||gran_error)return 1;
  *out=gran;return 0;
}
bool probe(){return vmm_ipc_device_supported(attribute,granularity,7);}
}
#define CHECK(x) do{if(!(x)){std::fprintf(stderr,"VMM IPC capability failed at line %d\n",__LINE__);return 1;}}while(false)
int main(){
  CHECK(probe()&&queries==2&&gran_queries==1);
  CHECK(!vmm_ipc_device_supported(nullptr,granularity,7));
  CHECK(!vmm_ipc_device_supported(attribute,nullptr,7));
  vmm=0;queries=0;gran_queries=0;CHECK(!probe()&&queries==1&&gran_queries==0);
  vmm=1;posix=0;queries=0;CHECK(!probe()&&queries==2&&gran_queries==0);
  posix=1;error_attribute=102;CHECK(!probe());
  error_attribute=103;CHECK(!probe());
  error_attribute=0;gran_error=1;CHECK(!probe());
  gran_error=0;gran=0;CHECK(!probe());
  gran=3*1024*1024;CHECK(!probe());
  gran=ipc_scratch_bytes;CHECK(probe());
  return 0;
}
