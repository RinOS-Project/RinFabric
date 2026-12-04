// SPDX-License-Identifier: Apache-2.0
#include "native_driver.hpp"
namespace rinfabric {
std::unique_ptr<NativeDriver> NativeDriver::load(){
 auto d=std::unique_ptr<NativeDriver>(new NativeDriver);
 if(!d->library_)return {};
#define RF_LOAD(member,entry_name) d->member=d->library_.symbol<decltype(d->member)>(entry_name);if(!d->member)return {};
 RF_LOAD(init,"cuInit")
 RF_LOAD(count,"cuDeviceGetCount")
 RF_LOAD(get,"cuDeviceGet")
 RF_LOAD(attribute,"cuDeviceGetAttribute")
 RF_LOAD(current,"cuCtxGetCurrent")
 RF_LOAD(device,"cuCtxGetDevice")
 RF_LOAD(sync,"cuCtxSynchronize")
 d->uuid=d->library_.symbol<Uuid>("cuDeviceGetUuid_v2");if(!d->uuid)d->uuid=d->library_.symbol<Uuid>("cuDeviceGetUuid");if(!d->uuid)return {};
 RF_LOAD(mem_info,"cuMemGetInfo_v2")
 d->host_alloc=d->library_.symbol<HostAlloc>("cuMemHostAlloc");
 d->host_free=d->library_.symbol<HostFree>("cuMemFreeHost");
 RF_LOAD(primary_retain,"cuDevicePrimaryCtxRetain")
 RF_LOAD(primary_release,"cuDevicePrimaryCtxRelease_v2")
 RF_LOAD(primary_state,"cuDevicePrimaryCtxGetState")
 RF_LOAD(primary_flags,"cuDevicePrimaryCtxSetFlags_v2")
 RF_LOAD(stream_create,"cuStreamCreate")
 RF_LOAD(stream_destroy,"cuStreamDestroy_v2")
 RF_LOAD(stream_sync,"cuStreamSynchronize")
 d->stream_query=d->library_.symbol<StreamCall>("cuStreamQuery");
 RF_LOAD(event_create,"cuEventCreate")
 RF_LOAD(event_destroy,"cuEventDestroy_v2")
 RF_LOAD(event_sync,"cuEventSynchronize")
 d->event_query=d->library_.symbol<EventCall>("cuEventQuery");
 RF_LOAD(event_record,"cuEventRecord")
 RF_LOAD(stream_wait,"cuStreamWaitEvent")
 RF_LOAD(module_load,"cuModuleLoadData")
 RF_LOAD(module_unload,"cuModuleUnload")
 RF_LOAD(function_get,"cuModuleGetFunction")
 d->param_info=d->library_.symbol<ParamInfo>("cuFuncGetParamInfo");
 RF_LOAD(launch,"cuLaunchKernel")
 RF_LOAD(create,"cuCtxCreate_v2")
 RF_LOAD(destroy,"cuCtxDestroy_v2")
 RF_LOAD(push,"cuCtxPushCurrent_v2")
 RF_LOAD(pop,"cuCtxPopCurrent_v2")
 RF_LOAD(alloc,"cuMemAlloc_v2")
 RF_LOAD(release,"cuMemFree_v2")
 RF_LOAD(upload,"cuMemcpyHtoD_v2")
 RF_LOAD(download,"cuMemcpyDtoH_v2")
 RF_LOAD(copy,"cuMemcpyDtoD_v2")
 d->copy_peer=d->library_.symbol<PeerCopy>("cuMemcpyPeer");
 d->can_access_peer=d->library_.symbol<CanAccessPeer>("cuDeviceCanAccessPeer");
 d->upload_async=d->library_.symbol<HtoDAsync>("cuMemcpyHtoDAsync_v2");
 d->download_async=d->library_.symbol<DtoHAsync>("cuMemcpyDtoHAsync_v2");
 d->copy_async=d->library_.symbol<DtoDAsync>("cuMemcpyDtoDAsync_v2");
#undef RF_LOAD
 // No calls before the complete required table is resolved.
 if(d->init(0)!=CUDA_SUCCESS)return {};
 return d;
}
}
