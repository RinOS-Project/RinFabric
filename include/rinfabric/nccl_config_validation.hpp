// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/nccl_compat.h>
#include <cstring>
#include <type_traits>
namespace rinfabric {
static_assert(std::is_standard_layout_v<ncclConfig_t>);
static_assert(sizeof(int)==4&&sizeof(unsigned int)==4);
// Select only inspected release layouts. In particular, the old
// splitShare-only structure has tail padding where newer releases
// store trafficClass. Do not infer the field count from size alone.
constexpr std::size_t nccl_config_extent(unsigned version)noexcept{
#define RF_END(member) (offsetof(ncclConfig_t,member)+sizeof(((ncclConfig_t*)nullptr)->member))
  switch(version){
    case 21403:case 21505:case 21605:return RF_END(blocking);
    case 21701:return RF_END(netName);
    case 21805:case 21903:case 22005:case 22105:case 22203:
    case 22304:case 22403:case 22501:return RF_END(splitShare);
    case 22602:case 22605:return RF_END(trafficClass);
    case 22705:case 22707:return RF_END(nvlsCTAs);
    case 22803:return RF_END(nvlinkCentricSched);
    case 22907:return RF_END(numRmaCtx);
    case 23004:return RF_END(maxP2pPeers);
    case 23102:return RF_END(hostCftMode);
    case RINFABRIC_NCCL_CONFIG_VERSION:return RF_END(nvlsHostMode);
    default:return 0;
  }
#undef RF_END
}
constexpr std::size_t nccl_config_storage(std::size_t extent)noexcept{
  const auto a=alignof(ncclConfig_t);
  return (extent+a-1)/a*a;
}
// Caller supplies a readable config object, as in the C ABI. Only
// read declared fields of the recognized layout, not tail padding or
// extensions. Null means defaults. No caller strings are retained.
inline ncclResult_t validate_nccl_config(const void* raw,bool* nonblocking=nullptr)noexcept{
  if(nonblocking)*nonblocking=false;
  if(!raw)return ncclSuccess;
  std::size_t size=0;std::memcpy(&size,raw,sizeof(size));
  if(size<nccl_config_storage(offsetof(ncclConfig_t,blocking)+sizeof(int))||
     size>sizeof(ncclConfig_t))return ncclInvalidArgument;
  ncclConfig_t cfg=NCCL_CONFIG_INITIALIZER;
  std::memcpy(&cfg,raw,offsetof(ncclConfig_t,blocking));
  if(cfg.magic!=NCCL_API_MAGIC)return ncclInvalidArgument;
  const auto extent=nccl_config_extent(cfg.version);
  if(!extent||nccl_config_storage(extent)!=size)return ncclInvalidArgument;
  std::memcpy(&cfg,raw,extent);
  constexpr auto unset=NCCL_CONFIG_UNDEF_INT;
  if(cfg.blocking!=unset&&cfg.blocking!=0&&cfg.blocking!=1)return ncclInvalidArgument;
  // Only the existing authenticated RinFabric network is available.
  // Explicitly disabling features that are absent is safe; enabling
  // them or specifying unsupported resource/scheduling policy is not.
  if(cfg.netName&&std::strcmp(cfg.netName,"RinFabric")!=0)return ncclInvalidUsage;
  const auto disabled_or_default=[](int value){return value==unset||value==0;};
  if(!disabled_or_default(cfg.splitShare)||!disabled_or_default(cfg.shrinkShare)||
     !disabled_or_default(cfg.collnetEnable)||!disabled_or_default(cfg.CTAPolicy))
    return ncclInvalidUsage;
  if(cfg.commName)return ncclInvalidUsage;
  const int unsupported[]={cfg.cgaClusterSize,cfg.minCTAs,cfg.maxCTAs,cfg.trafficClass,
    cfg.nvlsCTAs,cfg.nChannelsPerNetPeer,cfg.nvlinkCentricSched,cfg.graphUsageMode,cfg.numRmaCtx,
    cfg.maxP2pPeers,cfg.graphStreamOrdering,cfg.launchOrderImplicit,cfg.numRmaSig,
    cfg.rmaEagerInit,cfg.hostCftMode,cfg.nvlsHostMode};
  for(auto value:unsupported)if(value!=unset)return ncclInvalidUsage;
  if(nonblocking)*nonblocking=cfg.blocking==0;
  return ncclSuccess;
}
}
